from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from enum import StrEnum
import base64
import ctypes
import errno
import fcntl
import os
from pathlib import Path
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import threading

from mimir._rmtree import rmtree_missing_ok

from .publication_secrets import check_push_secrets


# Keep maintenance out of disposable checkouts and mirrors without modifying
# their config or the builder's own Git environment.
GIT_WITHOUT_AUTO_MAINTENANCE = ("git", "-c", "maintenance.auto=false", "-c", "gc.auto=0")

_MAX_FILE_BYTES = 1024 * 1024
_OBJECT_ID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_METADATA_TOKEN_FILE = "identity-token"
_METADATA_TOKEN = re.compile(r"[0-9a-f]{64}")
_GITHUB_REPO = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9-]*/[a-zA-Z0-9_.-]+")


class SafeGitError(RuntimeError):
    pass


class ExistingPRPushCode(StrEnum):
    DESTINATION_NOT_AUTHORIZED = "destination_not_authorized"
    UNVERIFIABLE_LINEAGE = "unverifiable_lineage"
    NOT_FAST_FORWARD = "not_fast_forward"
    CONCURRENT_UPDATE = "concurrent_update"
    PUSH_FAILED = "push_failed"


class ExistingPRPushRefusal(SafeGitError):
    def __init__(self, code: ExistingPRPushCode, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


@dataclass(frozen=True, kw_only=True)
class GitHubRepositoryIdentity:
    repository_id: int
    slug: str

    def matches(self, other: GitHubRepositoryIdentity) -> bool:
        return self.repository_id == other.repository_id and self.slug.lower() == other.slug.lower()


@dataclass(frozen=True, kw_only=True)
class GitHubRepositoryAccess:
    """Identity and permission from an authenticated repository response."""

    repository: GitHubRepositoryIdentity
    principal_id: int
    can_push: bool


@dataclass(frozen=True, kw_only=True)
class VerifiedGitHubPushCredential:
    """Controller-captured token whose provider identity has been verified."""

    principal_id: int
    token: str = field(repr=False)


@dataclass(frozen=True, kw_only=True)
class VerifiedPRPushTarget:
    """Live controller observations for the bound, open, bot-owned PR.

    ``maintainer_edit_eligible`` includes verified fork eligibility and opt-in,
    not just the PR's opt-in flag. None of these fields come from the worker.
    """

    head_repo: GitHubRepositoryIdentity
    base_repo: GitHubRepositoryIdentity
    head_ref: str
    expected_oid: str
    head_access: GitHubRepositoryAccess
    base_access: GitHubRepositoryAccess | None = None
    maintainer_edit_eligible: bool = False

    def _authorized_url(self, credential: VerifiedGitHubPushCredential) -> str:
        base = self.base_access
        can_edit_fork = (
            self.maintainer_edit_eligible is True
            and self.head_repo.repository_id != self.base_repo.repository_id
            and base is not None
            and base.repository.matches(self.base_repo)
            and base.principal_id == credential.principal_id
            and base.can_push is True
        )
        slug = self.head_repo.slug
        if (
            not _GITHUB_REPO.fullmatch(slug)
            or slug.split("/")[1] in {".", ".."}
            or self.head_repo.repository_id <= 0
            or credential.principal_id <= 0
            or not credential.token
            or any(char.isspace() for char in credential.token)
            or not self.head_access.repository.matches(self.head_repo)
            or self.head_access.principal_id != credential.principal_id
            or not (self.head_access.can_push is True or can_edit_fork)
        ):
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED,
                "the verified GitHub principal cannot push to the PR head repository",
            )
        return f"https://github.com/{slug}.git"


@dataclass(frozen=True)
class GitDirectoryIdentity:
    device: int
    inode: int

    @classmethod
    def from_fd(cls, fd: int) -> GitDirectoryIdentity:
        value = os.fstat(fd)
        if not stat.S_ISDIR(value.st_mode):
            raise SafeGitError("retained Git object is not a directory")
        return cls(value.st_dev, value.st_ino)


class ControllerGitPublication:
    def __init__(
        self,
        *,
        checkout_fd: int,
        git_fd: int,
        object_fd: int,
        checkout_identity: GitDirectoryIdentity,
        git_identity: GitDirectoryIdentity,
        object_identity: GitDirectoryIdentity,
        metadata_path: Path,
        metadata_identity: GitDirectoryIdentity,
        metadata_token: str | None,
        branch: str,
        branch_ref: str,
        initial_head: str,
        push_url: str,
        repo_slug: str | None,
        user_name: str | None,
        user_email: str | None,
        credential_settings: tuple[tuple[str, str], ...],
    ) -> None:
        self._checkout_fd = checkout_fd
        self._git_fd = git_fd
        self._object_fd = object_fd
        self.checkout_identity = checkout_identity
        self.git_identity = git_identity
        self.object_identity = object_identity
        self.metadata_path = metadata_path
        self._metadata_identity = metadata_identity
        self._metadata_token = metadata_token
        self.branch = branch
        self.branch_ref = branch_ref
        self.initial_head = initial_head
        self.push_url = push_url
        self.repo_slug = repo_slug
        self.user_name = user_name
        self.user_email = user_email
        self.credential_settings = credential_settings
        self._git_path = metadata_path / "git"
        self._index_path = metadata_path / "index"
        self._closed = False
        self.preserve_metadata = False
        self._lock = threading.Lock()

    @classmethod
    def capture(
        cls,
        checkout_fd: int,
        trusted_repo: str | Path,
        branch: str,
        metadata_root: str | Path,
        *,
        mirror_lock_fd: int | None = None,
    ) -> ControllerGitPublication:
        """Capture the checkout using trusted config, with the caller's mirror lock if needed."""
        branch_ref = _validated_branch_ref(branch)
        retained_checkout_fd = os.dup(checkout_fd)
        git_fd = -1
        object_fd = -1
        metadata_path: Path | None = None
        try:
            checkout_identity = GitDirectoryIdentity.from_fd(retained_checkout_fd)
            git_fd = _open_directory(retained_checkout_fd, ".git", "checkout Git directory")
            git_identity = GitDirectoryIdentity.from_fd(git_fd)
            object_fd = _open_directory(git_fd, "objects", "checkout Git object database")
            object_identity = GitDirectoryIdentity.from_fd(object_fd)
            initial_head = _read_head(git_fd)
            trusted = Path(trusted_repo)
            trusted_fds = () if mirror_lock_fd is None else (mirror_lock_fd,)
            push_url = _capture_push_url(trusted, branch, pass_fds=trusted_fds)
            repo_slug = _repo_slug(push_url)
            user_name = _git_config_value(trusted, "user.name", pass_fds=trusted_fds)
            user_email = _git_config_value(trusted, "user.email", pass_fds=trusted_fds)
            credential_settings = _git_credential_settings(trusted, pass_fds=trusted_fds)
            root = Path(metadata_root)
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            root_value = root.stat()
            if not stat.S_ISDIR(root_value.st_mode) or root_value.st_uid != os.geteuid():
                raise SafeGitError("publication metadata root is not controller-owned")
            metadata_path = Path(tempfile.mkdtemp(prefix="publication-", dir=root))
            metadata_path.chmod(0o700)
            metadata_fd = os.open(metadata_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
            try:
                metadata_identity = GitDirectoryIdentity.from_fd(metadata_fd)
                metadata_token = secrets.token_hex(32)
                token_fd = os.open(
                    _METADATA_TOKEN_FILE,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600, dir_fd=metadata_fd,
                )
                try:
                    os.fchmod(token_fd, 0o600)
                    with os.fdopen(os.dup(token_fd), "wb") as token_file:
                        token_file.write(metadata_token.encode("ascii"))
                        token_file.flush()
                        os.fsync(token_file.fileno())
                finally:
                    os.close(token_fd)
                os.fsync(metadata_fd)
            finally:
                os.close(metadata_fd)
            _initialize_metadata(
                metadata_path,
                branch_ref=branch_ref,
                initial_head=initial_head,
                object_fd=object_fd,
                user_name=user_name,
                user_email=user_email,
                credential_settings=credential_settings,
                pass_fds=(retained_checkout_fd, git_fd, object_fd),
            )
            return cls(
                checkout_fd=retained_checkout_fd,
                git_fd=git_fd,
                object_fd=object_fd,
                checkout_identity=checkout_identity,
                git_identity=git_identity,
                object_identity=object_identity,
                metadata_path=metadata_path,
                metadata_identity=metadata_identity,
                metadata_token=metadata_token,
                branch=branch,
                branch_ref=branch_ref,
                initial_head=initial_head,
                push_url=push_url,
                repo_slug=repo_slug,
                user_name=user_name,
                user_email=user_email,
                credential_settings=credential_settings,
            )
        except BaseException:
            if metadata_path is not None:
                shutil.rmtree(metadata_path, ignore_errors=True)
            if object_fd >= 0:
                os.close(object_fd)
            if git_fd >= 0:
                os.close(git_fd)
            os.close(retained_checkout_fd)
            raise

    def recovery_state(self) -> dict:
        """Controller-only capture, stored alongside the exact CI checkpoint."""
        self._require_open()
        self._validate_identities()
        return {
            "metadata_path": str(self.metadata_path),
            "metadata_identity": asdict(self._metadata_identity),
            **({"metadata_token": self._metadata_token} if self._metadata_token is not None else {}),
            "checkout_identity": asdict(self.checkout_identity),
            "git_identity": asdict(self.git_identity),
            "object_identity": asdict(self.object_identity),
            "branch": self.branch, "branch_ref": self.branch_ref,
            "initial_head": self.initial_head, "push_url": self.push_url,
            "repo_slug": self.repo_slug, "user_name": self.user_name,
            "user_email": self.user_email,
            "credential_settings": self.credential_settings,
        }

    @classmethod
    def reattach(
        cls, checkout_fd: int, capture: dict, *, branch: str, metadata_root: Path,
    ) -> ControllerGitPublication:
        """Reopen the original capture, never recapture worker Git configuration."""
        metadata_path = Path(capture["metadata_path"])
        if metadata_path.parent != metadata_root or not metadata_path.name.startswith("publication-"):
            raise SafeGitError("publication metadata path is outside the controller root")
        if capture["branch"] != branch or capture["branch_ref"] != _validated_branch_ref(branch):
            raise SafeGitError("publication branch identity changed")
        fds: list[int] = []
        try:
            retained = os.dup(checkout_fd)
            fds.append(retained)
            git_fd = _open_directory(retained, ".git", "checkout Git directory")
            fds.append(git_fd)
            object_fd = _open_directory(git_fd, "objects", "checkout Git object database")
            fds.append(object_fd)
            root_fd = os.open(metadata_root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            fds.append(root_fd)
            metadata_fd = _open_directory(root_fd, metadata_path.name, "publication metadata")
            fds.append(metadata_fd)
            for fd, name in (
                (retained, "checkout"), (git_fd, "git"), (object_fd, "object"),
            ):
                if GitDirectoryIdentity.from_fd(fd) != GitDirectoryIdentity(**capture[f"{name}_identity"]):
                    raise SafeGitError(f"publication {name} identity changed")
            # Only tokened captures tolerate host-mount inode renumbering.
            # A missing key denotes the legacy format, not a malformed token.
            # Keep its original inode and controller-private checks; never mint
            # a replacement identity while recovering an existing capture.
            if "metadata_token" not in capture:
                if GitDirectoryIdentity.from_fd(metadata_fd) != GitDirectoryIdentity(**capture["metadata_identity"]):
                    raise SafeGitError("publication metadata identity changed")
                value = os.fstat(metadata_fd)
                if value.st_uid != os.geteuid() or stat.S_IMODE(value.st_mode) != 0o700:
                    raise SafeGitError("publication metadata is not controller-private")
            else:
                _validate_metadata_token(metadata_fd, capture.get("metadata_token"))
            publication = cls(
                checkout_fd=retained, git_fd=git_fd, object_fd=object_fd,
                checkout_identity=GitDirectoryIdentity.from_fd(retained),
                git_identity=GitDirectoryIdentity.from_fd(git_fd),
                object_identity=GitDirectoryIdentity.from_fd(object_fd),
                metadata_path=metadata_path,
                metadata_identity=GitDirectoryIdentity.from_fd(metadata_fd),
                metadata_token=capture.get("metadata_token"),
                branch=branch, branch_ref=capture["branch_ref"],
                initial_head=capture["initial_head"], push_url=capture["push_url"],
                repo_slug=capture["repo_slug"], user_name=capture["user_name"],
                user_email=capture["user_email"],
                credential_settings=tuple(tuple(pair) for pair in capture["credential_settings"]),
            )
            # Alternates contain process-local fd paths; refresh only that binding,
            # preserving the private refs, objects, configuration and index.
            (publication._git_path / "objects/info/alternates").write_text(f"{_fd_path(object_fd)}\n")
            # Git treats a missing index as empty, not as a broken capture.
            os.stat("index", dir_fd=metadata_fd, follow_symlinks=False)
            publication.run("ls-files", "--stage", check=True)
            publication.run("rev-parse", "--verify", "HEAD^{commit}", check=True)
            publication.preserve_metadata = True
            fds[:3] = []  # Ownership transferred to the handle.
            return publication
        finally:
            for fd in reversed(fds):
                os.close(fd)

    def run(
        self,
        *args: str,
        check: bool = False,
        input: str | bytes | None = None,
        text: bool = True,
        timeout: float | None = None,
        mirror_lock_fd: int | None = None,
    ) -> subprocess.CompletedProcess:
        return self._run(*args, check=check, input=input, text=text, timeout=timeout, mirror_lock_fd=mirror_lock_fd)

    def _run(
        self,
        *args: str,
        check: bool = False,
        input: str | bytes | None = None,
        text: bool = True,
        timeout: float | None = None,
        env_overrides: dict[str, str] | None = None,
        mirror_lock_fd: int | None = None,
    ) -> subprocess.CompletedProcess:
        if not args or any(not isinstance(value, str) or "\x00" in value for value in args):
            raise ValueError("publication Git arguments must be non-empty strings")
        with self._lock:
            self._require_open()
            self._validate_identities()
            command = [
                *GIT_WITHOUT_AUTO_MAINTENANCE,
                f"--git-dir={self._git_path}",
                f"--work-tree={_fd_path(self._checkout_fd)}",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.pager=cat",
                *args,
            ]
            fds: tuple[int, ...] = (self._checkout_fd, self._git_fd, self._object_fd)
            if mirror_lock_fd is not None:
                fds += (mirror_lock_fd,)
            result = subprocess.run(
                command,
                capture_output=True,
                check=False,
                env=_publication_environment(self._index_path) | (env_overrides or {}),
                input=input,
                pass_fds=fds,
                text=text,
                timeout=timeout,
            )
            if check and result.returncode != 0:
                raise subprocess.CalledProcessError(
                    result.returncode,
                    command,
                    output=result.stdout,
                    stderr=result.stderr,
                )
            return result

    def push(
        self,
        *,
        check: bool = False,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess:
        return self.run(
            "push",
            self.push_url,
            f"HEAD:{self.branch_ref}",
            check=check,
            timeout=timeout,
        )

    def push_with_secret_check(self, *, timeout: float = 120) -> None:
        """Preserve a factory branch using the same commit and URL as the scan."""
        def git(*args: str, input: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
            return self.run(*args, text=False, input=input, timeout=timeout)

        destination = self.push_url
        candidate = check_push_secrets(git, destination)
        # A bare hex push source could select a ref with that name.
        try:
            self.run(
                "--no-replace-objects", "push", "--no-follow-tags", "--recurse-submodules=no",
                "--", destination, f"{candidate}^{{commit}}:{self.branch_ref}",
                check=True, timeout=timeout,
            )
        except (OSError, subprocess.SubprocessError):
            raise SafeGitError("factory branch push failed") from None

    def push_existing_pr(
        self,
        target: VerifiedPRPushTarget,
        *,
        credential: VerifiedGitHubPushCredential,
        candidate_oid: str,
        timeout: float = 120,
    ) -> None:
        """Conditionally advance the verified PR head to the exact tested commit.

        The caller verifies PR ownership, provider activity and candidate evidence
        before calling, and re-observes the PR before claiming a published result.
        """
        url = target._authorized_url(credential)
        ref = target.head_ref
        try:
            if not ref.startswith("refs/heads/"):
                raise SafeGitError("not a branch ref")
            _validated_branch_ref(ref.removeprefix("refs/heads/"))
        except SafeGitError as exc:
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED,
                "the PR head destination is not a full branch ref",
            ) from exc

        expected_oid = target.expected_oid
        expected_commit = f"{expected_oid}^{{commit}}"
        candidate_commit = f"{candidate_oid}^{{commit}}"
        for oid, commit in ((expected_oid, expected_commit), (candidate_oid, candidate_commit)):
            if _OBJECT_ID.fullmatch(oid) and oid.strip("0"):
                resolved = self.run(
                    "--no-replace-objects", "rev-parse", "--verify", commit,
                    timeout=timeout,
                )
                if resolved.returncode == 0 and resolved.stdout.strip() == oid:
                    continue
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.UNVERIFIABLE_LINEAGE,
                "the expected head and candidate must be exact, locally available commit OIDs",
            )
        ancestry = self.run(
            "--no-replace-objects", "merge-base", "--is-ancestor", expected_commit, candidate_commit,
            timeout=timeout,
        )
        if ancestry.returncode == 1 or expected_oid == candidate_oid:
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.NOT_FAST_FORWARD, "the candidate does not advance the expected PR head",
            )
        if ancestry.returncode != 0:
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.UNVERIFIABLE_LINEAGE, "the PR head ancestry could not be verified",
            )

        auth = base64.b64encode(f"x-access-token:{credential.token}".encode()).decode("ascii")
        # A bare hex source can match a same-named local ref before Git resolves the OID.
        refspec = f"{candidate_commit}:{ref}"
        try:
            pushed = self._run(
                "--no-replace-objects",
                "-c", "credential.helper=",
                "-c", "http.followRedirects=false",
                "-c", "protocol.allow=never",
                "-c", "protocol.https.allow=always",
                "push", "--porcelain", "--no-follow-tags", "--recurse-submodules=no",
                f"--force-with-lease={ref}:{expected_oid}", url, refspec,
                timeout=timeout,
                env_overrides={
                    "LC_ALL": "C",  # Git translates even porcelain's status summaries.
                    "GIT_CONFIG_COUNT": "1",
                    "GIT_CONFIG_KEY_0": f"http.{url}.extraheader",
                    "GIT_CONFIG_VALUE_0": f"Authorization: Basic {auth}",
                },
            )
        except subprocess.TimeoutExpired:
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.PUSH_FAILED, "the PR push timed out; re-observe the head before retrying",
            ) from None
        _check_existing_pr_push(pushed, refspec, ref, expected_oid, url=url)

    def reclaim_checkout(self) -> list[str]:
        """Repair worker permissions, then refresh only the private index stats."""
        from .publication_checkout import reclaim_for_publication

        with self._lock:
            self._require_open()
            self._validate_identities()
            failed = reclaim_for_publication(self._checkout_fd)
            self._validate_identities()
        self.refresh_index()
        return failed

    def use_checkout_index(self) -> None:
        """Read the retained index without trusting worker Git configuration."""
        with self._lock:
            self._require_open()
            self._validate_identities()
            fd = os.open("index", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self._git_fd)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise SafeGitError("checkout index is not a regular file")
                with os.fdopen(os.dup(fd), "rb") as source, self._index_path.open("wb") as target:
                    shutil.copyfileobj(source, target)
            finally:
                os.close(fd)

    def refresh_index(self) -> None:
        """Refresh stat-only changes without staging worker content."""
        refreshed = self.run("update-index", "-q", "--refresh", timeout=120)
        # Changed/unmerged entries return 1; neither means a refresh failure.
        if refreshed.returncode not in {0, 1}:
            raise SafeGitError("publication index refresh failed after ownership reclaim")

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            os.close(self._object_fd)
            os.close(self._git_fd)
            os.close(self._checkout_fd)
            try:
                value = self.metadata_path.stat(follow_symlinks=False)
            except FileNotFoundError:
                value = None
            if (
                not self.preserve_metadata and value is not None
                and GitDirectoryIdentity(value.st_dev, value.st_ino) == self._metadata_identity
            ):
                rmtree_missing_ok(self.metadata_path)
            self._closed = True

    def __enter__(self) -> ControllerGitPublication:
        self._require_open()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _require_open(self) -> None:
        if self._closed:
            raise SafeGitError("publication Git handle is closed")

    def _validate_identities(self) -> None:
        if GitDirectoryIdentity.from_fd(self._checkout_fd) != self.checkout_identity:
            raise SafeGitError("retained checkout identity changed")
        if GitDirectoryIdentity.from_fd(self._git_fd) != self.git_identity:
            raise SafeGitError("retained Git directory identity changed")
        if GitDirectoryIdentity.from_fd(self._object_fd) != self.object_identity:
            raise SafeGitError("retained Git object database identity changed")
        reopened_git = _open_directory(self._checkout_fd, ".git", "checkout Git directory")
        try:
            if GitDirectoryIdentity.from_fd(reopened_git) != self.git_identity:
                raise SafeGitError("checkout Git directory was replaced")
        finally:
            os.close(reopened_git)
        reopened_objects = _open_directory(self._git_fd, "objects", "checkout Git object database")
        try:
            if GitDirectoryIdentity.from_fd(reopened_objects) != self.object_identity:
                raise SafeGitError("checkout Git object database was replaced")
        finally:
            os.close(reopened_objects)


# The receiving Git failed its own ref update; this is not a provider policy
# decision. Git 2.47 reports every such failure as "failed to update ref";
# newer Git (2.54 here, 2.56 on hosted runners) reports the ref transaction's
# reason instead, e.g. "incorrect old value provided" for a lost compare-and-swap.
_REMOTE_REF_UPDATE_FAILURES = frozenset(f"[remote rejected] ({reason})" for reason in (
    "failed to update ref",
    "refname conflict",
    "reference already exists",
    "reference does not exist",
    "incorrect old value provided",
    "invalid new value provided",
    "expected symref but found regular ref",
    "reference conflict due to case-insensitive filesystem",
    "unknown failure",
))
_REMOTE_POLICY_REJECTIONS = frozenset(f"[remote rejected] ({reason})" for reason in (
    "pre-receive hook declined",
    "protected branch hook declined",
    "push declined due to repository rule violations",
))


def _check_existing_pr_push(
    result: subprocess.CompletedProcess[str], refspec: str, ref: str, expected_oid: str, *, url: str,
) -> None:
    for line in result.stdout.splitlines():
        fields = line.split("\t", 2)
        if len(fields) != 3 or fields[1] != refspec:
            continue
        flag, _, status = fields
        if flag == " " and result.returncode == 0:
            return
        # Git checks "up to date" before the lease. That is not our update.
        if flag == "=" or status == "[rejected] (stale info)" or (
            status in _REMOTE_REF_UPDATE_FAILURES
            and any(
                f"cannot lock ref '{ref}'" in diagnostic and f"but expected {expected_oid}" in diagnostic
                for diagnostic in result.stderr.splitlines()
            )
        ):
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.CONCURRENT_UPDATE, "the PR head changed before the conditional update",
            )
        if status.startswith("[remote rejected]") and status not in _REMOTE_REF_UPDATE_FAILURES:
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, "the provider refused the PR head update",
                retryable=status in _REMOTE_POLICY_REJECTIONS,
            )
    # GitHub can conceal a private repository by returning not found. Require
    # Git's fatal diagnostic for this exact URL, not a remote banner.
    destination = rf"'{re.escape(url)}/?'"
    if re.search(
        rf"^(?:fatal: (?:repository {destination} not found|Authentication failed for {destination})"
        rf"|(?:fatal: unable to access {destination}: |error: RPC failed; [^\n]*)"
        r"The requested URL returned error: (?:401|403))$",
        result.stderr,
        re.MULTILINE,
    ):
        raise ExistingPRPushRefusal(
            ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, "the provider refused authentication or push access",
        )
    # Do not relay subprocess diagnostics from an authenticated command. An
    # unknown outcome must be reconciled by observing the provider before retry.
    raise ExistingPRPushRefusal(
        ExistingPRPushCode.PUSH_FAILED, "the PR head update was not confirmed; re-observe it before retrying",
    )


def _validate_metadata_token(metadata_fd: int, expected: object) -> None:
    value = os.fstat(metadata_fd)
    if value.st_uid != os.geteuid() or stat.S_IMODE(value.st_mode) != 0o700:
        raise SafeGitError("publication metadata is not controller-private")
    if not isinstance(expected, str) or _METADATA_TOKEN.fullmatch(expected) is None:
        raise SafeGitError("publication metadata identity token is missing or invalid")
    token_fd = os.open(
        _METADATA_TOKEN_FILE,
        os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK,
        dir_fd=metadata_fd,
    )
    try:
        value = os.fstat(token_fd)
        if (
            not stat.S_ISREG(value.st_mode)
            or value.st_uid != os.geteuid()
            or stat.S_IMODE(value.st_mode) != 0o600
        ):
            raise SafeGitError("publication metadata identity token is not controller-private")
        if not secrets.compare_digest(os.read(token_fd, 65), expected.encode("ascii")):
            raise SafeGitError("publication metadata identity token changed")
    finally:
        os.close(token_fd)


def _initialize_metadata(
    metadata_path: Path,
    *,
    branch_ref: str,
    initial_head: str,
    object_fd: int,
    user_name: str | None,
    user_email: str | None,
    credential_settings: tuple[tuple[str, str], ...],
    pass_fds: tuple[int, ...],
) -> None:
    git_path = metadata_path / "git"
    (git_path / "objects" / "info").mkdir(parents=True)
    (git_path / "objects" / "pack").mkdir()
    ref_path = git_path.joinpath(*branch_ref.split("/"))
    ref_path.parent.mkdir(parents=True)
    (git_path / "HEAD").write_text(f"ref: {branch_ref}\n")
    ref_path.write_text(f"{initial_head}\n")
    (git_path / "objects" / "info" / "alternates").write_text(f"{_fd_path(object_fd)}\n")
    config_path = git_path / "config"
    identity: list[tuple[str, str]] = []
    if user_name is not None:
        identity.append(("user.name", user_name))
    if user_email is not None:
        identity.append(("user.email", user_email))
    for key, value in (*identity, *credential_settings):
        result = subprocess.run(
            ["git", "config", "--file", str(config_path), "--add", key, value],
            capture_output=True,
            check=False,
            env=_capture_environment(),
            text=True,
        )
        if result.returncode != 0:
            raise SafeGitError(f"could not create private Git setting {key}")
    result = subprocess.run(
        ["git", f"--git-dir={git_path}", "read-tree", initial_head],
        capture_output=True,
        check=False,
        env=_publication_environment(metadata_path / "index"),
        pass_fds=pass_fds,
        text=True,
    )
    if result.returncode != 0:
        raise SafeGitError(f"could not initialize private Git index: {result.stderr.strip()}")


def _validated_branch_ref(branch: str) -> str:
    if not isinstance(branch, str) or not branch or "\x00" in branch:
        raise SafeGitError("publication branch is invalid")
    branch_ref = f"refs/heads/{branch}"
    result = subprocess.run(
        ["git", "check-ref-format", branch_ref],
        capture_output=True,
        check=False,
        env=_capture_environment(),
        text=True,
    )
    if result.returncode != 0:
        raise SafeGitError("publication branch is invalid")
    return branch_ref


def _read_head(git_fd: int, *, refs_fd: int | None = None) -> str:
    head = _read_regular_file(git_fd, "HEAD").decode().strip()
    if head.startswith("ref: "):
        ref = head.removeprefix("ref: ")
        if not ref.startswith("refs/") or any(part in ("", ".", "..") for part in ref.split("/")):
            raise SafeGitError("checkout HEAD is invalid")
        refs_fd = git_fd if refs_fd is None else refs_fd
        try:
            value = _read_regular_file(refs_fd, ref).decode().strip()
        except FileNotFoundError:
            value = _packed_ref(refs_fd, ref)
    else:
        value = head
    if not _OBJECT_ID.fullmatch(value):
        raise SafeGitError("checkout HEAD is invalid")
    return value


@contextmanager
def inspect_linked_worktree(
    checkout_fd: int, checkout: Path, common_git_fd: int, entry: str, *, owner: int,
) -> Iterator[Callable[..., subprocess.CompletedProcess[str]]]:
    """Expose read-only Git queries with a private config and a copy of the slice index."""
    with ExitStack() as stack:
        def require_owner(fd: int) -> None:
            if os.fstat(fd).st_uid != owner:
                raise SafeGitError("linked worktree metadata belongs to a different uid")

        def opened(parent: int, name: str) -> int:
            fd = _open_directory(parent, name, "linked worktree metadata")
            stack.callback(os.close, fd)
            require_owner(fd)
            return fd

        require_owner(common_git_fd)
        admin_fd = opened(opened(common_git_fd, "worktrees"), entry)
        object_fd = opened(common_git_fd, "objects")
        fds = (checkout_fd, object_fd)
        admin = Path(os.readlink(_fd_path(admin_fd)))
        backlink = _read_regular_file(admin_fd, "gitdir").decode().strip()
        if Path(os.path.abspath(admin / backlink)) != checkout / ".git":
            raise SafeGitError("linked worktree metadata belongs to a different checkout")
        if _read_regular_file(admin_fd, "commondir").strip() != b"../..":
            raise SafeGitError("linked worktree common directory is invalid")
        head = _read_head(admin_fd, refs_fd=common_git_fd)
        index_fd = os.open("index", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=admin_fd)
        source = stack.enter_context(os.fdopen(index_fd, "rb"))
        require_owner(index_fd)
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise SafeGitError("linked checkout index is not a regular file")

        metadata = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="worklink-output-git-")))
        _initialize_metadata(
            metadata, branch_ref="refs/heads/inspect", initial_head=head, object_fd=object_fd,
            user_name=None, user_email=None, credential_settings=(), pass_fds=fds,
        )
        index = metadata / "index"
        with index.open("wb") as dest:
            shutil.copyfileobj(source, dest)

        def run(*args: str, timeout: float) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                ["git", f"--git-dir={metadata / 'git'}", f"--work-tree={_fd_path(checkout_fd)}", *args],
                capture_output=True, check=False, text=True, timeout=timeout,
                env=_publication_environment(index), pass_fds=fds,
            )

        yield run


def _packed_ref(git_fd: int, ref: str) -> str:
    try:
        contents = _read_regular_file(git_fd, "packed-refs").decode()
    except FileNotFoundError as exc:
        raise SafeGitError("checkout HEAD reference is unavailable") from exc
    for line in contents.splitlines():
        if line.startswith(("#", "^")):
            continue
        fields = line.split(" ", 1)
        if len(fields) == 2 and fields[1] == ref:
            return fields[0]
    raise SafeGitError("checkout HEAD reference is unavailable")


def _capture_push_url(repo: Path, branch: str, *, pass_fds: tuple[int, ...]) -> str:
    remote = _git_config_value(repo, f"branch.{branch}.remote", pass_fds=pass_fds) or "origin"
    if remote == ".":
        raise SafeGitError("trusted Git branch has no publication remote")
    values = _git_config_values(repo, f"remote.{remote}.pushurl", pass_fds=pass_fds)
    if not values:
        values = _git_config_values(repo, f"remote.{remote}.url", pass_fds=pass_fds)
    if not values or not values[-1]:
        raise SafeGitError("trusted Git publication URL is unavailable")
    return values[-1]


def _git_config_value(repo: Path, key: str, *, pass_fds: tuple[int, ...]) -> str | None:
    values = _git_config_values(repo, key, pass_fds=pass_fds)
    return values[-1] if values else None


def _git_config_values(repo: Path, key: str, *, pass_fds: tuple[int, ...]) -> list[str]:
    result = subprocess.run(
        [*GIT_WITHOUT_AUTO_MAINTENANCE, "-C", str(repo), "config", "--get-all", key],
        capture_output=True,
        check=False,
        env=_capture_environment(),
        pass_fds=pass_fds,
        text=True,
    )
    if result.returncode == 1:
        return []
    if result.returncode != 0:
        raise SafeGitError(f"could not capture trusted Git setting {key}")
    return result.stdout.splitlines()


def _git_credential_settings(
    repo: Path, *, pass_fds: tuple[int, ...] = (), local_only: bool = False,
) -> tuple[tuple[str, str], ...]:
    """Capture the trusted repository's credential helper settings verbatim.

    ``gh auth setup-git`` — and every other per-host credential setup — writes the
    helper under the URL-scoped ``credential.<url>.helper`` key rather than the plain
    ``credential.helper``. Reading only the unscoped key therefore captured nothing on
    a normally configured host, and the publication pushed with no credentials at all.

    Keys are copied with their scoping intact rather than resolved here, so Git applies
    its own URL matching when the network command runs. That keeps a helper
    scoped to one host from being offered to another, and preserves a multi-helper
    chain and its reset entries in configured order — neither of which survives
    ``--get-urlmatch``, which collapses a chain to its last value.

    The pattern is POSIX: ``git config`` does not honour ``\\s``, so a class written
    as ``[^\\s]`` silently excludes every key containing a literal ``s`` — which is
    every ``https://`` scoped key this exists to read.

    A caller that already inherits system and global config can use ``local_only``
    to supply just the settings that would otherwise be missing.
    """
    scope = ("--local", "--includes") if local_only else ()
    result = subprocess.run(
        [*GIT_WITHOUT_AUTO_MAINTENANCE, "-C", str(repo), "config", *scope, "--null", "--get-regexp",
         r"^credential\.(.+\.)?helper$"],
        capture_output=True,
        check=False,
        env=_capture_environment(),
        pass_fds=pass_fds,
    )
    if result.returncode == 1:
        return ()
    if result.returncode != 0:
        raise SafeGitError("could not capture trusted Git setting credential.helper")
    settings: list[tuple[str, str]] = []
    # With --null, Git separates each key and value with a newline and
    # terminates the record with NUL, preserving multiline shell helpers.
    for entry in os.fsdecode(result.stdout).split("\0"):
        if not entry:
            continue
        key, _, value = entry.partition("\n")
        settings.append((key, value))
    return tuple(settings)


def _repo_slug(url: str) -> str | None:
    value = url.rstrip("/")
    if value.startswith("git@github.com:"):
        value = value.removeprefix("git@github.com:")
    elif "github.com/" in value:
        value = value.rsplit("github.com/", 1)[1]
    else:
        return None
    slug = value.removesuffix(".git")
    return slug if slug.count("/") == 1 and all(slug.split("/")) else None


def _capture_environment() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if not _is_git_or_prompt_environment(key)
    }


def _publication_environment(index_path: Path) -> dict[str, str]:
    environment = _capture_environment()
    environment.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_SYSTEM": os.devnull,
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_PAGER": "cat",
            "PAGER": "cat",
            # Empty, not os.devnull: Git execs the askpass value, and /dev/null is not
            # executable, so naming it reports "cannot exec '/dev/null'" and buries the
            # real cause. Empty disables the helper outright, and GIT_TERMINAL_PROMPT=0
            # above is what actually keeps a missing credential from blocking on a prompt.
            "GIT_ASKPASS": "",
            "SSH_ASKPASS": "",
            "GIT_INDEX_FILE": str(index_path),
        }
    )
    return environment


def _is_git_or_prompt_environment(key: str) -> bool:
    upper = key.upper()
    return (
        upper.startswith("GIT_")
        or upper.startswith("SSH_")
        or upper in {"PAGER", "EDITOR", "VISUAL"}
    )


def _open_directory(directory_fd: int, path: str, label: str) -> int:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
    if sys.platform.startswith("linux"):
        return _openat2(directory_fd, path, flags, label)
    try:
        return os.open(path, flags | os.O_NOFOLLOW, dir_fd=directory_fd)
    except OSError as exc:
        raise SafeGitError(f"{label} is unavailable or unsafe") from exc


def _openat2(directory_fd: int, path: str, flags: int, label: str) -> int:
    class OpenHow(ctypes.Structure):
        _fields_ = (("flags", ctypes.c_uint64), ("mode", ctypes.c_uint64), ("resolve", ctypes.c_uint64))

    how = OpenHow(flags=flags, mode=0, resolve=0x02 | 0x04 | 0x08)
    libc = ctypes.CDLL(None, use_errno=True)
    result = libc.syscall(437, directory_fd, path.encode(), ctypes.byref(how), ctypes.sizeof(how))
    if result >= 0:
        return int(result)
    error = ctypes.get_errno()
    if error == errno.ENOSYS:
        try:
            return os.open(path, flags | os.O_NOFOLLOW, dir_fd=directory_fd)
        except OSError as exc:
            raise SafeGitError(f"{label} is unavailable or unsafe") from exc
    raise SafeGitError(f"{label} is unavailable or unsafe") from OSError(error, os.strerror(error))


def _read_regular_file(directory_fd: int, name: str) -> bytes:
    components = name.split("/")
    with ExitStack() as stack:
        for component in components[:-1]:
            directory_fd = os.open(
                component, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=directory_fd,
            )
            stack.callback(os.close, directory_fd)
        fd = os.open(
            components[-1], os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd,
        )
        stack.callback(os.close, fd)
        value = os.fstat(fd)
        if not stat.S_ISREG(value.st_mode) or value.st_size > _MAX_FILE_BYTES:
            raise SafeGitError(f"Git {name} is not a bounded regular file")
        chunks: list[bytes] = []
        remaining = _MAX_FILE_BYTES + 1
        while remaining:
            chunk = os.read(fd, min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        contents = b"".join(chunks)
        if len(contents) > _MAX_FILE_BYTES:
            raise SafeGitError(f"Git {name} is too large")
        return contents


def _fd_path(fd: int) -> str:
    if sys.platform.startswith("linux"):
        return f"/proc/self/fd/{fd}"
    if sys.platform == "darwin":
        value = fcntl.fcntl(fd, 50, b"\x00" * 1024)
        return os.fsdecode(value.split(b"\x00", 1)[0])
    return f"/dev/fd/{fd}"
