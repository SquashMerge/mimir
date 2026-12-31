"""Controller-owned PR authority and shared local-build admission."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import stat
import time
from typing import TYPE_CHECKING, Any

from mimir.github_identity import same_github_pr_url
from .run_state import WorklinkRunState, runs_dir

if TYPE_CHECKING:
    from .claims import ChainlinkClaims, ClaimRecord

LEDGER = "pr-remediation-v1.json"
_LOCK = "pr-control.lock"
_REPO = re.compile(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+")
_COMMIT_OID = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
BUILDER_CLEANUP_UNVERIFIED = "builder_cleanup_unverified"
_PHASES = {"queued", "running", "publishing", "parked_ci", "terminal", BUILDER_CLEANUP_UNVERIFIED}
_CLASSES = {"issue", "pr"}
_MAX_STATE_BYTES = 32 * 1024 * 1024
MAX_REVIEW_TEXTS = 8
MAX_REQUESTED_CHANGES = 8192
MAX_REVIEW_FEEDBACK = 600

# Pair the delivery ID with its published commit so a receipt added after
# the history read cannot inherit another receipt's proof.
RepairReceiptProofs = frozenset[tuple[str, str]]


class PRControlError(RuntimeError):
    """Authority cannot be established from controller state."""


class PRAttachmentsChanged(PRControlError):
    """New deliveries arrived after the observation used to settle the owner."""


def pr_control_directory(home: Path) -> Path:
    return home.absolute() / ".mimir/cultivate/pr-control"


# The github-poller writes and reads PR control too, and a poller may run on a
# host without Linux O_PATH (macOS). Linux keeps the Worklink daemon's walk
# exactly; elsewhere each component opens O_RDONLY, still without following a
# link. Callers apply the same ownership and mode checks either way.
_HAS_O_PATH = hasattr(os, "O_PATH")


@contextmanager
def _control_directory_fd(path: Path) -> Iterator[int]:
    """Open a PR control path component by component, never following a link."""
    from .daemon_service import PrivateStateError, directory_fd

    if _HAS_O_PATH:
        with directory_fd(path) as fd:
            yield fd
        return
    if not path.is_absolute() or ".." in path.parts:
        raise PrivateStateError("invalid state path")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for component in path.parts[1:]:
            next_fd = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        yield fd
    finally:
        os.close(fd)


def _canonical_repo(repository: str) -> str:
    if not _REPO.fullmatch(repository) or any(p in {".", ".."} for p in repository.split("/")):
        raise ValueError("invalid PR repository")
    return repository.lower()


def _pr_key(repository: str, number: int) -> str:
    if type(number) is not int or number < 1:
        raise ValueError("invalid PR number")
    return f"{_canonical_repo(repository)}#{number}"


def _checked_file(fd: int) -> os.stat_result:
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.geteuid() or info.st_nlink != 1):
        raise PRControlError("invalid PR control file identity")
    return info


def _same_inode(a: os.stat_result, b: os.stat_result) -> bool:
    return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)


def _json_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PRControlError("duplicate member in PR control state")
        result[key] = value
    return result


class ProtectedPRFiles:
    """Dirfd-relative JSON I/O, available only while holding the stable lock."""

    def __init__(self, directory: Path, fd: int, lock: int) -> None:
        self.directory = directory
        self._fd = fd
        self._lock = lock

    def _verify(self) -> None:
        with _control_directory_fd(self.directory) as current:
            info = os.fstat(current)
            if (not _same_inode(info, os.fstat(self._fd))
                    or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700
                    or not _same_inode(_checked_file(self._lock),
                                       os.stat(_LOCK, dir_fd=current, follow_symlinks=False))):
                raise PRControlError("PR control directory or lock changed")

    @contextmanager
    def _file(self, name: str) -> Iterator[int]:
        if not re.fullmatch(r"[a-z][a-z0-9-]*\.json", name):
            raise ValueError("invalid PR control file name")
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self._fd)
        try:
            info = _checked_file(fd)
            if (info.st_size > _MAX_STATE_BYTES
                    or not _same_inode(info, os.stat(name, dir_fd=self._fd, follow_symlinks=False))):
                raise PRControlError("invalid PR control state identity")
            yield fd
        finally:
            os.close(fd)

    def read_json(self, name: str) -> Any:
        try:
            with self._file(name) as fd, os.fdopen(fd, "rb", closefd=False) as stream:
                raw = stream.read(_MAX_STATE_BYTES + 1)
                if len(raw) > _MAX_STATE_BYTES:
                    raise PRControlError("PR control state is too large")
                return json.loads(raw, object_pairs_hook=_json_members, parse_constant=_invalid_constant)
        except (ValueError, RecursionError) as exc:
            raise PRControlError("corrupt PR control state") from exc

    def replace_json(self, name: str, payload: Any) -> None:
        raw = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode()
        if len(raw) > _MAX_STATE_BYTES:
            raise PRControlError("PR control state is too large")
        # Never repair an unexpected inode by silently replacing it.
        try:
            with self._file(name):
                pass
        except FileNotFoundError:
            pass
        temporary = ".write-" + secrets.token_hex(16)
        fd = os.open(temporary, os.O_WRONLY | os.O_EXCL | os.O_CREAT | os.O_NOFOLLOW,
                     0o600, dir_fd=self._fd)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            self._verify()
            os.replace(temporary, name, src_dir_fd=self._fd, dst_dir_fd=self._fd)
            os.fsync(self._fd)
        finally:
            try:
                os.unlink(temporary, dir_fd=self._fd)
            except FileNotFoundError:
                pass

    def remove_json(self, name: str) -> None:
        try:
            with self._file(name):
                self._verify()
                os.unlink(name, dir_fd=self._fd)
                os.fsync(self._fd)
        except FileNotFoundError:
            pass


def _invalid_constant(_value: str) -> None:
    raise PRControlError("invalid number in PR control state")


def _flock_pr_control(fd: int, *, blocking: bool) -> None:
    from mimir.access_control import pr_trust_worker_loop, raise_if_pr_check_cancelled

    if not blocking or pr_trust_worker_loop() is None:
        fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        return

    # An async PR caller waits for its worker to settle before releasing its
    # checkout. Let cancellation end a contended wait even if the owner stays.
    while True:
        raise_if_pr_check_cancelled()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            time.sleep(0.05)
        else:
            raise_if_pr_check_cancelled()
            return


# The authority lock this context already holds, so a reader reached from
# inside it (ordinary claim admission runs the tracker claim under the lock)
# reads the committed state instead of waiting on its own flock.
_HELD_PR_CONTROL: ContextVar[ProtectedPRFiles | None] = ContextVar("held_pr_control", default=None)


@contextmanager
def protected_pr_lock(home: Path, *, create: bool = True, blocking: bool = True) -> Iterator[ProtectedPRFiles | None]:
    """Common authority lock; always acquire it before *waiting* on another lock.

    A read-only caller may pass create=False. An absent directory is empty;
    an initialized directory with a missing lock and existing state is not.
    """
    directory = pr_control_directory(home)
    if create:
        for path in (directory.parent.parent, directory.parent, directory):
            with _control_directory_fd(path.parent) as parent:
                try:
                    os.mkdir(path.name, 0o700, dir_fd=parent)
                except FileExistsError:
                    pass
                else:
                    os.fsync(parent)
    with _control_directory_fd(directory.parent.parent.parent) as home_fd:
        if os.fstat(home_fd).st_uid != os.geteuid():
            raise PRControlError("invalid PR control home owner")
    for ancestor in (directory.parent.parent, directory.parent):
        try:
            with _control_directory_fd(ancestor) as fd:
                info = os.fstat(fd)
                if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                    raise PRControlError("invalid PR control parent identity")
        except FileNotFoundError:
            if create:
                raise
            yield None
            return
    with ExitStack() as stack:
        try:
            fd = stack.enter_context(_control_directory_fd(directory))
        except FileNotFoundError:
            if create or os.path.lexists(directory):
                raise
            yield None
            return
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise PRControlError("invalid PR control directory")
        flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            lock = os.open(_LOCK, flags, dir_fd=fd)
        except FileNotFoundError:
            entries = os.listdir(fd)
            try:
                # A competing initializer may have committed between ENOENT
                # and readdir. Open its sidecar rather than replacing it.
                lock = os.open(_LOCK, flags, dir_fd=fd)
            except FileNotFoundError:
                if entries:
                    raise PRControlError("PR control state has no lock") from None
                if not create:
                    yield None
                    return
                try:
                    lock = os.open(_LOCK, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
                except FileExistsError:
                    lock = os.open(_LOCK, flags, dir_fd=fd)
        stack.callback(os.close, lock)
        _checked_file(lock)
        _flock_pr_control(lock, blocking=blocking)
        files = ProtectedPRFiles(directory, fd, lock)
        files._verify()
        token = _HELD_PR_CONTROL.set(files)
        try:
            yield files
        finally:
            _HELD_PR_CONTROL.reset(token)


def _new_ledger() -> dict[str, Any]:
    return {
        "version": 1, "next_ready_sequence": 1, "last_admitted_class": None,
        "pending_leaves": {}, "leaf_bindings": {}, "prs": {}, "deliveries": {}, "issues": {},
        "publication_releases": {}, "remote_claims": {}, "ci_probes": {},
    }


def _record(kind: str, owner_id: str, phase: str, **values: Any) -> dict[str, Any]:
    return {
        "owner_kind": kind, "owner_id": owner_id, "phase": phase,
        "order": None, "members": [], "attachments": [], "ready_sequence": None, "slot": False,
        "controller_identity": None, "launch_generation": 0, "cas": None,
        "result": None, "ci": None, "comment": None, "head_repo": None, "head_ref": None,
        # The repair's own failures (red CI on its candidate, a refused update):
        # the retry budget. ``launch_generation`` is only the fence.
        "charged": 0,
        **values,
    }


def _positive(value: Any) -> bool:
    return type(value) is int and value > 0


def _valid_repair_receipt(receipt: Any) -> bool:
    if not isinstance(receipt, dict) or receipt.keys() != {"published_head", "omitted_excerpts"}:
        return False
    head, omissions = receipt["published_head"], receipt["omitted_excerpts"]
    return (
        isinstance(head, str) and _COMMIT_OID.fullmatch(head) is not None
        and isinstance(omissions, (list, tuple))
        and all(isinstance(item, (list, tuple)) and len(item) == 2
                and isinstance(item[0], str) and item[0].strip() and _positive(item[1])
                for item in omissions)
    )


def _validate_ledger(state: Any) -> None:
    if (not isinstance(state, dict) or state.keys() != _new_ledger().keys()
            or type(state["version"]) is not int or state["version"] != 1
            or not _positive(state["next_ready_sequence"])
            or state["last_admitted_class"] not in (*_CLASSES, None)
            or any(not isinstance(state[k], dict) for k in
                   ("pending_leaves", "leaf_bindings", "prs", "deliveries", "issues",
                    "publication_releases", "remote_claims", "ci_probes"))):
        raise PRControlError("invalid PR control ledger")
    for owner, release in state["publication_releases"].items():
        if (not isinstance(release, dict)
                or release.keys() != {"issue_id", "attempt", "pr_url", "reason", "released_at",
                                      "from_ci_wait", "checkpoint_payload", "retired", "pending_open"}
                or not _positive(release["issue_id"]) or not _positive(release["attempt"])
                or owner != f"{release['issue_id']}/{release['attempt']}"
                or not isinstance(release["reason"], str) or not release["reason"].strip()
                or type(release["from_ci_wait"]) is not bool or type(release["retired"]) is not bool
                or not isinstance(release["pr_url"], str)
                or re.fullmatch(r"https://github\.com/[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+/pull/[1-9]\d*", release["pr_url"]) is None
                or datetime.fromisoformat(release["released_at"]).utcoffset() is None
                or (release["from_ci_wait"] and release["pending_open"] is not None)
                or (release["checkpoint_payload"] is not None) != (release["from_ci_wait"] and not release["retired"])
                or (release["checkpoint_payload"] is not None and not isinstance(release["checkpoint_payload"], dict))
                or (release["pending_open"] is not None and (release["retired"] or not isinstance(release["pending_open"], dict)))):
            raise PRControlError("invalid protected publication release")
        issue, attempt = release["issue_id"], release["attempt"]
        _, _, _, org, repo, _, _ = release["pr_url"].split("/")
        _canonical_repo(f"{org}/{repo}")
        if release["checkpoint_payload"] is not None:
            from .ci_recovery import _parse_checkpoint

            _, claim, evidence = _parse_checkpoint(
                Path(f"{issue}.json"), release["checkpoint_payload"], authority_home=None,
            )
            if ((claim.issue_id, claim.attempt) != (issue, attempt)
                    or not same_github_pr_url(evidence.pr_url, release["pr_url"])):
                raise PRControlError("protected release checkpoint differs from the verified publication")
        if (pending := release["pending_open"]) is not None:
            from .claims import claim_records_from_comments

            [claim] = claim_records_from_comments([pending["recovery"]["claim"]])
            run = WorklinkRunState.from_json(pending["recovery"]["state"])
            if ((pending["issue"], pending["attempt"], claim.issue_id, claim.attempt, run.issue_id, run.attempt)
                    != (issue, attempt, issue, attempt, issue, attempt)
                    or pending["repository"] != f"{org}/{repo}".lower()
                    or pending["head_ref"] != f"refs/heads/{run.branch}"):
                raise PRControlError("protected release pending attempt differs from the verified publication")
    sequences = set()

    def sequence(value: Any) -> None:
        if not _positive(value) or value >= state["next_ready_sequence"] or value in sequences:
            raise PRControlError("invalid PR control ready sequence")
        sequences.add(value)

    for key, row in state["issues"].items():
        if re.fullmatch(r"[1-9]\d*", key) is None or not isinstance(row, dict) or not _positive(row.get("expires")):
            raise PRControlError("invalid issue waiter")
        sequence(row.get("sequence"))
    for key, row in state["pending_leaves"].items():
        if (not isinstance(row, dict) or not _positive(row.get("issue")) or not _positive(row.get("attempt"))
                or key != f"{row['issue']}/{row['attempt']}"
                or _canonical_repo(row["repository"]) != row["repository"]
                or _canonical_repo(row["head_repo"]) != row["head_repo"]
                or not isinstance(row.get("head_ref"), str) or not row["head_ref"].startswith("refs/heads/")):
            raise PRControlError("invalid pending leaf")
    for key, row in state["prs"].items():
        repo, _, number = key.partition("#")
        if (_pr_key(repo, int(number)) != key or not isinstance(row, dict)
                or row.keys() != _record("", "", "").keys()
                or row["phase"] not in _PHASES or row["owner_kind"] not in {"leaf", "pr"}
                or not isinstance(row["owner_id"], str) or not row["owner_id"]
                or type(row["slot"]) is not bool or not isinstance(row["attachments"], list)
                or not isinstance(row["members"], list)
                or type(row["launch_generation"]) is not int or row["launch_generation"] < 0
                or type(row["charged"]) is not int or row["charged"] < 0
                or row["slot"] != (row["owner_kind"] == "pr" and row["phase"] in {"running", "publishing"})
                or (row["owner_kind"] == "pr") != isinstance(row["order"], dict)
                or (row["phase"] == "queued") != (row["ready_sequence"] is not None)):
            raise PRControlError("invalid protected PR record")
        if row["phase"] in {"queued", BUILDER_CLEANUP_UNVERIFIED} and row["owner_kind"] != "pr":
            raise PRControlError("invalid protected PR owner kind")
        if row["phase"] == "queued":
            sequence(row["ready_sequence"])
        if (_canonical_repo(row["head_repo"]) != row["head_repo"]
                or not row["head_ref"].startswith("refs/heads/")):
            raise PRControlError("invalid protected PR head")
        if row["owner_kind"] == "pr":
            source = state["deliveries"].get(row["owner_id"])
            statuses = {"consumed", "stale", "expired"} if row["phase"] == "terminal" else {"queued"}
            if (not isinstance(source, dict)
                    or source.get("mode", "code_change") != "code_change"
                    or source.get("status") not in statuses
                    or (source.get("key"), source.get("order"), source.get("head_repo"), source.get("head_ref"))
                    != (key, row["order"], row["head_repo"], row["head_ref"])):
                raise PRControlError("protected PR order differs from its source")
        elif state["leaf_bindings"].get(row["owner_id"], {}).get("key") != key:
            raise PRControlError("protected leaf has no exact binding")
        members = row["members"]
        if members:
            if (row["owner_kind"] != "pr" or row["phase"] == "terminal"
                    or source.get("standalone")
                    or not all(isinstance(member, str) for member in members)
                    or len(set(members)) != len(members) or row["owner_id"] in members
                    or not set(members).isdisjoint(row["attachments"])):
                raise PRControlError("invalid protected review batch")
            for delivery_id in members:
                member = state["deliveries"].get(delivery_id)
                if (not isinstance(member, dict) or member.get("status") != "queued" or member.get("standalone")
                        or member.get("mode", "code_change") != "code_change"
                        or (member.get("key"), member.get("head_repo"), member.get("head_ref"))
                        != (key, row["head_repo"], row["head_ref"])):
                    raise PRControlError("invalid protected review batch member")
            if _batch_order(state, row) is None:
                raise PRControlError("incompatible or oversized protected review batch")
        for delivery in row["attachments"]:
            proof = state["deliveries"].get(delivery)
            if not isinstance(proof, dict) or proof.get("key") != key or proof.get("status") != "attached":
                raise PRControlError("invalid attached PR delivery")
    for row in state["deliveries"].values():
        if (not isinstance(row, dict)
                or not isinstance(row.get("order"), dict) or not _positive(row.get("expires"))):
            raise PRControlError("invalid PR delivery")
        key, status = row.get("key"), row.get("status")
        if not isinstance(key, str):
            raise PRControlError("invalid PR delivery target")
        repo, _, number = key.partition("#")
        if not number.isdecimal() or _pr_key(repo, int(number)) != key:
            raise PRControlError("invalid PR delivery target")
        mode = row.get("mode", "code_change")
        if (status not in {
                "code_change": {"queued", "attached", "consumed", "stale", "expired", "refused_stale"},
                "attach_only": {"attached", "consumed", "owner_finished", "expired", "refused_stale"},
                "no_job": {"no_job", "refused_stale", "unsettled"},
            }.get(mode, ())
                or (status not in {"no_job", "refused_stale", "unsettled"} and key not in state["prs"])
                or (mode != "code_change" and row["order"])
                or (mode == "code_change" and status == "refused_stale" and row["order"])
                or ("repair_receipt" in row and (
                    mode != "code_change" or status != "consumed" or not _valid_repair_receipt(row["repair_receipt"])
                ))
                or ("attachment" in row and (
                    mode != "attach_only" or not isinstance(row["attachment"], dict)
                ))
                 or ("reason" in row and (mode != "no_job" or not isinstance(row["reason"], str)))
                 or ("standalone" in row and (
                     mode != "code_change" or row["standalone"] is not True or not _is_review_order(row["order"])
                 ))
                 or ("last_launch_generation" in row and (
                     mode != "code_change" or not _positive(row["last_launch_generation"])
                 ))
                or ("submission" in row and not isinstance(row["submission"], str))):
            raise PRControlError("invalid PR delivery disposition")
    for owner, binding in state["leaf_bindings"].items():
        if (not re.fullmatch(r"[1-9]\d*/[1-9]\d*", owner) or not isinstance(binding, dict)
                or binding.get("key") not in state["prs"] or owner in state["pending_leaves"]
                or (binding.get("checkpoint") is not None
                    and not re.fullmatch(r"[0-9a-f]{64}", binding["checkpoint"]))):
            raise PRControlError("invalid protected leaf binding")


def _read_ledger(files: ProtectedPRFiles | None, *, require_existing: bool = False) -> dict[str, Any]:
    if files is None:
        if require_existing:
            raise PRControlError("PR control ledger is unavailable")
        return _new_ledger()
    try:
        state = files.read_json(LEDGER)
    except FileNotFoundError:
        if require_existing:
            raise PRControlError("PR control ledger is missing") from None
        return _new_ledger()
    try:
        if isinstance(state, dict):
            state.setdefault("publication_releases", {})
            state.setdefault("remote_claims", {})
            state.setdefault("ci_probes", {})
            for release in state["publication_releases"].values():
                if isinstance(release, dict):
                    release.setdefault("pending_open", None)
            for row in state["prs"].values():
                if isinstance(row, dict):
                    row.setdefault("members", [])
        _validate_ledger(state)
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise PRControlError("invalid PR control ledger") from exc
    return state


def read_pr_ledger(home: Path, *, blocking: bool = True) -> dict[str, Any]:
    """Internal controller snapshot; never return this through a poller/tool."""
    with protected_pr_lock(home, create=False, blocking=blocking) as files:
        return _read_ledger(files)


def committed_pr_ledger(home: Path) -> dict[str, Any]:
    """The committed ledger, read under this context's held authority lock if it holds one.

    Release state is read from here, never from the derived release marker.
    """
    held = _HELD_PR_CONTROL.get()
    if held is not None:
        try:
            same = _same_inode(os.stat(pr_control_directory(home)), os.fstat(held._fd))
        except FileNotFoundError:
            same = False
        if same:
            held._verify()
            return _read_ledger(held)
    return read_pr_ledger(home)


@contextmanager
def locked_pr_ledger(files: ProtectedPRFiles) -> Iterator[dict[str, Any]]:
    state = _read_ledger(files)
    before = deepcopy(state)
    yield state
    if state != before:
        _validate_ledger(state)
        files.replace_json(LEDGER, state)


@contextmanager
def pr_ledger_transaction(home: Path) -> Iterator[dict[str, Any]]:
    """Commit a controller-only ledger update once, or leave the old state intact."""
    with protected_pr_lock(home) as files:
        assert files is not None
        with locked_pr_ledger(files) as state:
            yield state


@dataclass(frozen=True)
class PROwner:
    owner_kind: str
    owner_id: str
    phase: str
    delivery_disposition: str | None = None


def resolve_pr_owner(
    home: Path, repository: str, number: int, *, delivery_id: str | None = None,
    head_repo: str | None = None, head_ref: str | None = None,
) -> PROwner | None:
    """Read-only projection for the trusted poller, never an authority input."""
    key = _pr_key(repository, number)
    state = read_pr_ledger(home)
    row = state["prs"].get(key)
    if row is None:
        if head_repo is not None and head_ref is not None:
            branch_owner = _pending_branch_owner(state, repository.lower(), _canonical_repo(head_repo), head_ref)
            if branch_owner is not None:
                return PROwner("leaf", branch_owner, "publishing")
        return None
    delivery = state["deliveries"].get(delivery_id)
    return PROwner(row["owner_kind"], row["owner_id"], row["phase"],
                   delivery["status"] if delivery is not None and delivery["key"] == key else None)


def pr_delivery_disposition(home: Path, repository: str, number: int, delivery_id: str) -> str | None:
    """Read a business receipt without requiring or exposing an owner or order."""
    delivery = read_pr_ledger(home)["deliveries"].get(delivery_id)
    return delivery["status"] if delivery and delivery["key"] == _pr_key(repository, number) else None


def _next_sequence(state: dict[str, Any]) -> int:
    sequence = state["next_ready_sequence"]
    state["next_ready_sequence"] += 1
    return sequence


def _pending_branch_owner(state: dict[str, Any], repo: str, head_repo: str, head_ref: str) -> str | None:
    return next((owner for owner, row in state["pending_leaves"].items()
                 if (row["repository"], row["head_repo"], row["head_ref"]) == (repo, head_repo, head_ref)), None)


def _unbound_pr_defers_admission(
    home: Path, repository: str, number: int, state: dict[str, Any], *,
    head_repo: str, head_ref: str, check_legacy: bool,
) -> bool:
    return (
        _pending_branch_owner(state, repository.lower(), head_repo, head_ref) is not None
        or check_legacy and _legacy_ownership_refusal(home, repository, number, state) is not None
    )


def pr_remediation_has_no_live_owner(
    home: Path, repository: str, number: int, *, head_repo: str, head_ref: str,
) -> bool:
    """Snapshot for triage guidance only; admission checks again under its lock."""
    state = read_pr_ledger(home, blocking=False)
    row = state["prs"].get(_pr_key(repository, number))
    return (row is None or row["phase"] == "terminal") and not _unbound_pr_defers_admission(
        home, repository, number, state,
        head_repo=_canonical_repo(head_repo), head_ref=head_ref, check_legacy=row is None,
    )


def protected_leaf_claim_refusal(state: dict, issue: int) -> str | None:
    if any(row["issue"] == issue for row in state["pending_leaves"].values()):
        return "publication_intent_exists"
    prefix = f"{issue}/"
    for owner, binding in state["leaf_bindings"].items():
        if owner.startswith(prefix):
            row = state["prs"][binding["key"]]
            if (binding.get("payload") is not None or binding.get("terminal") is not None
                    or (row["owner_id"] == owner and row["phase"] == "parked_ci")):
                return "ci_wait_recovery_required"
            if row["owner_id"] == owner and row["phase"] == "publishing":
                return "publication_intent_exists"
    if any(owner.startswith(prefix) and not release["retired"]
           for owner, release in state["publication_releases"].items()):
        return "publication_intent_exists"
    return None


def begin_leaf_publication(
    home: Path, repository: str, branch: str, issue: int, attempt: int, *, head_repo: str,
    recovery: dict | None = None,
) -> None:
    repo = _canonical_repo(repository)
    head_repo = _canonical_repo(head_repo)
    owner = f"{issue}/{attempt}"
    with pr_ledger_transaction(home) as state:
        if (protected_leaf_claim_refusal(state, issue) is not None
                or owner in state["leaf_bindings"]
                or _pending_branch_owner(state, repo, head_repo, f"refs/heads/{branch}") is not None):
            raise PRControlError("leaf PR open requires reconciliation of a pending provider effect")
        state["pending_leaves"][owner] = {
            "repository": repo, "head_repo": head_repo, "head_ref": f"refs/heads/{branch}",
            "issue": issue, "attempt": attempt, "recovery": recovery, "open_stage": "prepared",
        }


def leaf_open_recovery(home: Path, issue: int) -> tuple[dict, str | None] | None:
    state = read_pr_ledger(home)
    pending = [(row, None) for row in state["pending_leaves"].values() if row["issue"] == issue]
    for owner, binding in state["leaf_bindings"].items():
        row = state["prs"][binding["key"]]
        if owner.startswith(f"{issue}/") and binding.get("open") is not None:
            if ((row["owner_id"] == owner and row["phase"] == "publishing")
                    or not binding["open"].get("marker_retired")
                    or (binding.get("terminal") and binding.get("payload") is None)):
                pending.append((binding["open"], _leaf_url(binding)))
    if len(pending) > 1:
        raise PRControlError("multiple pending leaf publications for one issue")
    return pending[0] if pending else None


def publishing_leaf_open(state: dict, issue: int, attempt: int) -> tuple[dict, str] | None:
    owner = f"{issue}/{attempt}"
    binding = state["leaf_bindings"].get(owner)
    if binding is not None and binding.get("open") is not None:
        row = state["prs"][binding["key"]]
        if row["owner_kind"] == "leaf" and row["owner_id"] == owner and row["phase"] == "publishing":
            return binding["open"], _leaf_url(binding)
    return None


def set_leaf_open_stage(
    home: Path, issue: int, attempt: int, stage: str, *, body_digest: str | None = None,
) -> None:
    with pr_ledger_transaction(home) as state:
        intent = state["pending_leaves"][f"{issue}/{attempt}"]
        if (intent.get("open_stage"), stage) not in {("prepared", "sending"), ("sending", "not_started")}:
            raise PRControlError("invalid leaf publication stage")
        intent["open_stage"] = stage
        if body_digest is not None:
            intent["body_digest"] = body_digest


def discard_unstarted_leaf_open(home: Path, issue: int, attempt: int) -> None:
    with pr_ledger_transaction(home) as state:
        owner = f"{issue}/{attempt}"
        intent = state["pending_leaves"].get(owner, {})
        if intent.get("open_stage") not in {"prepared", "not_started"} and not intent.get("not_started"):
            raise PRControlError("leaf PR open may still have a provider effect")
        del state["pending_leaves"][owner]


def discard_unopened_leaf_open(state: dict, issue: int, attempt: int, pending: dict) -> None:
    """Commit an operator no-PR release of exactly the verified pending open.

    The caller holds the issue lease, the provider-open lock and this ledger's
    lock, and has verified that GitHub lists no PR in any state for its branch.
    """
    owner = f"{issue}/{attempt}"
    if state["pending_leaves"].get(owner) != pending or owner in state["leaf_bindings"]:
        raise PRControlError("pending provider open differs from the verified no-PR release")
    del state["pending_leaves"][owner]


def retire_leaf_open_marker(home: Path, issue: int, attempt: int) -> None:
    path = home / "state/worklink/publications" / f"{issue}.json"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_size > 1024
                or json.loads(stream.read(1025)) != {"issue": issue, "attempt": attempt}
                or not _same_inode(info, path.lstat())):
            raise PRControlError("ordinary publication marker differs from protected attempt")
        path.unlink(missing_ok=True)


def mark_leaf_open_marker_retired(home: Path, issue: int, attempt: int) -> None:
    with pr_ledger_transaction(home) as state:
        binding = state["leaf_bindings"].get(f"{issue}/{attempt}")
        if binding is not None and binding.get("open") is not None:
            binding["open"]["marker_retired"] = True


@contextmanager
def leaf_provider_open_lock(home: Path, issue: int) -> Iterator[int]:
    """Exclude an in-flight gh process even if its controller has died."""
    from .daemon_service import directory_fd

    if not _positive(issue):
        raise ValueError("invalid issue ID")
    name = f"leaf-open-{issue}.lock"
    with directory_fd(pr_control_directory(home)) as directory:
        fd = os.open(name, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=directory)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not _same_inode(_checked_file(fd), os.stat(name, dir_fd=directory, follow_symlinks=False)):
                raise PRControlError("leaf publication lock changed")
            yield fd
        finally:
            # Do not unlock explicitly: an inherited descriptor must retain it
            # if controller execution is interrupted before the child exits.
            os.close(fd)


def bind_leaf_publication(home: Path, issue: int, attempt: int, pr_url: str) -> None:
    """Bind a provider result before clearing the crash-gap intent, in one commit."""
    from .ci_gate import _PR

    match = _PR.fullmatch(pr_url)
    if match is None:
        raise PRControlError("invalid leaf publication PR")
    key = _pr_key(match[1], int(match[2]))
    owner = f"{issue}/{attempt}"
    with pr_ledger_transaction(home) as state:
        pending = state["pending_leaves"].get(owner)
        previous = state["prs"].get(key)
        if pending is None and previous is not None and (
            previous["owner_kind"], previous["owner_id"]
        ) == ("leaf", owner):
            return
        if (pending is None or pending["repository"] != match[1].lower()
                or (previous is not None and previous["phase"] != "terminal")):
            raise PRControlError("leaf PR publication conflicts with protected ownership")
        state["prs"][key] = _record("leaf", owner, "publishing",
                                     head_repo=pending["head_repo"], head_ref=pending["head_ref"])
        state["leaf_bindings"][owner] = {"key": key, "checkpoint": None, "open": pending}
        if "body_digest" in pending:
            state["leaf_bindings"][owner]["body_digest"] = pending["body_digest"]
        del state["pending_leaves"][owner]


def leaf_pr_body_baseline(home: Path, repository: str, number: int) -> tuple[str, str | None] | None:
    """Find the original Worklink leaf and its last published description, if recorded."""
    key = _pr_key(repository, number)
    matches = [(owner, binding.get("body_digest"))
               for owner, binding in read_pr_ledger(home)["leaf_bindings"].items() if binding["key"] == key]
    if len(matches) != 1:
        return None
    return matches[0]


def record_leaf_pr_body(
    home: Path, repository: str, number: int, baseline: tuple[str, str | None], digest: str,
) -> None:
    with pr_ledger_transaction(home) as state:
        owner, previous = baseline
        binding = state["leaf_bindings"][owner]
        if (binding["key"], binding.get("body_digest")) != (_pr_key(repository, number), previous):
            raise PRControlError("leaf PR body baseline changed")
        binding["body_digest"] = digest
        binding.pop("body_digest_pending", None)


def leaf_pr_body_pending(home: Path, owner: str) -> str | None:
    """The description digest of an edit whose outcome was never confirmed."""
    return read_pr_ledger(home)["leaf_bindings"][owner].get("body_digest_pending")


def begin_leaf_pr_body(
    home: Path, repository: str, number: int, baseline: tuple[str, str | None], digest: str,
) -> None:
    """Record an edit before sending it so Worklink can recognize it after a crash."""
    with pr_ledger_transaction(home) as state:
        owner, previous = baseline
        binding = state["leaf_bindings"][owner]
        if (binding["key"], binding.get("body_digest")) != (_pr_key(repository, number), previous):
            raise PRControlError("leaf PR body baseline changed")
        binding["body_digest_pending"] = digest


def mark_leaf_ci(
    home: Path, issue: int, attempt: int, pr_url: str, *,
    head: str, deadline: str | None, checkpoint: str, payload: dict, remote_claim: dict | None,
) -> None:
    """An ordinary producer can park only its own previously bound PR."""
    with pr_ledger_transaction(home) as state:
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] != "terminal":
            binding = state["leaf_bindings"][f"{issue}/{attempt}"]
            if binding.get("terminal") is not None:
                raise PRControlError("cannot replace a terminal CI decision")
            row.update(phase="parked_ci", ci={"head": head, "deadline": deadline})
            binding.update(checkpoint=checkpoint, payload=payload)
            if binding.get("open", {}) and binding["open"].get("marker_retired"):
                binding["open"] = None
            binding.pop("charged_before_launch", None)
            state["ci_probes"].pop(str(issue), None)
        elif f"{issue}/{attempt}" in state["leaf_bindings"]:
            raise PRControlError("CI checkpoint no longer owns the protected leaf")
        else:
            _verified_leaf_binding(state, issue, attempt, pr_url, checkpoint)
        freed = remote_claim is not None and state["remote_claims"].get(str(issue)) != remote_claim
        if remote_claim is None:
            state["remote_claims"].pop(str(issue), None)
        else:
            state["remote_claims"][str(issue)] = remote_claim
    if freed:
        from mimir.poller_triggers import notify_poller

        notify_poller(home, "worklink-ready-queue", reason="worklink_slot_released")


def is_protected_leaf(home: Path, issue: int, attempt: int) -> bool:
    return f"{issue}/{attempt}" in read_pr_ledger(home)["leaf_bindings"]


def verify_leaf_ci(home: Path, issue: int, attempt: int, pr_url: str, checkpoint: str) -> bool:
    """Corroborate a checkpoint without importing pre-upgrade leaf authority."""
    return _verified_leaf_binding(read_pr_ledger(home), issue, attempt, pr_url, checkpoint) is not None


def update_leaf_ci_checkpoint(
    home: Path, issue: int, attempt: int, pr_url: str, *, previous: str, checkpoint: str, payload: dict,
) -> None:
    with pr_ledger_transaction(home) as state:
        binding = _verified_leaf_binding(state, issue, attempt, pr_url, previous)
        if binding is not None:
            if binding.get("terminal") is not None:
                raise PRControlError("cannot update reruns after terminal CI decision")
            binding.update(checkpoint=checkpoint, payload=payload)


def _verified_leaf_binding(
    state: dict[str, Any], issue: int, attempt: int, pr_url: str, checkpoint: str,
) -> dict[str, Any] | None:
    owner = f"{issue}/{attempt}"
    if owner not in state["leaf_bindings"]:
        from .ci_gate import _PR

        match = _PR.fullmatch(pr_url)
        if (protected_leaf_claim_refusal(state, issue) is not None or match is None
                or _pr_key(match[1], int(match[2])) in state["prs"]):
            raise PRControlError("CI checkpoint has no matching protected leaf publication")
        return None
    binding = state["leaf_bindings"][owner]
    if (not same_github_pr_url(_leaf_url(binding), pr_url)
            or binding["checkpoint"] != checkpoint):
        raise PRControlError("CI checkpoint differs from the protected leaf publication")
    return binding


def _leaf_url(binding: dict) -> str:
    repo, number = binding["key"].split("#")
    return f"https://github.com/{repo}/pull/{number}"


def leaf_ci_recoveries(home: Path, *, blocking: bool = True) -> dict[int, dict]:
    state = read_pr_ledger(home, blocking=blocking)
    recoveries = {}
    for owner, binding in state["leaf_bindings"].items():
        issue, _ = map(int, owner.split("/"))
        if binding.get("payload") is not None:
            if issue in recoveries:
                raise PRControlError("multiple protected CI checkpoints for one issue")
            recoveries[issue] = binding["payload"]
    for release in state["publication_releases"].values():
        if release.get("checkpoint_payload") is not None and not release.get("retired"):
            recoveries[release["issue_id"]] = release["checkpoint_payload"]
    return recoveries


def bound_leaf_settlements(home: Path) -> dict[int, dict]:
    """Only assigned ordinary cleanup, not a sweep of ambiguous provider opens."""
    return {
        int(owner.split("/")[0]): binding["open"]["recovery"]["state"]
        for owner, binding in read_pr_ledger(home)["leaf_bindings"].items()
        if binding.get("open") and binding["open"].get("recovery")
        and ((binding.get("terminal") is not None and binding.get("payload") is None)
             or (binding.get("terminal") is None and binding.get("payload") is not None
                 and not binding["open"].get("marker_retired")))
    }


def _bound_leaf(state: dict[str, Any], issue: int, attempt: int, pr_url: str) -> dict[str, Any] | None:
    from .ci_gate import _PR

    match = _PR.fullmatch(pr_url)
    if match is None:
        raise PRControlError("invalid leaf publication PR")
    row = state["prs"].get(_pr_key(match[1], int(match[2])))
    if row is not None and (row["owner_kind"], row["owner_id"]) == ("leaf", f"{issue}/{attempt}"):
        return row
    return None


def record_leaf_ci_terminal(home: Path, issue: int, attempt: int, pr_url: str, decision: dict) -> bool:
    with pr_ledger_transaction(home) as state:
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] in {"publishing", "parked_ci"}:
            binding = state["leaf_bindings"][f"{issue}/{attempt}"]
            # A terminal record must retain its exact checkpoint until replay
            # completes, even if the ordinary file has already disappeared.
            if row["phase"] == "parked_ci" and binding.get("payload") is None:
                raise PRControlError("protected CI recovery payload is missing")
            if binding.get("terminal") not in (None, decision):
                raise PRControlError("protected CI terminal decision changed")
            binding["terminal"] = decision
            return True
        if f"{issue}/{attempt}" in state["leaf_bindings"]:
            raise PRControlError("CI terminal decision has no parked leaf")
        return False


def read_leaf_ci_terminal(home: Path, issue: int, attempt: int, pr_url: str) -> dict[str, Any] | None:
    binding = read_pr_ledger(home)["leaf_bindings"].get(f"{issue}/{attempt}")
    if binding is not None and same_github_pr_url(_leaf_url(binding), pr_url):
        return binding.get("terminal")
    return None


def retire_leaf_ci(home: Path, issue: int, attempt: int, pr_url: str) -> None:
    with pr_ledger_transaction(home) as state:
        binding = state["leaf_bindings"].get(f"{issue}/{attempt}")
        if binding is not None and same_github_pr_url(_leaf_url(binding), pr_url):
            row = _bound_leaf(state, issue, attempt, pr_url)
            if row is not None and row["phase"] != "terminal":
                raise PRControlError("cannot retire a live protected CI checkpoint")
            binding.update(checkpoint=None, payload=None, terminal=None, open=None)
            state["ci_probes"].pop(str(issue), None)


def finish_leaf_publication(home: Path, issue: int, attempt: int, pr_url: str) -> None:
    with pr_ledger_transaction(home) as state:
        binding = state["leaf_bindings"].get(f"{issue}/{attempt}")
        if binding is not None and not same_github_pr_url(_leaf_url(binding), pr_url):
            raise PRControlError("terminal PR differs from the protected leaf")
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] != "terminal":
            _advance_owner(state, row, covered=(), now=int(time.time()))
            if binding.get("terminal") is None:
                binding.pop("open", None)


def publication_is_verified_released(state: dict, issue: int, attempt: int, pr_url: str) -> bool:
    release = state["publication_releases"].get(f"{issue}/{attempt}")
    return release is not None and same_github_pr_url(release["pr_url"], pr_url)


def commit_publication_release(
    state: dict, record: dict, *, checkpoint_payload: dict | None, pending_open: dict | None = None,
    probe: dict | None = None,
) -> None:
    """Commit the existing operator command's verified decision, not its audit marker."""
    from .ci_recovery import _checkpoint_identity

    issue, attempt, pr_url = record["issue_id"], record["attempt"], record["pr_url"]
    owner = f"{issue}/{attempt}"
    binding = state["leaf_bindings"].get(owner)
    pending = state["pending_leaves"].get(owner)
    publishing = publishing_leaf_open(state, issue, attempt)
    expected_open = publishing[0] if publishing is not None else pending
    if pending_open != expected_open or publishing is not None and not same_github_pr_url(publishing[1], pr_url):
        raise PRControlError("pending provider open differs from the verified operator release")
    if binding is not None:
        if not same_github_pr_url(_leaf_url(binding), pr_url):
            raise PRControlError("operator release differs from the protected leaf PR")
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is None or binding.get("terminal") is not None:
            raise PRControlError("operator release no longer owns the protected PR")
        if (row["phase"] == "parked_ci") != (checkpoint_payload is not None):
            raise PRControlError("operator release does not match the protected leaf phase")
        if (str(issue) in state["ci_probes"] and
                (probe is None or probe["lock"] is None and probe.get("stage") != "prepared")):
            raise PRControlError("operator release cannot retire an unresolved tracker reservation request")
        if checkpoint_payload is not None and binding["checkpoint"] != _checkpoint_identity(checkpoint_payload):
            raise PRControlError("operator release does not match the protected CI checkpoint")
        _advance_owner(state, row, covered=(), now=int(time.time()))
        binding.update(checkpoint=None, payload=None, open=None)
        state["ci_probes"].pop(str(issue), None)
    else:
        from .ci_gate import _PR

        match = _PR.fullmatch(pr_url)
        if match is None or _pr_key(match[1], int(match[2])) in state["prs"]:
            raise PRControlError("operator release has no matching protected owner")
    state["publication_releases"][owner] = {
        **record, "checkpoint_payload": checkpoint_payload, "retired": False, "pending_open": pending_open,
    }
    if pending is not None:
        del state["pending_leaves"][owner]


def _review_versions(feedback: Iterable[dict[str, Any]]) -> set[tuple[str, int, str]]:
    return {(item["source_type"], item["provider_id"], item["version"]) for item in feedback}


def _is_review_order(order: dict[str, Any]) -> bool:
    return (order.get("kind") == "pr_remediation" and bool(order.get("feedback"))
            and order.get("ci_limit") is None and order.get("base_update") is None)


def _review_context(delivery: dict[str, Any]) -> tuple | None:
    order = delivery["order"]
    if delivery.get("mode", "code_change") != "code_change" or not _is_review_order(order):
        return None
    # An exact-head handoff has no authority on another input head, even if
    # the event ID and version happen to match there.
    return (
        delivery["key"], delivery["head_repo"], delivery["head_ref"],
        order["repo_slug"], order["pr_number"], order["pr_author"], order["head_repo"], order["head_ref"],
        order["base_repo"], order["base_ref"], order["ownership_basis"], order.get("handoff"),
        order["head_oid"] if order.get("handoff") is not None else None, tuple(order["suite_ids"]),
    )


def _combine_reviews(deliveries: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Derive the brief without changing the admitted orders or their authority."""
    first = deliveries[0]
    context = _review_context(first)
    if context is None:
        return None
    reviews, feedback, requests = {}, {}, {}
    for delivery in deliveries:
        if _review_context(delivery) != context:
            return None
        order = delivery["order"]
        requests[order["requested_changes"]] = None
        sources = set()
        for item in order["feedback"]:
            key = (item["source_type"], item["provider_id"])
            prior = feedback.get(key)
            if prior is not None and prior["version"] != item["version"]:
                return None  # An edit gets its own repair, with unambiguous coverage.
            feedback.setdefault(key, {
                **item, "reviewed_head": item.get("reviewed_head") or item.get("changes_requested_at") or order["head_oid"],
            })
            sources.add(key)
        for item in order["reviews"]:
            key = (item["source_type"], item["provider_id"])
            if key not in sources:
                return None  # A legacy excerpt without a proven version is not batchable.
            reviews.setdefault(key, item)
    return {
        **first["order"], "requested_changes": "\n\n".join(requests),
        "reviews": list(reviews.values()), "feedback": list(feedback.values()),
    }


def _review_batch_fits(order: dict[str, Any]) -> bool:
    return (len(order["reviews"]) <= MAX_REVIEW_TEXTS and len(order["feedback"]) <= MAX_REVIEW_FEEDBACK
            and len(order["requested_changes"]) <= MAX_REQUESTED_CHANGES)


def _batch_order(state: dict[str, Any], row: dict[str, Any]) -> dict[str, Any] | None:
    if not row["members"]:
        return row["order"]
    deliveries = state["deliveries"]
    combined = _combine_reviews([deliveries[delivery_id] for delivery_id in (row["owner_id"], *row["members"])])
    return combined if combined is not None and _review_batch_fits(combined) else None


def _fill_review_batch(
    state: dict[str, Any], row: dict[str, Any], now: int, *,
    receipt_proofs: dict[str, RepairReceiptProofs] | None = None,
) -> None:
    """Fill a queued order before a fresh build; overflow remains attached."""
    deliveries = state["deliveries"]
    first = deliveries[row["owner_id"]]
    if first.get("standalone") or _review_context(first) is None:
        return
    proofs_by_head = receipt_proofs or {}
    # A member selected at handoff can expire or acquire receipt proof while queued.
    for delivery_id in tuple(row["members"]):
        member = deliveries[delivery_id]
        if member["expires"] <= now:
            member["status"] = "expired"
            row["members"].remove(delivery_id)
        elif _review_already_repaired(
            state, member["key"], member["order"], proofs_by_head.get(member["order"]["head_oid"], frozenset()),
        ):
            member["status"] = "consumed"
            row["members"].remove(delivery_id)
    selected = [first, *(deliveries[delivery_id] for delivery_id in row["members"])]
    current = _batch_order(state, row)
    assert current is not None
    for delivery_id in tuple(row["attachments"]):
        delivery = deliveries[delivery_id]
        if delivery["expires"] <= now or delivery.get("standalone"):
            continue
        proofs = proofs_by_head.get(delivery["order"].get("head_oid"), frozenset())
        if _review_already_repaired(state, delivery["key"], delivery["order"], proofs):
            delivery["status"] = "consumed"
            row["attachments"].remove(delivery_id)
            continue
        if _review_already_repaired(state, delivery["key"], delivery["order"], proofs, included_order=current):
            continue  # It adds no evidence; wait for this candidate to actually publish.
        combined = _combine_reviews([*selected, delivery])
        if combined is None:
            continue
        if (_review_versions(combined["feedback"]) == _review_versions(current["feedback"])
                and _covered_review_versions(combined) == _covered_review_versions(current)):
            continue  # A repeat can settle from the publication; it adds no feedback.
        if not _review_batch_fits(combined):
            break
        selected.append(delivery)
        current = combined
        row["members"].append(delivery_id)
        row["attachments"].remove(delivery_id)
        delivery["status"] = "queued"


def _covered_review_versions(
    order: dict[str, Any], omitted_excerpts: Iterable[Iterable[str | int]] = (),
) -> set[tuple[str, int, str]]:
    if not _is_review_order(order):
        return set()  # Review coverage cannot settle a different kind of repair.
    omitted = {tuple(item) for item in omitted_excerpts}
    included = {
        (item["source_type"], item["provider_id"]) for item in order.get("reviews", ()) if item["excerpt"].strip()
    } - omitted
    # A legacy row with neither an excerpt nor an explicit empty body cannot prove coverage.
    return _review_versions(
        item for item in order.get("feedback", ())
        if item.get("has_text") is False or (item["source_type"], item["provider_id"]) in included
    )


def prove_repair_receipts(
    snapshot: dict[str, Any], repository: str, number: int, head: str,
    orders: Iterable[dict[str, Any]], *, is_ancestor: Callable[[str, str], bool | None],
) -> RepairReceiptProofs:
    """Check relevant receipts against an exact head, outside the ledger lock."""
    required_coverage = set()
    seen_only = set()
    for order in orders:
        covered = _covered_review_versions(order)
        if covered:
            required_coverage.update(covered)
            seen_only.update(_review_versions(order["feedback"]) - covered)
    if not required_coverage:
        return frozenset()

    key = _pr_key(repository, number)
    verdicts = {head: True}
    proven = set()
    for delivery_id, delivery in snapshot["deliveries"].items():
        if delivery["key"] != key or delivery["status"] != "consumed":
            continue
        receipt = delivery.get("repair_receipt", {})
        published = receipt.get("published_head")
        if published is None:
            continue  # A consumed duplicate does not carry its own receipt.
        past = delivery["order"]
        if (required_coverage.isdisjoint(_covered_review_versions(past, receipt["omitted_excerpts"]))
                and seen_only.isdisjoint(_review_versions(past.get("feedback", ())))):
            continue
        if published not in verdicts:
            verdicts[published] = is_ancestor(published, head) is True
        if verdicts[published]:
            proven.add((delivery_id, published))
    return frozenset(proven)


def _review_already_repaired(
    state: dict[str, Any], key: str, order: dict[str, Any], proven_receipts: RepairReceiptProofs,
    *, published_owner: dict[str, Any] | None = None, included_order: dict[str, Any] | None = None,
    exact_head: str | None = None,
) -> bool:
    required_coverage = _covered_review_versions(order)
    if not required_coverage:
        return False

    if exact_head is not None:
        # Admission can use a receipt committed since the history read if its
        # publication is the order's exact head. Other heads need their own proof.
        proven_receipts = proven_receipts.union(
            (delivery_id, published) for delivery_id, delivery in state["deliveries"].items()
            if delivery["key"] == key
            and (published := delivery.get("repair_receipt", {}).get("published_head")) == exact_head
        )
    seen, covered = _receipt_versions(state, key, proven_receipts)
    if published_owner is not None:
        past = _batch_order(state, published_owner)
        assert past is not None  # Already validated under the ledger lock.
        seen.update(_review_versions(past.get("feedback", ())))
        covered.update(_covered_review_versions(past, (published_owner["cas"] or {}).get("omitted_excerpts", ())))
    if included_order is not None:
        seen.update(_review_versions(included_order["feedback"]))
        covered.update(_covered_review_versions(included_order))

    # Even the versions without excerpts must have been seen. A later order
    # offering an excerpt needs actual coverage, not just a recorded version.
    return required_coverage <= covered and _review_versions(order["feedback"]) <= seen


def _receipt_versions(
    state: dict[str, Any], key: str, proven_receipts: RepairReceiptProofs,
) -> tuple[set[tuple[str, int, str]], set[tuple[str, int, str]]]:
    seen, covered = set(), set()
    for delivery_id, published in proven_receipts:
        delivery = state["deliveries"].get(delivery_id)
        if delivery is None or delivery["key"] != key or delivery["status"] != "consumed":
            continue
        receipt = delivery.get("repair_receipt", {})
        if receipt.get("published_head") == published:
            past = delivery["order"]
            seen.update(_review_versions(past.get("feedback", ())))
            covered.update(_covered_review_versions(past, receipt["omitted_excerpts"]))
    return seen, covered


def _consume_published_owner(state: dict[str, Any], row: dict[str, Any]) -> bool:
    # CI is parked on the exact commit from the confirmed publication record.
    published = (row["ci"] or {}).get("head")
    confirmed = isinstance(published, str) and _COMMIT_OID.fullmatch(published) is not None
    if row["members"] and not confirmed:
        # A best-effort description-only repair can settle without a commit
        # or review receipts when GitHub refused the edit or it was skipped.
        cas = row["cas"] or {}
        result = row["result"] or {}
        if (cas.get("kind") != "body" or cas.get("stage") != "acknowledged"
                or result.get("body_update") not in {"failed", "skipped"}):
            raise PRControlError("cannot finish a review batch without its published commit")
    for delivery_id in (row["owner_id"], *row["members"]):
        delivery = state["deliveries"][delivery_id]
        delivery["status"] = "consumed"
        if confirmed and _is_review_order(delivery["order"]):
            delivery["repair_receipt"] = {
                "published_head": published,
                "omitted_excerpts": (row["cas"] or {}).get("omitted_excerpts", ()),
            }
    return confirmed


def _attached_review_at_head(
    state: dict[str, Any], row: dict[str, Any], head: str, now: int, proven_receipts: RepairReceiptProofs,
) -> str | None:
    """Pick the oldest uncovered change request bound to the observed head."""
    for delivery_id in row["attachments"]:
        delivery = state["deliveries"][delivery_id]
        order = delivery["order"]
        if delivery["expires"] <= now or order.get("head_oid") != head or _review_context(delivery) is None:
            continue
        if (any(item.get("changes_requested_at") == head for item in order.get("feedback", ()))
                and not _review_already_repaired(state, delivery["key"], order, proven_receipts, published_owner=row)):
            return delivery_id
    return None


def _advance_owner(
    state: dict[str, Any], row: dict[str, Any], *, covered: tuple[str, ...], now: int,
    published: bool = False, preferred: str | None = None, proven_receipts: RepairReceiptProofs = frozenset(),
    receipt_head: str | None = None,
) -> None:
    published_head = (row["ci"] or {}).get("head") if published else None
    if published:
        proven_receipts = proven_receipts.union(
            (delivery_id, published_head) for delivery_id in (row["owner_id"], *row["members"])
            if state["deliveries"][delivery_id].get("repair_receipt", {}).get("published_head") == published_head
        )
    remaining = []
    for delivery_id in row["attachments"]:
        delivery = state["deliveries"][delivery_id]
        if delivery_id in covered:
            delivery["status"] = "consumed"
        elif delivery["expires"] <= now:
            delivery["status"] = "expired"
        elif delivery.get("mode") == "attach_only":
            delivery["status"] = "owner_finished"
        elif published and _review_already_repaired(
            state, delivery["key"], delivery["order"], proven_receipts, published_owner=row,
        ):
            delivery["status"] = "consumed"
        else:
            remaining.append(delivery_id)
    row.update(phase="terminal", slot=False, ready_sequence=None, attachments=[], members=[])
    if preferred is not None:
        remaining.remove(preferred)
        _queue_delivery(state, row, preferred, remaining)
    elif remaining:
        _queue_delivery(state, row, remaining[0], remaining[1:])
    if row["phase"] == "queued":
        # Keep the proofs tied to the head observed at settlement. Reprove
        # them before building.
        _fill_review_batch(state, row, now,
                           receipt_proofs={receipt_head or published_head: proven_receipts} if published else None)


def _queue_delivery(
    state: dict[str, Any], row: dict[str, Any], delivery_id: str, attachments: list[str],
) -> None:
    delivery = state["deliveries"][delivery_id]
    delivery["status"] = "queued"
    head_repo, head_ref = delivery["head_repo"], delivery["head_ref"]
    generation = (row["launch_generation"] if row.get("owner_id") == delivery_id
                  else delivery.get("last_launch_generation", 0))
    row.update(_record("pr", delivery_id, "queued", order=deepcopy(delivery["order"]),
                        attachments=attachments, ready_sequence=_next_sequence(state),
                        launch_generation=generation, head_repo=head_repo, head_ref=head_ref,
                        result=delivery.pop("commit_refusal", None)))


def admit_or_attach(
    home: Path, repository: str, number: int, *, head_repo: str, head_ref: str,
    delivery_id: str, order: dict[str, Any], expires: int,
    mode: str = "code_change", submission: str | None = None, stale: bool = False,
    attachment: dict[str, Any] | None = None, reason: str | None = None, allow_new_arm: bool = True,
    proven_receipts: RepairReceiptProofs = frozenset(),
) -> str:
    """Settle an authenticated decision atomically, without charging a slot."""
    key = _pr_key(repository, number)
    head_repo = _canonical_repo(head_repo)
    if (not head_ref.startswith("refs/heads/") or not delivery_id or not isinstance(order, dict)
            or mode not in {"code_change", "attach_only", "no_job"}
            or ((mode != "code_change" or stale) and (order or not submission))
            or (attachment is not None and (mode != "attach_only" or not isinstance(attachment, dict)))
            or (reason is not None and (mode != "no_job" or not isinstance(reason, str)))
            or not _positive(expires) or expires <= time.time()):
        raise ValueError("invalid PR delivery")
    with pr_ledger_transaction(home) as state:
        previous = state["deliveries"].get(delivery_id)
        if previous is not None:
            prior_attachment = previous.get("attachment")
            if (mode == "attach_only" and attachment is not None
                    and isinstance(prior_attachment, dict)
                    and "base_oid" in attachment and "base_oid" in prior_attachment):
                # The base is a settlement snapshot, not part of the feedback's identity.
                attachment = {**attachment, "base_oid": prior_attachment["base_oid"]}
            if (previous["key"], previous["head_repo"], previous["head_ref"],
                previous.get("mode", "code_change"), previous.get("submission"),
                prior_attachment, previous.get("reason")) != (
                key, head_repo, head_ref, mode, submission, attachment, reason,
            ) or (submission is None and previous["order"] != order):
                raise PRControlError("PR delivery identity changed")
            return previous["status"]
        row = state["prs"].get(key)
        if stale or mode == "no_job":
            status = "refused_stale" if stale else "no_job"
        elif mode == "code_change" and _review_already_repaired(
            state, key, order, proven_receipts, exact_head=order.get("head_oid"),
        ):
            status = "consumed"
        elif row is None or row["phase"] == "terminal":
            if _unbound_pr_defers_admission(
                home, repository, number, state, head_repo=head_repo, head_ref=head_ref, check_legacy=row is None,
            ):
                return "deferred"
            if mode == "attach_only":
                # Leave the candidate unsettled so triage can submit code_change.
                return "no_live_owner"
            if not allow_new_arm:
                return "pressure_check"
            row = state["prs"].setdefault(key, {})
            status = "queued"
        elif (row["head_repo"], row["head_ref"]) != (head_repo, head_ref):
            return "deferred"
        else:
            status = "attached"
        state["deliveries"][delivery_id] = {
            "key": key, "order": deepcopy(order), "status": status, "expires": expires,
            "head_repo": head_repo, "head_ref": head_ref,
        }
        if submission is not None:
            state["deliveries"][delivery_id].update(mode=mode, submission=submission)
        if attachment is not None:
            state["deliveries"][delivery_id]["attachment"] = deepcopy(attachment)
        if reason is not None:
            state["deliveries"][delivery_id]["reason"] = reason
        if status == "queued":
            _queue_delivery(state, row, delivery_id, [])
        elif status == "attached":
            row["attachments"].append(delivery_id)
        return status


def retire_pending_pr_delivery(
    files: ProtectedPRFiles, repository: str, number: int, *, delivery_id: str,
    head_repo: str, head_ref: str, expires: int, disposition: str,
) -> None:
    """Keep the dedup key for a controller-retired delivery without taking ownership."""
    if disposition not in {"refused_stale", "unsettled"}:
        raise ValueError("invalid pending PR disposition")
    key = _pr_key(repository, number)
    with locked_pr_ledger(files) as state:
        if delivery_id not in state["deliveries"]:
            state["deliveries"][delivery_id] = {
                "key": key, "head_repo": _canonical_repo(head_repo), "head_ref": head_ref,
                "status": disposition, "order": {}, "expires": expires,
                "mode": "no_job", "submission": delivery_id,
            }


def update_pr_owner(
    home: Path, repository: str, number: int, *, owner_id: str, generation: int,
    phase: str, covered: tuple[str, ...] = (), disposition: str = "consumed", charge: bool = False,
    yield_to_review_at: str | None = None, proven_receipts: RepairReceiptProofs = frozenset(),
    standalone_fallback: bool = False, expected_attachments: tuple[str, ...] | None = None,
    superseded_by: str | None = None,
    **updates: Any,
) -> bool:
    """Checkpoint one exact protected generation, park it, or settle and transfer.

    ``charge`` spends one unit of the retry budget: only for the repair's own
    failures, never for a provider outage or other system failure.
    Return true when a review takes over a parked publication instead of the
    requested transition. Inspect the current attachments under the same lock.
    A handover requires ``expected_attachments`` from before the receipt and
    branch reads. Reject a verdict that did not observe the current attachments.
    ``superseded_by`` is a proven trusted descendant of the parked publication.
    """
    # Any non-terminal owner may return to the shared FIFO (readmission after
    # missing proof, a recovered crash or red CI); the next arm bumps the
    # generation, so a stale process cannot keep acting on the old one.
    transitions = {
        "running": {"running", "publishing", "parked_ci", "queued", "terminal", BUILDER_CLEANUP_UNVERIFIED},
        BUILDER_CLEANUP_UNVERIFIED: {"queued", "terminal"},
        "publishing": {"publishing", "parked_ci", "queued", "terminal"},
        "parked_ci": {"parked_ci", "queued", "terminal"},
    }
    if (updates.keys() - {"cas", "result", "ci", "comment", "controller_identity"}
            or disposition not in {"consumed", "stale", "expired"}
            or (standalone_fallback and phase != "queued")
            or (superseded_by is not None and (
                yield_to_review_at is None or phase != "terminal" or disposition != "consumed" or charge
            ))):
        raise ValueError("invalid PR generation update")
    key = _pr_key(repository, number)
    freed = False
    with pr_ledger_transaction(home) as state:
        row = state["prs"].get(key)
        if (row is None or (row["owner_kind"], row["owner_id"], row["launch_generation"]) !=
                ("pr", owner_id, generation) or phase not in transitions.get(row["phase"], set())):
            raise PRControlError("PR generation is no longer owned")
        if expected_attachments is not None and tuple(row["attachments"]) != expected_attachments:
            raise PRAttachmentsChanged("PR attachments changed during observation")
        now = int(time.time())
        if yield_to_review_at is not None:
            if row["phase"] != "parked_ci" or row["ci"]["head"] != yield_to_review_at:
                raise PRControlError("review handoff must match the parked publication")
            if expected_attachments is None:
                raise PRControlError("review handoff requires an attachment snapshot")
            preferred = _attached_review_at_head(state, row, superseded_by or yield_to_review_at, now, proven_receipts)
            if preferred is not None:
                published = _consume_published_owner(state, row)
                _advance_owner(state, row, covered=(), now=now, published=published, preferred=preferred,
                               proven_receipts=proven_receipts, receipt_head=superseded_by)
                return True
        if superseded_by is not None:
            updates["ci"] = {**row["ci"], "outcome": "superseded"}
            updates["result"] = {**(row["result"] or {}), "superseded_by": superseded_by}
        if phase == "parked_ci" and not (updates.get("ci") or row["ci"]):
            raise PRControlError("cannot park without a protected CI checkpoint")
        if standalone_fallback and (not row["members"] or pr_send_pending(row)):
            raise PRControlError("cannot split a standalone repair or a batch with an unresolved send")
        freed = row["slot"] and phase in {"parked_ci", "terminal", BUILDER_CLEANUP_UNVERIFIED}
        row.update(updates, phase=phase, slot=phase in {"running", "publishing"})
        if charge:
            row["charged"] += 1
        if standalone_fallback:
            for delivery_id in (owner_id, *row["members"]):
                state["deliveries"][delivery_id]["standalone"] = True
            for delivery_id in row["members"]:
                state["deliveries"][delivery_id]["status"] = "attached"
                if "commit_file" in (updates.get("result") or {}):
                    # Each review's own repair starts with the reason, too.
                    state["deliveries"][delivery_id]["commit_refusal"] = deepcopy(updates["result"])
            _queue_delivery(state, row, owner_id, [*row["members"], *row["attachments"]])
            row["result"] = updates.get("result")
        elif phase == "queued":
            row["ready_sequence"] = _next_sequence(state)
        if phase == "terminal":
            published = False
            if disposition == "consumed":
                published = _consume_published_owner(state, row)
            else:
                for delivery_id in (owner_id, *row["members"]):
                    state["deliveries"][delivery_id]["status"] = disposition
            _advance_owner(state, row, covered=covered, now=now, published=published, proven_receipts=proven_receipts,
                           receipt_head=superseded_by)
        elif covered:
            for delivery_id in tuple(row["attachments"]):
                if delivery_id in covered:
                    state["deliveries"][delivery_id]["status"] = "consumed"
                    row["attachments"].remove(delivery_id)
    if freed:
        _notify_slot_released(home)
    return False


def _notify_slot_released(home: Path) -> None:
    from mimir.poller_triggers import notify_poller

    notify_poller(home, "worklink-ready-queue", reason="worklink_slot_released")


def pr_send_pending(row: dict[str, Any]) -> bool:
    """Keep the publication fence until recovery records a conclusive outcome."""
    cas = row["cas"] or {}
    stage = cas.get("stage", "sending")
    return bool(cas.get("expected") and (
        stage in {"sending", "superseded"}
        or (stage in {"withdrawn", "rejected", "not_landed"} and cas.get("priors"))
    ))


def review_inputs_mutable(row: dict[str, Any]) -> bool:
    """A fresh build may change membership only without a send or settlement to finish."""
    cas = row["cas"]
    result = row["result"] or {}
    return (not result.get("published") and "pending_refusal" not in result
            and (cas is None or (cas.get("stage") in {"rejected", "withdrawn", "not_landed"}
                                 and not cas.get("priors"))))


def review_can_recheck_bindings(row: dict[str, Any]) -> bool:
    cas = row["cas"] or {}
    result = row["result"] or {}
    return (review_inputs_mutable(row)
            or bool(result.get("published") and "pending_refusal" not in result and (
                cas.get("stage") == "acknowledged"
                or (cas.get("stage") in {"rejected", "withdrawn", "not_landed"} and not cas.get("priors"))
            )))


def isolate_review_inputs(
    home: Path, key: str, armed: dict[str, Any], outcomes: dict[str, str],
) -> dict[str, Any] | None:
    """Atomically remove stale, unproven, or already covered inputs before a fresh build."""
    with pr_ledger_transaction(home) as state:
        row = state["prs"][key]
        inputs = [row["owner_id"], *row["members"]]
        if ((row["owner_id"], row["launch_generation"], row["phase"]) !=
                (armed["owner_id"], armed["launch_generation"], "running")
                or not review_can_recheck_bindings(row) or not outcomes.keys() <= set(inputs)
                or not set(outcomes.values()) <= {"stale", "attached", "consumed"}):
            raise PRControlError("review bindings can no longer be isolated")
        remaining = []
        for delivery_id in inputs:
            verdict = outcomes.get(delivery_id)
            if verdict is None:
                remaining.append(delivery_id)
                continue
            state["deliveries"][delivery_id]["status"] = verdict
            if verdict == "attached":
                row["attachments"].append(delivery_id)
                if delivery_id == row["owner_id"]:
                    state["deliveries"][delivery_id]["last_launch_generation"] = row["launch_generation"]
        if not remaining:
            retained = {key: row[key] for key in ("charged", "result", "cas")}
            _advance_owner(state, row, covered=(), now=int(time.time()))
            notify = row["phase"] == "terminal" or any(verdict != "attached" for verdict in outcomes.values())
            if row["phase"] == "queued" and set(inputs) == {row["owner_id"], *row["members"]}:
                row.update(retained)  # The same inputs are waiting for proof, not starting a new repair.
        else:
            lead, *members = remaining
            source = state["deliveries"][lead]
            if lead != row["owner_id"]:
                # The new lead may already have owned a checkout before a deferral.
                row["launch_generation"] = max(row["launch_generation"], source.get("last_launch_generation", 0) + 1)
            row.update(owner_id=lead, members=members, order=deepcopy(source["order"]))
            if not members and len(inputs) > 1:
                row["charged"] = 0  # The remaining review now has its standalone budget.
            return _armed_pr(state, row)
    if notify:
        _notify_slot_released(home)
    return None


def charged_pr_slots(state: dict[str, Any]) -> int:
    return sum(row["slot"] for row in state["prs"].values())


def claim_lock_identity(claims: ChainlinkClaims, issue: int) -> dict | None:
    from .claims import worklink_lock_claimant

    locks = claims._reconciliation_locks()
    lock = locks.get(issue)
    if lock is not None and lock.get("agent_id") == worklink_lock_claimant(claims.home_path):
        stamp = lock.get("claimed_at")
        if isinstance(stamp, str) and stamp and lock.get("agent_id"):
            return {"agent_id": lock["agent_id"], "claimed_at": stamp}
    return None


def claim_identity(record: ClaimRecord) -> list:
    return [record.attempt, record.agent_id, record.claimed_at.isoformat()]


def local_issue_claim_ids(
    state: dict, claims: ChainlinkClaims, *, require_lock_table: bool = False,
) -> set[int]:
    from .ci_recovery import latest_ci_claim
    from .claims import WORKLINK_EPIC_LABEL, _LockTableUnavailable

    active = claims._active_worklink_lock_ids(require_identity=True) - set(claims._list_issue_ids(WORKLINK_EPIC_LABEL))
    for issue in tuple(active):
        remote = state["remote_claims"].get(str(issue))
        if remote is None:
            continue
        try:
            latest = latest_ci_claim(claims, issue)
            if (latest is not None and claim_identity(latest) == remote["claim"]
                    and claim_lock_identity(claims, issue) == remote["lock"]):
                active.remove(issue)
        except (OSError, ValueError, RuntimeError) as exc:
            if require_lock_table and isinstance(exc, _LockTableUnavailable):
                raise
            continue  # Unverifiable lock identity is charged.
    return active


def register_issue_waiter(home: Path, issue: int, *, ttl: int = 300, track_detach: bool = False) -> str | None:
    """Arm an ordinary leaf before detaching it; repeated arming preserves FIFO."""
    if not _positive(issue) or not _positive(ttl):
        raise ValueError("invalid issue waiter")
    with pr_ledger_transaction(home) as state:
        key = str(issue)
        previous = state["issues"].get(key)
        arm_issue(state, issue, expires=int(time.time()) + ttl)
        if not track_detach or state["issues"][key] is previous:
            return None
        token = secrets.token_hex(16)
        state["issues"][key]["detach_token"] = token
        return token


def retire_unspawned_issue_waiter(home: Path, issue: int, token: str) -> None:
    """Retire only the new waiter created by the failed detach."""
    with pr_ledger_transaction(home) as state:
        key = str(issue)
        if state["issues"].get(key, {}).get("detach_token") == token:
            del state["issues"][key]


def cancel_issue_waiter(home: Path, issue: int) -> None:
    with pr_ledger_transaction(home) as state:
        state["issues"].pop(str(issue), None)


def arm_issue(state: dict[str, Any], issue: int, *, expires: int) -> None:
    key = str(issue)
    if key not in state["issues"] or state["issues"][key]["expires"] <= time.time():
        state["issues"][key] = {"sequence": _next_sequence(state), "expires": expires}
    else:
        state["issues"][key]["expires"] = expires
        state["issues"][key].pop("detach_token", None)


def next_ready_owner(state: dict[str, Any], *, skip_prs: Iterable[str] = ()) -> tuple[str, str] | None:
    """Select the oldest eligible waiter in each class, alternating between classes."""
    from ..repository import legacy_pr_write_in_flight

    now = int(time.time())
    for key, waiter in tuple(state["issues"].items()):
        if waiter["expires"] <= now:
            del state["issues"][key]
    issue = min(state["issues"], default=None, key=lambda key: state["issues"][key]["sequence"])
    pr = None
    queued = sorted(((key, row) for key, row in state["prs"].items() if row["phase"] == "queued"),
                    key=lambda item: item[1]["ready_sequence"])
    for key, row in queued:
        if key in skip_prs:
            continue
        delivery = state["deliveries"][row["owner_id"]]
        if delivery["expires"] <= now and not pr_send_pending(row):
            delivery["status"] = "expired"
            for delivery_id in row["members"]:
                state["deliveries"][delivery_id]["status"] = "attached"
            row["attachments"] = [*row["members"], *row["attachments"]]
            row["members"] = []
            _advance_owner(state, row, covered=(), now=now)
            continue
        repo, number = key.split("#")
        if not legacy_pr_write_in_flight(repo, int(number), head_ref=row["head_ref"]):
            pr = key
            break
    if issue is not None and (pr is None or state["last_admitted_class"] == "pr"):
        return "issue", issue
    return ("pr", pr) if pr is not None else None


def try_arm_pr(
    home: Path, repository: str, number: int, *, claims: ChainlinkClaims, cap: int,
    controller_identity: dict[str, Any], skip_prs: Iterable[str] = (),
    receipt_proofs: dict[str, RepairReceiptProofs] | None = None,
) -> dict[str, Any] | None:
    """Reserve one PR slot and freeze the builder's view of its admitted deliveries."""
    if not _positive(cap) or not isinstance(controller_identity, dict) or not controller_identity:
        raise ValueError("PR arming requires a positive cap and controller identity")
    key = _pr_key(repository, number)
    with pr_ledger_transaction(home) as state:
        if (next_ready_owner(state, skip_prs=skip_prs) != ("pr", key)
                or len(local_issue_claim_ids(state, claims)) + charged_pr_slots(state) >= cap):
            return None
        row = state["prs"][key]
        # Once a send or its result is recorded, recovery can still finish it.
        # A new review must not inherit coverage from an earlier candidate.
        if review_inputs_mutable(row):
            _fill_review_batch(state, row, int(time.time()), receipt_proofs=receipt_proofs)
        row.update(phase="running", ready_sequence=None, slot=True,
                   controller_identity=deepcopy(controller_identity),
                   launch_generation=row["launch_generation"] + 1)
        state["last_admitted_class"] = "pr"
        return _armed_pr(state, row)


def _armed_pr(state: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    armed = deepcopy(row)
    if row["members"]:
        combined = _batch_order(state, row)
        assert combined is not None
        # Keep the typed lead order's per-delivery byte bound. The brief
        # has its own aggregate limit in characters.
        armed["combined_request"] = combined.pop("requested_changes")
        armed["order"].update(deepcopy(combined))
        armed["review_orders"] = {
            delivery_id: deepcopy(state["deliveries"][delivery_id]["order"])
            for delivery_id in (row["owner_id"], *row["members"])
        }
    return armed


def legacy_checkout_refusal(
    state: dict[str, Any], repository: str, number: int, *, head_repo: str, head_ref: str,
    continuing: bool = False,
) -> str | None:
    """A queued PR excludes new write attachments, not the exact draining writer."""
    row = state["prs"].get(_pr_key(repository, number))
    if ((row is not None and row["phase"] != "terminal"
         and (row["phase"] != "queued" or not continuing))
            or _pending_branch_owner(state, repository.lower(), head_repo.lower(), head_ref) is not None):
        return "Worklink owns this PR; a new legacy write checkout cannot be attached."
    return None


@contextmanager
def hold_legacy_pr_admission(
    home: Path, repository: str, number: int, *, head_repo: str, head_ref: str,
    continuing: bool = False,
) -> Iterator[bool]:
    with protected_pr_lock(home) as files:
        state = _read_ledger(files)
        refusal = legacy_checkout_refusal(
            state, repository, number, head_repo=head_repo, head_ref=head_ref, continuing=continuing,
        )
        if refusal is not None:
            raise PRControlError(refusal)
        yield legacy_checkout_refusal(
            state, repository, number, head_repo=head_repo, head_ref=head_ref,
        ) is None


def _review_handoff_path(home: Path, repository: str, pull_request: int) -> Path:
    return home / "state/worklink/review-handoffs" / f"{repository.lower().replace('/', '@')}@{pull_request}.json"


def record_review_handoff(home: Path, pr_url: str, head: str, finished_at: str) -> None:
    from mimir._atomic import atomic_write_json
    from .ci_gate import _PR

    match = _PR.fullmatch(pr_url)
    if match is None:
        raise ValueError("invalid CI review handoff PR")
    path = _review_handoff_path(home, match[1], int(match[2]))
    atomic_write_json(path, {"head": head, "finished_at": finished_at})


def review_handoff_at(repository: str, pull_request: int, head: str) -> datetime | None:
    """Rearm a reminder series when Worklink yields this exact PR head."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        return None
    from .ci_gate import _PR

    if not _PR.fullmatch(f"https://github.com/{repository}/pull/{pull_request}"):
        return None
    try:
        payload = json.loads(_review_handoff_path(Path(home), repository, pull_request).read_text(encoding="utf-8"))
        if payload["head"] == head:
            finished_at = datetime.fromisoformat(payload["finished_at"])
            if finished_at.tzinfo is not None:
                return finished_at
    except (OSError, KeyError, TypeError, ValueError):
        pass
    return None


def remediation_ownership_refusal(repository: str, pull_request: int) -> str | None:
    """Compatibility check for the pre-dispatch poller and legacy preflight."""
    home_value = os.environ.get("MIMIR_HOME", "").strip()
    if not home_value:
        return None
    home = Path(home_value)
    try:
        state = read_pr_ledger(home)
        owner = state["prs"].get(_pr_key(repository, pull_request))
        if owner is not None:
            if owner["phase"] in {"terminal", "queued"}:
                return None  # Queued PRs must allow the exact legacy writer to drain.
            return f"Worklink owns this PR ({owner['owner_kind']}, {owner['phase']})."
        return _legacy_ownership_refusal(home, repository, pull_request, state)
    except (OSError, ValueError, RuntimeError):
        return "Worklink PR ownership could not be verified; remediation is withheld."


def _legacy_ownership_refusal(home: Path, repository: str, pull_request: int, state: dict) -> str | None:
    """Defer for a pre-upgrade run, without importing an authoritative owner.

    Evidence alone is historical, and ``status=completed`` is written *before*
    the CI gate. Neither that status, PID liveness, nor the PR author releases
    ownership. The controller clears its run pointer and any CI checkpoint when
    it finishes; an explicit operator publication release also permits remediation.

    Do not compare the event's head to the evidence head: repair can advance it,
    and a foreign push must not cause remediation to mask the gate's detection.
    """
    target = f"https://github.com/{repository}/pull/{pull_request}"
    try:
        from .ci_recovery import load_checkpoint
        for path in (home / "state" / "worklink" / "ci-starved").glob("*.json"):
            try:
                _, claim, evidence = load_checkpoint(path)
            except FileNotFoundError:
                continue  # Terminal routing retired the checkpoint during this read.
            if same_github_pr_url(evidence.pr_url, target) and not publication_is_verified_released(
                state, claim.issue_id, claim.attempt, evidence.pr_url,
            ):
                return "Worklink owns this PR's parked CI continuation; next reaper tick rechecks live CI."
        try:
            paths = sorted(path for path in runs_dir(home).iterdir() if path.suffix == ".json")
        except FileNotFoundError:
            return None
        for path in paths:
            try:
                run = WorklinkRunState.from_json(json.loads(path.read_text(encoding="utf-8")))
            except FileNotFoundError:
                continue  # The controller released this run during the read.
            evidence_path = home / "state" / "worklink" / "evidence" / f"{run.issue_id}-{run.attempt}.json"
            try:
                evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                continue  # This attempt has not published yet.
            if not isinstance(evidence, dict):
                raise ValueError("invalid publication evidence")
            if evidence.get("pr_url") is None:
                continue
            if (evidence.get("issue") != run.issue_id or evidence.get("attempt") != run.attempt
                    or evidence.get("branch") != run.branch):
                raise ValueError("publication evidence does not match run")
            if not same_github_pr_url(evidence["pr_url"], target):
                continue
            head = evidence.get("head_sha")
            if not isinstance(head, str) or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head) is None:
                raise ValueError("publication head is unavailable")
            if publication_is_verified_released(state, run.issue_id, run.attempt, evidence["pr_url"]):
                continue
            return (
                f"Worklink owns this PR (issue {run.issue_id}, attempt {run.attempt}, "
                f"published head {head[:12]}). Remediation is dropped while the run "
                "is active, including CI and repair rounds. Base drift belongs to "
                "Worklink or CI/the merge queue; do not rebase, merge, commit or push."
            )
    except (OSError, KeyError, TypeError, ValueError):
        # Corrupt/unreadable state is not evidence that the PR has been released.
        return "Worklink PR ownership could not be verified; remediation is withheld."
    return None
