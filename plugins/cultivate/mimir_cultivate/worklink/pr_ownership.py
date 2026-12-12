"""Controller-owned PR authority and shared local-build admission."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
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
from .publication_release import publication_is_released
from .run_state import WorklinkRunState, runs_dir

if TYPE_CHECKING:
    from .claims import ChainlinkClaims

LEDGER = "pr-remediation-v1.json"
_LOCK = "pr-control.lock"
_REPO = re.compile(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+")
_PHASES = {"queued", "running", "publishing", "parked_ci", "terminal"}
_CLASSES = {"issue", "pr"}
_MAX_STATE_BYTES = 32 * 1024 * 1024


class PRControlError(RuntimeError):
    """Authority cannot be established from controller state."""


def pr_control_directory(home: Path) -> Path:
    return home.absolute() / ".mimir/cultivate/pr-control"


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
        from .daemon_service import directory_fd

        with directory_fd(self.directory) as current:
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


def _invalid_constant(_value: str) -> None:
    raise PRControlError("invalid number in PR control state")


@contextmanager
def protected_pr_lock(home: Path, *, create: bool = True) -> Iterator[ProtectedPRFiles | None]:
    """Common authority lock; always acquire it before *waiting* on another lock.

    A read-only caller may pass create=False. An absent directory is empty;
    an initialized directory with a missing lock and existing state is not.
    """
    from .daemon_service import directory_fd

    directory = pr_control_directory(home)
    if create:
        for path in (directory.parent.parent, directory.parent, directory):
            with directory_fd(path.parent) as parent:
                try:
                    os.mkdir(path.name, 0o700, dir_fd=parent)
                except FileExistsError:
                    pass
                else:
                    os.fsync(parent)
    with directory_fd(directory.parent.parent.parent) as home_fd:
        if os.fstat(home_fd).st_uid != os.geteuid():
            raise PRControlError("invalid PR control home owner")
    for ancestor in (directory.parent.parent, directory.parent):
        try:
            with directory_fd(ancestor) as fd:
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
            fd = stack.enter_context(directory_fd(directory))
        except FileNotFoundError:
            if create or os.path.lexists(directory):
                raise
            yield None
            return
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise PRControlError("invalid PR control directory")
        try:
            lock = os.open(_LOCK, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        except FileNotFoundError:
            if any(name != _LOCK for name in os.listdir(fd)):
                raise PRControlError("PR control state has no lock")
            if not create:
                yield None
                return
            lock = os.open(_LOCK, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                           0o600, dir_fd=fd)
        stack.callback(os.close, lock)
        _checked_file(lock)
        fcntl.flock(lock, fcntl.LOCK_EX)
        files = ProtectedPRFiles(directory, fd, lock)
        files._verify()
        yield files


def _new_ledger() -> dict[str, Any]:
    return {
        "version": 1, "next_ready_sequence": 1, "last_admitted_class": None,
        "pending_leaves": {}, "leaf_bindings": {}, "prs": {}, "deliveries": {}, "issues": {},
    }


def _record(kind: str, owner_id: str, phase: str, **values: Any) -> dict[str, Any]:
    return {
        "owner_kind": kind, "owner_id": owner_id, "phase": phase,
        "order": None, "attachments": [], "ready_sequence": None, "slot": False,
        "controller_identity": None, "launch_generation": 0, "cas": None,
        "result": None, "ci": None, "comment": None, "head_repo": None, "head_ref": None,
        **values,
    }


def _positive(value: Any) -> bool:
    return type(value) is int and value > 0


def _validate_ledger(state: Any) -> None:
    if (not isinstance(state, dict) or state.keys() != _new_ledger().keys()
            or type(state["version"]) is not int or state["version"] != 1
            or not _positive(state["next_ready_sequence"])
            or state["last_admitted_class"] not in (*_CLASSES, None)
            or any(not isinstance(state[k], dict) for k in
                   ("pending_leaves", "leaf_bindings", "prs", "deliveries", "issues"))):
        raise PRControlError("invalid PR control ledger")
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
                or type(row["launch_generation"]) is not int or row["launch_generation"] < 0
                or row["slot"] != (row["owner_kind"] == "pr" and row["phase"] in {"running", "publishing"})
                or (row["owner_kind"] == "pr") != isinstance(row["order"], dict)
                or (row["phase"] == "queued") != (row["ready_sequence"] is not None)):
            raise PRControlError("invalid protected PR record")
        if row["phase"] == "queued":
            if row["owner_kind"] != "pr":
                raise PRControlError("invalid queued PR owner")
            sequence(row["ready_sequence"])
        if (_canonical_repo(row["head_repo"]) != row["head_repo"]
                or not row["head_ref"].startswith("refs/heads/")):
            raise PRControlError("invalid protected PR head")
        if row["owner_kind"] == "pr":
            source = state["deliveries"].get(row["owner_id"])
            if (not isinstance(source, dict)
                    or (source.get("key"), source.get("order"), source.get("head_repo"), source.get("head_ref"))
                    != (key, row["order"], row["head_repo"], row["head_ref"])
                    or (row["phase"] == "terminal") != (source.get("status") in {"consumed", "stale", "expired"})):
                raise PRControlError("protected PR order differs from its source")
        elif state["leaf_bindings"].get(row["owner_id"], {}).get("key") != key:
            raise PRControlError("protected leaf has no exact binding")
        for delivery in row["attachments"]:
            proof = state["deliveries"].get(delivery)
            if not isinstance(proof, dict) or proof.get("key") != key or proof.get("status") != "attached":
                raise PRControlError("invalid attached PR delivery")
    for row in state["deliveries"].values():
        if (not isinstance(row, dict) or row.get("key") not in state["prs"]
                or row.get("status") not in {"queued", "attached", "consumed", "stale", "expired"}
                or not isinstance(row.get("order"), dict) or not _positive(row.get("expires"))):
            raise PRControlError("invalid PR delivery")
    for owner, binding in state["leaf_bindings"].items():
        if (not re.fullmatch(r"[1-9]\d*/[1-9]\d*", owner) or not isinstance(binding, dict)
                or binding.get("key") not in state["prs"] or owner in state["pending_leaves"]
                or (binding.get("checkpoint") is not None
                    and not re.fullmatch(r"[0-9a-f]{64}", binding["checkpoint"]))):
            raise PRControlError("invalid protected leaf binding")


def _read_ledger(files: ProtectedPRFiles | None) -> dict[str, Any]:
    if files is None:
        return _new_ledger()
    try:
        state = files.read_json(LEDGER)
    except FileNotFoundError:
        return _new_ledger()
    try:
        _validate_ledger(state)
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise PRControlError("invalid PR control ledger") from exc
    return state


def read_pr_ledger(home: Path) -> dict[str, Any]:
    """Internal controller snapshot; never return this through a poller/tool."""
    with protected_pr_lock(home, create=False) as files:
        return _read_ledger(files)


@contextmanager
def pr_ledger_transaction(home: Path) -> Iterator[dict[str, Any]]:
    """Commit a controller-only ledger update once, or leave the old state intact."""
    with protected_pr_lock(home) as files:
        assert files is not None
        state = _read_ledger(files)
        before = deepcopy(state)
        yield state
        if state != before:
            _validate_ledger(state)
            files.replace_json(LEDGER, state)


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


def _next_sequence(state: dict[str, Any]) -> int:
    sequence = state["next_ready_sequence"]
    state["next_ready_sequence"] += 1
    return sequence


def _pending_branch_owner(state: dict[str, Any], repo: str, head_repo: str, head_ref: str) -> str | None:
    return next((owner for owner, row in state["pending_leaves"].items()
                 if (row["repository"], row["head_repo"], row["head_ref"]) == (repo, head_repo, head_ref)), None)


def begin_leaf_publication(
    home: Path, repository: str, branch: str, issue: int, attempt: int, *, head_repo: str,
) -> None:
    repo = _canonical_repo(repository)
    head_repo = _canonical_repo(head_repo)
    owner = f"{issue}/{attempt}"
    with pr_ledger_transaction(home) as state:
        if (owner in state["pending_leaves"]
                or _pending_branch_owner(state, repo, head_repo, f"refs/heads/{branch}") is not None):
            raise PRControlError("leaf PR open requires reconciliation of a pending provider effect")
        state["pending_leaves"][owner] = {
            "repository": repo, "head_repo": head_repo, "head_ref": f"refs/heads/{branch}",
            "issue": issue, "attempt": attempt,
        }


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
        state["leaf_bindings"][owner] = {"key": key, "checkpoint": None}
        del state["pending_leaves"][owner]


def mark_leaf_ci(
    home: Path, issue: int, attempt: int, pr_url: str, *,
    head: str, deadline: str | None, checkpoint: str,
) -> None:
    """An ordinary producer can park only its own previously bound PR."""
    with pr_ledger_transaction(home) as state:
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] != "terminal":
            row.update(phase="parked_ci", ci={"head": head, "deadline": deadline})
            state["leaf_bindings"][f"{issue}/{attempt}"]["checkpoint"] = checkpoint


def is_protected_leaf(home: Path, issue: int, attempt: int) -> bool:
    return f"{issue}/{attempt}" in read_pr_ledger(home)["leaf_bindings"]


def verify_leaf_ci(home: Path, issue: int, attempt: int, pr_url: str, checkpoint: str) -> bool:
    """Corroborate a checkpoint without importing pre-upgrade leaf authority."""
    return _verified_leaf_binding(read_pr_ledger(home), issue, attempt, pr_url, checkpoint) is not None


def update_leaf_ci_checkpoint(
    home: Path, issue: int, attempt: int, pr_url: str, *, previous: str, checkpoint: str,
) -> None:
    with pr_ledger_transaction(home) as state:
        binding = _verified_leaf_binding(state, issue, attempt, pr_url, previous)
        if binding is not None:
            binding["checkpoint"] = checkpoint


def _verified_leaf_binding(
    state: dict[str, Any], issue: int, attempt: int, pr_url: str, checkpoint: str,
) -> dict[str, Any] | None:
    owner = f"{issue}/{attempt}"
    if owner not in state["leaf_bindings"]:
        from .ci_gate import _PR

        match = _PR.fullmatch(pr_url)
        if (owner in state["pending_leaves"] or match is None
                or _pr_key(match[1], int(match[2])) in state["prs"]):
            raise PRControlError("CI checkpoint has no matching protected leaf publication")
        return None
    row = _bound_leaf(state, issue, attempt, pr_url)
    if (row is None or row["phase"] != "parked_ci"
            or state["leaf_bindings"][owner]["checkpoint"] != checkpoint):
        raise PRControlError("CI checkpoint differs from the protected leaf publication")
    return state["leaf_bindings"][owner]


def _bound_leaf(state: dict[str, Any], issue: int, attempt: int, pr_url: str) -> dict[str, Any] | None:
    from .ci_gate import _PR

    match = _PR.fullmatch(pr_url)
    if match is None:
        raise PRControlError("invalid leaf publication PR")
    row = state["prs"].get(_pr_key(match[1], int(match[2])))
    if row is not None and (row["owner_kind"], row["owner_id"]) == ("leaf", f"{issue}/{attempt}"):
        return row
    return None


def record_leaf_ci_terminal(
    home: Path, issue: int, attempt: int, pr_url: str, *, outcome: str, reason: str,
    checks: tuple[tuple[str, str], ...],
) -> None:
    with pr_ledger_transaction(home) as state:
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] == "parked_ci":
            row["result"] = {"outcome": outcome, "reason": reason, "checks": checks}


def read_leaf_ci_terminal(home: Path, issue: int, attempt: int, pr_url: str) -> dict[str, Any] | None:
    row = _bound_leaf(read_pr_ledger(home), issue, attempt, pr_url)
    return row["result"] if row is not None else None


def finish_leaf_publication(home: Path, issue: int, attempt: int, pr_url: str) -> None:
    with pr_ledger_transaction(home) as state:
        row = _bound_leaf(state, issue, attempt, pr_url)
        if row is not None and row["phase"] != "terminal":
            _advance_owner(state, row, covered=(), now=int(time.time()))


def _advance_owner(
    state: dict[str, Any], row: dict[str, Any], *, covered: tuple[str, ...], now: int,
) -> None:
    remaining = []
    for delivery_id in row["attachments"]:
        delivery = state["deliveries"][delivery_id]
        if delivery_id in covered:
            delivery["status"] = "consumed"
        elif delivery["expires"] <= now:
            delivery["status"] = "expired"
        else:
            remaining.append(delivery_id)
    row.update(phase="terminal", slot=False, ready_sequence=None, attachments=[])
    if remaining:
        _queue_delivery(state, row, remaining[0], remaining[1:])


def _queue_delivery(
    state: dict[str, Any], row: dict[str, Any], delivery_id: str, attachments: list[str],
) -> None:
    delivery = state["deliveries"][delivery_id]
    delivery["status"] = "queued"
    head_repo, head_ref = delivery["head_repo"], delivery["head_ref"]
    row.update(_record("pr", delivery_id, "queued", order=deepcopy(delivery["order"]),
                       attachments=attachments, ready_sequence=_next_sequence(state),
                       head_repo=head_repo, head_ref=head_ref))


def admit_or_attach(
    home: Path, repository: str, number: int, *, head_repo: str, head_ref: str,
    delivery_id: str, order: dict[str, Any], expires: int,
) -> str:
    """Persist one already-authenticated delivery, without charging a build slot."""
    key = _pr_key(repository, number)
    head_repo = _canonical_repo(head_repo)
    if (not head_ref.startswith("refs/heads/") or not delivery_id or not isinstance(order, dict)
            or not _positive(expires) or expires <= time.time()):
        raise ValueError("invalid PR delivery")
    with pr_ledger_transaction(home) as state:
        previous = state["deliveries"].get(delivery_id)
        if previous is not None:
            if (previous["key"], previous["head_repo"], previous["head_ref"], previous["order"]) != (
                key, head_repo, head_ref, order,
            ):
                raise PRControlError("PR delivery identity changed")
            return previous["status"]
        row = state["prs"].get(key)
        if row is None or row["phase"] == "terminal":
            if _pending_branch_owner(state, repository.lower(), head_repo, head_ref) is not None:
                return "deferred"
            if row is None and _legacy_ownership_refusal(home, repository, number) is not None:
                return "deferred"
            row = state["prs"].setdefault(key, {})
            status = "queued"
        else:
            status = "attached"
        state["deliveries"][delivery_id] = {
            "key": key, "order": deepcopy(order), "status": status, "expires": expires,
            "head_repo": head_repo, "head_ref": head_ref,
        }
        if status == "queued":
            _queue_delivery(state, row, delivery_id, [])
        else:
            row["attachments"].append(delivery_id)
        return status


def update_pr_owner(
    home: Path, repository: str, number: int, *, owner_id: str, generation: int,
    phase: str, covered: tuple[str, ...] = (), disposition: str = "consumed", **updates: Any,
) -> None:
    """Checkpoint one exact protected generation, park it, or settle and transfer."""
    transitions = {
        "running": {"running", "publishing", "parked_ci", "terminal"},
        "publishing": {"publishing", "parked_ci", "terminal"},
        "parked_ci": {"parked_ci", "queued", "terminal"},
    }
    if (updates.keys() - {"cas", "result", "ci", "comment", "controller_identity"}
            or disposition not in {"consumed", "stale", "expired"}):
        raise ValueError("invalid PR generation update")
    key = _pr_key(repository, number)
    freed = False
    with pr_ledger_transaction(home) as state:
        row = state["prs"].get(key)
        if (row is None or (row["owner_kind"], row["owner_id"], row["launch_generation"]) !=
                ("pr", owner_id, generation) or phase not in transitions.get(row["phase"], set())):
            raise PRControlError("PR generation is no longer owned")
        if phase == "parked_ci" and not (updates.get("ci") or row["ci"]):
            raise PRControlError("cannot park without a protected CI checkpoint")
        freed = row["slot"] and phase in {"parked_ci", "terminal"}
        row.update(updates, phase=phase, slot=phase in {"running", "publishing"})
        if phase == "queued":
            row["ready_sequence"] = _next_sequence(state)
        if phase == "terminal":
            state["deliveries"][owner_id]["status"] = disposition
            _advance_owner(state, row, covered=covered, now=int(time.time()))
        elif covered:
            for delivery_id in tuple(row["attachments"]):
                if delivery_id in covered:
                    state["deliveries"][delivery_id]["status"] = "consumed"
                    row["attachments"].remove(delivery_id)
    if freed:
        from mimir.poller_triggers import notify_poller

        notify_poller(home, "worklink-ready-queue", reason="worklink_slot_released")


def charged_pr_slots(state: dict[str, Any]) -> int:
    return sum(row["slot"] for row in state["prs"].values())


def register_issue_waiter(home: Path, issue: int, *, ttl: int = 300) -> None:
    """Arm an ordinary leaf before detaching it; repeated arming preserves FIFO."""
    if not _positive(issue) or not _positive(ttl):
        raise ValueError("invalid issue waiter")
    with pr_ledger_transaction(home) as state:
        arm_issue(state, issue, expires=int(time.time()) + ttl)


def cancel_issue_waiter(home: Path, issue: int) -> None:
    with pr_ledger_transaction(home) as state:
        state["issues"].pop(str(issue), None)


def arm_issue(state: dict[str, Any], issue: int, *, expires: int) -> None:
    key = str(issue)
    if key not in state["issues"] or state["issues"][key]["expires"] <= time.time():
        state["issues"][key] = {"sequence": _next_sequence(state), "expires": expires}
    else:
        state["issues"][key]["expires"] = expires


def next_ready_owner(state: dict[str, Any]) -> tuple[str, str] | None:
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
        delivery = state["deliveries"][row["owner_id"]]
        if delivery["expires"] <= now:
            delivery["status"] = "expired"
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
    controller_identity: dict[str, Any],
) -> dict[str, Any] | None:
    """Reserve one PR slot using the same lock and count as ordinary issue claims."""
    from .claims import WORKLINK_EPIC_LABEL

    if not _positive(cap) or not isinstance(controller_identity, dict) or not controller_identity:
        raise ValueError("PR arming requires a positive cap and controller identity")
    key = _pr_key(repository, number)
    with pr_ledger_transaction(home) as state:
        if (next_ready_owner(state) != ("pr", key)
                or claims.active_worklink_lock_count(exclude_label=WORKLINK_EPIC_LABEL)
                + charged_pr_slots(state) >= cap):
            return None
        row = state["prs"][key]
        row.update(phase="running", ready_sequence=None, slot=True,
                   controller_identity=deepcopy(controller_identity),
                   launch_generation=row["launch_generation"] + 1)
        state["last_admitted_class"] = "pr"
        return deepcopy(row)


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
) -> Iterator[None]:
    with protected_pr_lock(home) as files:
        state = _read_ledger(files)
        refusal = legacy_checkout_refusal(
            state, repository, number, head_repo=head_repo, head_ref=head_ref, continuing=continuing,
        )
        if refusal is not None:
            raise PRControlError(refusal)
        yield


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
        owner = resolve_pr_owner(home, repository, pull_request)
        if owner is not None:
            if owner.phase in {"terminal", "queued"}:
                return None  # Queued PRs must allow the exact legacy writer to drain.
            return f"Worklink owns this PR ({owner.owner_kind}, {owner.phase})."
    except (OSError, ValueError, RuntimeError):
        return "Worklink PR ownership could not be verified; remediation is withheld."
    return _legacy_ownership_refusal(home, repository, pull_request)


def _legacy_ownership_refusal(home: Path, repository: str, pull_request: int) -> str | None:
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
            if same_github_pr_url(evidence.pr_url, target) and not publication_is_released(
                home, home / "state" / "worklink" / "evidence" / f"{claim.issue_id}-{claim.attempt}.json",
                evidence.pr_url,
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
            if publication_is_released(home, evidence_path, evidence["pr_url"]):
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
