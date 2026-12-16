"""Retire the legacy PR write path behind an operator flag, with a rollback path.

* ``MIMIR_PR_WRITE_RETIREMENT`` is read from the controller process
  environment only: unset or ``0`` is the soak (legacy writes unchanged),
  ``1`` is retired, anything else fails closed.
* A protected marker in pr-control storage records the state, the epoch and
  both inventory roots. Each root is recorded by its path and a private
  identity token kept in the root itself (``ROOT_TOKEN``: 32 random bytes as
  hex, created with ``O_EXCL``, no-follow and mode 0600, and never replaced).
  Startup refuses before any producer when the flag and marker disagree or a
  root is unset, missing or different, when its token is missing or changed
  (``root_recreated``), or when the token file is not a controller-private
  regular file (``root_untrusted``). Tokens, not inodes, identify a root, so
  host-mount inode renumbering does not refuse startup. Startup never mutates
  the inventory and never mints a token.
* Migration rule for a marker written before identity tokens, whose roots are
  recorded by path, device and inode only:
  - startup and ``rollback`` accept such a root only while its path, device
    and inode still match exactly, and never mint its token;
  - otherwise they refuse with ``root_unproven``, and the operator remedy is
    ``mimir cultivate pr-retirement migrate``;
  - ``migrate`` is the only operation that mints a token. Where the recorded
    identity still matches exactly, it records the root by token in place and
    otherwise proceeds as usual (a retired marker keeps its state and epoch).
    Where it does not, the root cannot be proven to be the recorded one and
    is never adopted in place: ``migrate`` treats the marker as rolled back,
    preserving the whole current inventory in a fresh epoch bound by token,
    with the old epoch added to ``previous_epochs``.
  A root already recorded by token keeps its record. When ``migrate`` binds a
  root, it reuses a controller-private token already there, such as one left
  by an interrupted run, and mints one only where none exists.
* ``migrate`` (resumable) preserves every legacy write artifact as a verified
  bundle plus archive under ``<lease root>/.retired/<epoch>``; ``rollback``
  restores legacy writes in a fresh epoch. Each migration mints a new epoch,
  and artifacts from any earlier epoch are never revived.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import subprocess
import tarfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterator

FLAG = "MIMIR_PR_WRITE_RETIREMENT"
MARKER = "pr-write-retirement-v1.json"
_LEASE_ROOT_ENV = "MIMIR_PR_CHECKOUT_LEASE_ROOT"
_LEASE_METADATA = ".git/mimir-pr-checkout-lease.json"
_RETIRED = ".retired"
_STATES = {"migrating", "retired", "rolled_back"}
# Kept in each inventory root; the dot keeps it out of the lease inventory.
ROOT_TOKEN = ".pr-write-retirement-identity-token"
_TOKEN = re.compile(r"[0-9a-f]{64}")


class PRWriteRetirementError(RuntimeError):
    """A typed refusal; ``code`` names the operator-visible reason."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def flag_enabled() -> bool:
    value = os.environ.get(FLAG, "").strip()
    if value in {"", "0"}:
        return False
    if value == "1":
        return True
    raise PRWriteRetirementError("invalid_flag", f"{FLAG} must be unset, 0 or 1")


def _home(home: Path | None = None) -> Path | None:
    if home is not None:
        return home
    value = os.environ.get("MIMIR_HOME", "").strip()
    return Path(value) if value else None


def lease_root() -> Path | None:
    value = os.environ.get(_LEASE_ROOT_ENV, "").strip()
    return Path(value) if value else None


def draft_root(home: Path) -> Path:
    return home / "state" / "pr-lease-drafts"


def _open_root(path: Path) -> int:
    try:
        return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError as exc:
        raise PRWriteRetirementError("root_missing", f"inventory root {path} is missing") from exc


def _read_root_token(root_fd: int, root: Path) -> bytes | None:
    """The root's identity token, or None when it has none; never follows a link."""
    try:
        fd = os.open(ROOT_TOKEN, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise PRWriteRetirementError(
            "root_untrusted", f"the identity token in inventory root {root} is not a controller-private file",
        ) from exc
    try:
        value = os.fstat(fd)
        if (
            not stat.S_ISREG(value.st_mode)
            or value.st_uid != os.geteuid()
            or stat.S_IMODE(value.st_mode) != 0o600
        ):
            raise PRWriteRetirementError(
                "root_untrusted", f"the identity token in inventory root {root} is not a controller-private file",
            )
        return os.read(fd, 65)
    finally:
        os.close(fd)


def _bind_root(root: Path) -> dict[str, str]:
    """Migrate only: record the root by its token, minting one if it has none."""
    fd = _open_root(root)
    try:
        token = _read_root_token(fd, root)
        if token is None:
            token = secrets.token_hex(32).encode("ascii")
            token_fd = os.open(
                ROOT_TOKEN, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                0o600, dir_fd=fd,
            )
            try:
                os.fchmod(token_fd, 0o600)
                with os.fdopen(os.dup(token_fd), "wb") as token_file:
                    token_file.write(token)
                    token_file.flush()
                    os.fsync(token_file.fileno())
            finally:
                os.close(token_fd)
            os.fsync(fd)
        elif _TOKEN.fullmatch(token.decode("ascii", "replace")) is None:
            raise PRWriteRetirementError("root_untrusted", f"the identity token in inventory root {root} is malformed")
        return {"path": str(root), "token": token.decode("ascii")}
    finally:
        os.close(fd)


def read_marker(home: Path) -> dict[str, Any] | None:
    """Read without the protected lock: fences run inside lock holders.

    Writers replace the marker atomically under the protected lock, so a
    no-follow read of the controller-owned regular file is consistent.
    """
    from .worklink.pr_ownership import pr_control_directory

    directory = pr_control_directory(home)
    try:
        dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    try:
        try:
            fd = os.open(MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as handle:
            value = os.fstat(handle.fileno())
            if not stat.S_ISREG(value.st_mode) or value.st_uid != os.geteuid() or value.st_mode & 0o022:
                raise PRWriteRetirementError("marker_invalid", "the PR write retirement marker is not protected")
            marker = json.loads(handle.read(1 << 20).decode("utf-8"))
    except (OSError, ValueError, UnicodeError) as exc:
        if isinstance(exc, PRWriteRetirementError):
            raise
        raise PRWriteRetirementError("marker_invalid", "the PR write retirement marker is unreadable") from exc
    finally:
        os.close(dir_fd)
    if (not isinstance(marker, dict) or marker.get("version") != 1 or marker.get("state") not in _STATES
            or not isinstance(marker.get("epoch"), str) or not isinstance(marker.get("previous_epochs"), list)):
        raise PRWriteRetirementError("marker_invalid", "the PR write retirement marker is invalid")
    return marker


def _write_marker(home: Path, marker: dict[str, Any]) -> None:
    from .worklink.pr_ownership import protected_pr_lock

    with protected_pr_lock(home) as files:
        assert files is not None
        files.replace_json(MARKER, marker)


def write_retirement_active(home: Path | None = None) -> bool:
    """The predicate every legacy write fence uses; it fails closed."""
    try:
        if flag_enabled():
            return True
        home = _home(home)
        marker = read_marker(home) if home is not None else None
    except (PRWriteRetirementError, OSError, ValueError):
        return True
    return marker is not None and marker["state"] in {"migrating", "retired"}


def legacy_epoch_started(home: Path | None = None) -> float | None:
    """After a rollback, legacy artifacts older than the fresh epoch stay refused."""
    home = _home(home)
    marker = read_marker(home) if home is not None else None
    return marker["epoch_started_at"] if marker is not None and marker["state"] == "rolled_back" else None


def _check_root(observed: Path, recorded: Any) -> None:
    """Prove ``observed`` is the recorded root; never mints or rewrites anything."""
    if not isinstance(recorded, dict) or not isinstance(recorded.get("path"), str):
        raise PRWriteRetirementError("marker_invalid", "the PR write retirement marker is invalid")
    if str(observed) != recorded["path"]:
        raise PRWriteRetirementError("root_different", f"inventory root {observed} is not the recorded root")
    fd = _open_root(observed)
    try:
        if "token" not in recorded:
            # A marker from before identity tokens: its inode identity proves
            # the root only while it still matches exactly.
            value = os.fstat(fd)
            if recorded != {"path": str(observed), "device": value.st_dev, "inode": value.st_ino}:
                raise PRWriteRetirementError(
                    "root_unproven",
                    f"inventory root {observed} no longer has the device and inode recorded before identity "
                    f"tokens, so it cannot be proven to be the recorded root; run `mimir cultivate "
                    f"pr-retirement migrate` with {FLAG}=1 to preserve its inventory in a fresh epoch",
                )
            return
        expected = recorded["token"]
        if not isinstance(expected, str) or _TOKEN.fullmatch(expected) is None:
            raise PRWriteRetirementError("marker_invalid", "the PR write retirement marker is invalid")
        token = _read_root_token(fd, observed)
        if token is None:
            raise PRWriteRetirementError(
                "root_recreated", f"inventory root {observed} has no identity token: it was recreated",
            )
        if not secrets.compare_digest(token, expected.encode("ascii")):
            raise PRWriteRetirementError(
                "root_recreated", f"inventory root {observed} has a different identity token: it was recreated",
            )
    finally:
        os.close(fd)


def _check_roots(home: Path, marker: dict[str, Any]) -> None:
    root = lease_root()
    if root is None:
        raise PRWriteRetirementError("root_unset", f"{_LEASE_ROOT_ENV} is unset but PR write retirement is recorded")
    # ``root_unproven`` has an operator remedy, so report it only when no
    # other root check refuses.
    unproven: PRWriteRetirementError | None = None
    for observed, key in ((root, "lease_root"), (draft_root(home), "draft_root")):
        try:
            _check_root(observed, marker.get(key))
        except PRWriteRetirementError as exc:
            if exc.code != "root_unproven":
                raise
            unproven = unproven or exc
    if unproven is not None:
        raise unproven


def startup_check(home: Path) -> None:
    """Real pre-ingress startup: refuse before any producer, never mutate."""
    enabled = flag_enabled()
    marker = read_marker(home)
    if marker is None:
        if enabled:
            raise PRWriteRetirementError(
                "migration_required", "run `mimir cultivate pr-retirement migrate` before starting retired",
            )
        return
    _check_roots(home, marker)
    if not enabled and marker["state"] != "rolled_back":
        raise PRWriteRetirementError(
            "rollback_required", "PR writes are retired; use `mimir cultivate pr-retirement rollback`",
        )
    if enabled and marker["state"] != "retired":
        raise PRWriteRetirementError(
            "migration_required", "complete `mimir cultivate pr-retirement migrate` before starting retired",
        )


# -- Inventory ------------------------------------------------------------------------------------------


def _git(path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
    return subprocess.run(["git", "-C", str(path), "-c", "core.hooksPath=/dev/null",
                           "-c", "core.fsmonitor=false", *args],
                          capture_output=True, text=True, timeout=120, env=env)


def _classify_lease(path: Path) -> dict[str, Any]:
    metadata_path = path / _LEASE_METADATA
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        metadata = {}
    git = path / ".git"
    head = _git(path, "rev-parse", "--verify", "HEAD").stdout.strip()
    if any((git / name).exists() for name in ("MERGE_HEAD", "REBASE_HEAD", "rebase-merge", "rebase-apply")):
        kind = "interrupted"
    elif _git(path, "status", "--porcelain=v1", "--untracked-files=all").stdout:
        kind = "dirty"
    elif head and head != metadata.get("head_sha"):
        kind = "clean_unpublished"
    else:
        kind = "clean"
    return {"kind": kind, "path": str(path), "repository": metadata.get("canonical_repo"),
            "pr_number": metadata.get("pr_number"), "head": head or None}


def inventory(home: Path) -> dict[str, Any]:
    """Read-only: no lock taken, nothing written."""
    root = lease_root()
    entries: list[dict[str, Any]] = []
    if root is not None and root.is_dir():
        for path in sorted(root.iterdir()):
            if not path.name.startswith(".") and path.is_dir() and not path.is_symlink():
                entries.append(_classify_lease(path))
        recovery = root / ".recovery"
        for bundle in sorted(recovery.glob("*.bundle")) if recovery.is_dir() else ():
            try:
                record = json.loads(bundle.with_suffix(".json").read_text(encoding="utf-8"))
            except (OSError, ValueError):
                record = {}
            lease = record.get("lease") if isinstance(record.get("lease"), dict) else {}
            entries.append({"kind": "pending_wake" if record.get("wake_pending") is True else "bundle",
                            "path": str(bundle), "repository": lease.get("canonical_repo"),
                            "pr_number": lease.get("pr_number")})
    drafts = draft_root(home)
    for path in sorted(drafts.iterdir()) if drafts.is_dir() else ():
        if path.name != ROOT_TOKEN:
            entries.append({"kind": "draft_archive", "path": str(path), "repository": None, "pr_number": None})
    try:
        marker = read_marker(home)
    except PRWriteRetirementError as exc:
        marker = {"state": "invalid", "reason": exc.code}
    if marker is not None:
        # Root tokens are private: the listing shows only that a root has one.
        marker = {key: {**value, "token": "<private>"} if isinstance(value, dict) and "token" in value else value
                  for key, value in marker.items()}
    return {"marker": marker, "entries": entries}


# -- Migration and rollback -----------------------------------------------------------------------------


@contextlib.contextmanager
def _drained_root(root: Path) -> Iterator[None]:
    """Hold the lease root exclusively; any live legacy writer refuses migration."""
    from .scheduler import active_pr_checkout_lease_paths

    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PRWriteRetirementError("live_writer", "a legacy PR writer holds the lease root") from exc
        live = [path for path in active_pr_checkout_lease_paths() if Path(path).parent == root]
        if live:
            raise PRWriteRetirementError("live_writer", f"legacy PR lease {live[0]} is in use; stop its owner")
        yield
    finally:
        os.close(fd)


def _preserve_lease(path: Path, destination: Path, entry: dict[str, Any]) -> dict[str, Any]:
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    bundle = destination / f"{path.name}.bundle"
    if entry["head"]:
        created = _git(path, "bundle", "create", str(bundle), "--all")
        if created.returncode or _git(path, "bundle", "verify", str(bundle)).returncode:
            raise PRWriteRetirementError("preservation_failed", f"could not verify a bundle for {path}")
    archive = destination / f"{path.name}.tar"
    with tarfile.open(archive, "w") as handle:
        handle.add(path, arcname=path.name, recursive=True)
    shutil.rmtree(path)
    return {**entry, "bundle": str(bundle) if entry["head"] else None, "archive": str(archive)}


def _notice(event: str, **fields: Any) -> None:
    from mimir.event_logger import log_event_sync

    with contextlib.suppress(RuntimeError):
        log_event_sync(event, **fields)


def migrate(home: Path) -> dict[str, Any]:
    """Preserve the whole legacy inventory and record retirement; resumable.

    The only operation that mints a root identity token (see the module docstring).
    """
    if not flag_enabled():
        raise PRWriteRetirementError("flag_required", f"set {FLAG}=1 in the controller environment to migrate")
    root = lease_root()
    if root is None:
        raise PRWriteRetirementError("root_unset", f"{_LEASE_ROOT_ENV} is unset")
    drafts = draft_root(home)
    drafts.mkdir(mode=0o700, parents=True, exist_ok=True)
    preserved: list[dict[str, Any]] = []
    # Drain first: a live legacy writer refuses before any state is written.
    with _drained_root(root):
        marker = read_marker(home)
        unproven = False
        if marker is not None:
            try:
                _check_roots(home, marker)
            except PRWriteRetirementError as exc:
                if exc.code != "root_unproven":
                    raise
                # Never adopt an unproven pre-token root in place.
                unproven = True
        # A checked tokened root keeps its record; every other root is bound by token now.
        roots = {key: marker[key] if marker is not None and "token" in marker[key] else _bind_root(path)
                 for key, path in (("lease_root", root), ("draft_root", drafts))}
        if marker is None or unproven or marker["state"] == "rolled_back":
            # Every migration mints a new epoch; earlier ones stay recorded.
            previous = [] if marker is None else [*marker["previous_epochs"], marker["epoch"]]
            marker = {
                "version": 1, "epoch": uuid.uuid4().hex, "state": "migrating", "previous_epochs": previous,
                **roots, "epoch_started_at": time.time(), "created_at": datetime.now(UTC).isoformat(),
            }
            _write_marker(home, marker)
        else:
            # A proven pre-token root is recorded by token in place.
            bound = {**marker, **roots}
            if bound != marker:
                marker = bound
                _write_marker(home, marker)
            if marker["state"] == "retired":
                return {"status": "retired", "epoch": marker["epoch"], "preserved": []}
        destination = root / _RETIRED / marker["epoch"]
        snapshot = inventory(home)["entries"]
        for entry in snapshot:
            path = Path(entry["path"])
            if entry["kind"] in {"dirty", "interrupted", "clean_unpublished", "clean"}:
                preserved.append(_preserve_lease(path, destination / "leases", entry))
            elif entry["kind"] in {"bundle", "pending_wake"}:
                target = destination / "recovery"
                target.mkdir(mode=0o700, parents=True, exist_ok=True)
                for member in (path, path.with_suffix(".json")):
                    if member.exists():
                        os.replace(member, target / member.name)
                preserved.append({**entry, "archive": str(target / path.name)})
            elif entry["kind"] == "draft_archive":
                target = destination / "drafts"
                target.mkdir(mode=0o700, parents=True, exist_ok=True)
                os.replace(path, target / path.name)
                preserved.append({**entry, "archive": str(target / path.name)})
    notified = set()
    for entry in preserved:
        target = (entry.get("repository"), entry.get("pr_number"))
        if entry["kind"] != "draft_archive" and target not in notified:
            notified.add(target)
            _notice("pr_write_retirement_preserved", repository=target[0], pr_number=target[1],
                    kind=entry["kind"], archive=entry.get("archive"))
    digest = hashlib.sha256(json.dumps(sorted(entry["path"] for entry in preserved)).encode()).hexdigest()
    marker = {**marker, "state": "retired", "inventory_digest": digest, "completed_at": datetime.now(UTC).isoformat()}
    _write_marker(home, marker)
    return {"status": "retired", "epoch": marker["epoch"], "preserved": preserved}


def rollback(home: Path) -> dict[str, Any]:
    """Restore legacy writes in a fresh epoch; earlier artifacts stay preserved, not revived."""
    if flag_enabled():
        raise PRWriteRetirementError("flag_set", f"unset {FLAG} in the controller environment before rollback")
    marker = read_marker(home)
    if marker is None or marker["state"] == "rolled_back":
        raise PRWriteRetirementError("not_retired", "PR writes are not retired")
    _check_roots(home, marker)
    marker = {**marker, "state": "rolled_back", "previous_epochs": [*marker["previous_epochs"], marker["epoch"]],
              "epoch": uuid.uuid4().hex, "epoch_started_at": time.time(),
              "rolled_back_at": datetime.now(UTC).isoformat()}
    _write_marker(home, marker)
    return {"status": "rolled_back", "epoch": marker["epoch"]}
