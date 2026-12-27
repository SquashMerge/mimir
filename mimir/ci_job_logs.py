"""Controller-published CI evidence. Disk files never confer read authority."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import time
from typing import Any
import uuid

from .repo_test_jobs import _log_receipt_path, _output_identity

LOG_ROOT = Path("state/ci-job-logs")
MAX_LOG_BYTES = 8 * 1024 * 1024
MAX_TOTAL_BYTES = 64 * 1024 * 1024
TTL_SECONDS = 24 * 60 * 60
_NAME = re.compile(r"ci-job-[0-9a-f]{32}\.log")


@dataclass(frozen=True)
class _Receipt:
    binding: tuple[str, int, str]
    identity: tuple[int, ...]
    created: float


_receipts: dict[Path, _Receipt] = {}


def observe_ci_job_log_head(repository: str, pull_request: int, head: str) -> None:
    """Revoke logs when the provider or a verified own push observes a new head."""
    home = os.environ.get("MIMIR_HOME")
    if home:
        sweep_ci_job_logs(Path(home), repository=repository, pull_request=pull_request, head=head)


async def maintain_ci_job_logs(home: Path) -> None:
    """Startup orphan sweep and periodic age/size enforcement."""
    import asyncio

    sweep_ci_job_logs(home, startup=True)
    while True:
        await asyncio.sleep(60)
        sweep_ci_job_logs(home)


def _directory(home: Path, *, create: bool = False) -> int:
    """Never traverse a substituted state/log directory."""
    fd = os.open(home.resolve(), os.O_RDONLY | os.O_DIRECTORY)
    try:
        for component in LOG_ROOT.parts:
            if create:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def sweep_ci_job_logs(
    home: Path, *, startup: bool = False,
    repository: str | None = None, pull_request: int | None = None,
    head: str | None = None,
) -> None:
    """Expire at 24h, evict oldest first, and revoke observed obsolete heads.

    Startup discards all orphaned files: receipts deliberately do not survive
    restart. Only controller-generated names are unlinked, without following links.
    """
    try:
        fd = _directory(home)
    except OSError:
        return
    try:
        entries = []
        for name in os.listdir(fd):
            if not _NAME.fullmatch(name):
                continue
            path = home.resolve() / LOG_ROOT / name
            try:
                metadata = os.stat(name, dir_fd=fd, follow_symlinks=False)
                receipt = _receipts.get(path)
                stale_head = (
                    receipt is not None and repository is not None
                    and receipt.binding[:2] == (repository.casefold(), pull_request)
                    and receipt.binding[2] != head
                )
                if startup or stale_head or metadata.st_mtime <= time.time() - TTL_SECONDS:
                    os.unlink(name, dir_fd=fd)
                    _receipts.pop(path, None)
                else:
                    entries.append((metadata.st_mtime_ns, name, metadata.st_size, path))
            except OSError:
                continue
        total = sum(item[2] for item in entries)
        for _, name, size, path in sorted(entries):
            if total <= MAX_TOTAL_BYTES:
                break
            try:
                os.unlink(name, dir_fd=fd)
                _receipts.pop(path, None)
                total -= size
            except OSError:
                pass
        for path in tuple(_receipts):
            if path.parent == home.resolve() / LOG_ROOT and not path.exists():
                _receipts.pop(path, None)
    except OSError:
        # Retention is best effort, never a reason to lose the excerpt or stop
        # the periodic sweeper after a transient filesystem failure.
        pass
    finally:
        os.close(fd)


def publish_ci_job_log(home: Path, scope: Any, data: bytes) -> str | None:
    """Publish only scrubbed bytes from a verified run after PR head confirmation."""
    if not data or len(data) > MAX_LOG_BYTES:
        return None
    name = f"ci-job-{uuid.uuid4().hex}.log"
    path = home.resolve() / LOG_ROOT / name
    fd = None
    created = False
    try:
        fd = _directory(home, create=True)
        output = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
        created = True
        with os.fdopen(output, "wb") as stream:
            stream.write(data)
        _receipts[path] = _Receipt(
            (scope.canonical_repo.casefold(), scope.pr_number, scope.observed_head_sha),
            _output_identity(path), time.time(),
        )
        sweep_ci_job_logs(home, repository=scope.canonical_repo,
                          pull_request=scope.pr_number, head=scope.observed_head_sha)
        return "/" + str(LOG_ROOT / name) if path in _receipts else None
    except (OSError, ValueError, RuntimeError):
        if created:
            try:
                os.unlink(name, dir_fd=fd)
            except OSError:
                pass
            _receipts.pop(path, None)
        return None
    finally:
        if fd is not None:
            os.close(fd)


def ci_job_log_lease(path: Path, auth: Any, *, home: Path | None = None) -> Any:
    """Authorize the unchanged file against this turn's live, attested PR grant."""
    from .access_control import (
        _target_within_active_pr_checkout_lease, _valid_scoped_pr_grant,
        pr_checkout_lease_attestation,
    )
    from .plugins.core import selected_policy_registry

    path = _log_receipt_path(path, auth, LOG_ROOT, _receipts, home=home)
    receipt = _receipts.get(path)
    if receipt is None:
        return None
    if time.time() - receipt.created >= TTL_SECONDS:
        sweep_ci_job_logs(path.parents[2])
        return None
    try:
        if _output_identity(path) != receipt.identity:
            return None
    except (OSError, ValueError, RuntimeError):
        return None
    states = []
    for inventory in (getattr(auth, "server_discovered_pr_states", None),
                      getattr(auth, "repo_pr_scope_registry", None)):
        states.extend(getattr(inventory, "review_states", ()))
    policy = selected_policy_registry()
    for state in states:
        scope = getattr(state, "action_scope", None)
        lease = getattr(state, "checkout_lease", None)
        if scope is None or lease is None:
            continue
        if (scope.canonical_repo.casefold(), scope.pr_number, scope.observed_head_sha) != receipt.binding:
            if (scope.canonical_repo.casefold(), scope.pr_number) == receipt.binding[:2]:
                observe_ci_job_log_head(scope.canonical_repo, scope.pr_number, scope.observed_head_sha)
            continue
        if lease.head_sha != receipt.binding[2]:
            continue
        protocol = policy.scoped_actions.get(scope.owner)
        if (protocol is not None
                and _target_within_active_pr_checkout_lease(str(lease.path), state)
                and _valid_scoped_pr_grant(
                    auth, scope.owner, protocol.action_type("repo.inspect"), protocol,
                    scope, state, tool_name="read_file",
                )
                and pr_checkout_lease_attestation(auth, scope, lease).ok):
            return lease
    return None


def service_ci_job_log_access(path: Path, auth: Any) -> bool | None:
    """Check the CI-log reservation on both routes without reserving other logs."""
    from .read_policy import _matches_reserved_root

    home = os.environ.get("MIMIR_HOME")
    if not home:
        return None
    try:
        root = Path(home).resolve() / LOG_ROOT
        resolved = path.resolve(strict=False)
        if not (
            _matches_reserved_root(path, root)
            or (resolved != path and _matches_reserved_root(resolved, root))
        ):
            return None
    except (OSError, RuntimeError):
        return False
    service = getattr(auth, "service_authority", None)
    if not getattr(auth, "is_service", False) or getattr(service, "authority_profile", None) != "github":
        return False
    return ci_job_log_lease(path, auth) is not None
