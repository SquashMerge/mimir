"""Operator-only base sync, called under the retained controller lock as worklink."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
from contextlib import ExitStack
from typing import TYPE_CHECKING

from .daemon_client import DaemonClientError
from .factory_ownership import require_git_owner
from .factory_state import (
    FactoryRepairJournalRetired,
    _read_factory_json,
    require_no_factory_repair_journal_at,
)

if TYPE_CHECKING:
    from .daemon_sessions import ControllerRecord


def require_retained_checkout_access(record: ControllerRecord) -> None:
    """Probe as the actual worker, before persisting intent or touching Git."""
    run_id = record.factory_run_id or f"chainlink-{record.issue_id}"
    directory = None
    path_class = "checkout"
    try:
        directory = os.open(record.checkout_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        for depth, component in enumerate((None, ".factory-sandboxes", run_id, ".factory", run_id)):
            if component is not None:
                child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                os.close(directory)
                directory = child
            if not os.access(".", os.R_OK | os.W_OK | os.X_OK, dir_fd=directory, effective_ids=True):
                raise PermissionError
            if depth == 2:
                require_git_owner(directory, os.geteuid())
            path_class = "sandbox" if component in (None, ".factory-sandboxes") else "run_state"
        fd = os.open("run.json", os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise PermissionError
        finally:
            os.close(fd)
        require_no_factory_repair_journal_at(directory)
    except FactoryRepairJournalRetired as exc:
        raise DaemonClientError(str(exc)) from exc
    except OSError:
        raise DaemonClientError(f"retained_checkout_access_invalid: {path_class}") from None
    finally:
        if directory is not None:
            os.close(directory)


def operator_base_sync(record: ControllerRecord, controller_path: Path) -> dict[str, str]:
    from .backends.feature_factory import (
        DEFAULT_FACTORY_ENTRYPOINT, _run_bounded, resolve_factory_entrypoint,
    )
    from .daemon_sessions import session_environment
    from .factory_intake import admitted_source_run
    from .identities import get_identities

    cleanup = ExitStack()
    try:
        if os.geteuid() != get_identities().worklink_uid:
            raise DaemonClientError("base_sync_identity_invalid")
        run_id = record.factory_run_id or f"chainlink-{record.issue_id}"
        checkout = Path(record.checkout_path)
        if run_id != f"chainlink-{record.issue_id}" and not admitted_source_run(
                checkout, record.issue_id, record.attempt, run_id):
            raise DaemonClientError("base_sync_binding_invalid")
        repo = checkout / ".factory-sandboxes" / run_id
        manifest = _read_factory_json(repo, (".factory", run_id, "run.json"))
        worktree = repo / manifest["worktree"]
        if (manifest.get("run_id") != run_id or not worktree.is_dir()
                or worktree.resolve() != worktree.absolute()
                or not worktree.is_relative_to(repo)):
            raise DaemonClientError("base_sync_worktree_invalid")
        base, branch = manifest["pr_base"], manifest["branch"]
        syncs = manifest.get("base_syncs", [])
        root = next(row for row in manifest["slices"] if row.get("depends_on") == [])
        point = syncs[-1]["base"] if syncs else root["base_ref"]
        if not isinstance(point, str) or re.fullmatch(r"[0-9a-f]{40}", point) is None:
            raise DaemonClientError("base_sync_branch_point_invalid")
        home = controller_path.with_suffix(".home")
        # A retired driver's private home may have been removed on release.
        home.mkdir(mode=0o700, exist_ok=True)
        # Base sync can run on an already retired session, so it owns its scratch.
        tmpdir = Path(cleanup.enter_context(tempfile.TemporaryDirectory(prefix="mwl-sync-", dir="/tmp")))
        credentials = {k: os.environ[k] for k in ("GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY")
                       if k in os.environ}
        environment = session_environment({}, home=home, git_settings=(
            ("safe.directory", str(worktree)), ("core.hooksPath", "/dev/null"),
            ("user.name", "Worklink"), ("user.email", "worklink@localhost"),
            ("credential.helper", ""), ("credential.https://github.com.helper", "!gh auth git-credential"),
        ), credentials=credentials, tmpdir=tmpdir)
        environment["GIT_TERMINAL_PROMPT"] = "0"

        def git(*args: str, reason: str = "base_sync_git_refused", checked: bool = True):
            result = _run_bounded(["git", "-C", str(worktree), *args], cwd=worktree,
                                  env=environment, timeout=60, output_limit=1024 * 1024)
            if checked and result.returncode:
                raise DaemonClientError(reason)
            return result

        if (git("status", "--porcelain", "--untracked-files=all").stdout.strip()
                or git("symbolic-ref", "--short", "HEAD").stdout.decode().strip() != branch
                or git("rev-parse", "--verify", "--quiet", "MERGE_HEAD", checked=False).returncode == 0):
            raise DaemonClientError("base_sync_worktree_not_clean")
        git("check-ref-format", f"refs/heads/{base}")
        git("fetch", "--", "origin", base, reason="base_sync_fetch_refused")
        target = git("rev-parse", "--verify", f"refs/remotes/origin/{base}").stdout.decode().strip()
        if target == point or git("merge-base", "--is-ancestor", point, target, checked=False).returncode:
            raise DaemonClientError("base_sync_base_not_advanced")
        # Refuse BEFORE checkout: even an automatic merge may replace factory's
        # configuration or conceal state. --no-renames includes both rename ends.
        paths = git("diff", "--no-renames", "--name-only", "-z", point, target).stdout.split(b"\0")
        if any(path in {b".factory", b".git", b".gitignore", b".factory.json"}
               or path.startswith((b".factory/", b".git/")) for path in paths):
            raise DaemonClientError("base_sync_control_plane_changed")
        try:
            merged = git("merge", "--no-ff", "--no-edit", f"origin/{base}", checked=False)
        except (OSError, RuntimeError, subprocess.SubprocessError):
            git("merge", "--abort", reason="base_sync_abort_refused")
            raise DaemonClientError("base_sync_merge_refused") from None
        if merged.returncode:
            git("merge", "--abort", reason="base_sync_abort_refused")
            raise DaemonClientError("base_sync_merge_conflict")
        head = git("rev-parse", "HEAD").stdout.decode().strip()
        entrypoint = resolve_factory_entrypoint(DEFAULT_FACTORY_ENTRYPOINT)
        result = _run_bounded([
            "node", str(entrypoint), "sync-base", run_id, "--merge-commit", head,
            "--reason", "operator resume-session --sync-base", "--repo", str(repo), "--json",
        ], cwd=worktree, env=environment, timeout=3300, output_limit=1024 * 1024)
        if result.returncode:
            # Factory may already have persisted the sync before verify refused.
            # Never reset a merge that its durable state now references.
            raise DaemonClientError("base_sync_factory_refused")
        evidence = json.loads(result.stdout)
        if (evidence.get("run_id") != run_id or evidence.get("branch_point") != target
                or evidence.get("base_sync", {}).get("merge_commit") != head):
            raise DaemonClientError("base_sync_evidence_invalid")
        return {"merge_commit": head, "branch_point": target}
    except DaemonClientError:
        raise
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError, StopIteration,
            subprocess.SubprocessError):
        # Never expose Git, factory, repository config, remote bodies or secrets.
        raise DaemonClientError("base_sync_operation_refused") from None
    finally:
        cleanup.close()
