"""Reclaim rebuildable outputs without expiring an attempt's autopsy evidence."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from functools import cache, partial
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
from typing import Any


DEFAULT_BUILD_OUTPUT_DIRS = ("target", "node_modules")
Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
_PROTECTED_DIRECTORIES = frozenset({
    ".git", ".factory", ".factory-runtime", ".factory-sandboxes", ".worklink", "evidence", "checkout",
})
_CACHE_DIRECTORY_SIGNATURE = b"Signature: 8a477f597d28d172789f06886806bc55"
# Process-local, like the reaper's factory checkout retention notices.
_reported_worktree_refusals: set[tuple[Path, str]] = set()


def validate_build_output_dirs(value: object) -> tuple[str, ...]:
    """Only literal top-level names; never metadata or evidence anchors."""
    if not isinstance(value, (list, tuple)) or len(value) > 128 or any(
        not isinstance(name, str)
        or re.fullmatch(r"[A-Za-z0-9_.-]+", name) is None
        or name == "."
        or ".." in name
        or name in _PROTECTED_DIRECTORIES
        for name in value
    ):
        raise ValueError("build_output_dirs must be top-level relative directory names")
    return tuple(dict.fromkeys(value))


def _open_path(path: Path) -> int:
    """Pin every ancestor, not merely the final directory."""
    walk_flags = _FLAGS | getattr(os, "O_PATH", 0)
    fd = os.open("/", walk_flags)
    try:
        for component in path.absolute().parts[1:]:
            child = os.open(component, walk_flags, dir_fd=fd)
            os.close(fd)
            fd = child
        return os.open(".", _FLAGS, dir_fd=fd)
    finally:
        os.close(fd)


def checkout_mount_id(fd: int) -> str:
    # A bind mount can have the same st_dev as the attempt. Inspect the opened
    # directory's mount rather than treating a matching device as containment.
    with open(f"/proc/self/fdinfo/{fd}", encoding="ascii") as info:
        for line in info:
            if line.startswith("mnt_id:"):
                return line.split()[1]
    raise RuntimeError("build output mount identity is unavailable")


def directory_bytes(fd: int, *, freed: bool = False,
                    seen: set[tuple[int, int]] | None = None,
                    mount_id: str | None = None) -> int:
    """Allocated bytes without following symlinks or double-counting hardlinks.

    For deletion, omit hardlinks with peers surviving outside this tree.
    """
    entries: dict[tuple[int, int], tuple[os.stat_result, int]] = {}
    seen = seen if seen is not None else set()

    def walk(directory: int) -> None:
        if mount_id is not None and checkout_mount_id(directory) != mount_id:
            raise RuntimeError("build output crosses a mount boundary")
        for name in os.listdir(directory):
            value = os.stat(name, dir_fd=directory, follow_symlinks=False)
            key = (value.st_dev, value.st_ino)
            if key in seen:
                continue
            entries[key] = (value, entries.get(key, (value, 0))[1] + 1)
            if stat.S_ISDIR(value.st_mode):
                child = os.open(name, _FLAGS, dir_fd=directory)
                try:
                    walk(child)
                finally:
                    os.close(child)

    walk(fd)
    root = os.fstat(fd)
    total = (0 if (root.st_dev, root.st_ino) in seen else root.st_blocks * 512) + sum(
        value.st_blocks * 512 for value, count in entries.values()
        if not freed or stat.S_ISDIR(value.st_mode) or value.st_nlink <= count
    )
    seen.update(entries)
    seen.add((root.st_dev, root.st_ino))
    return total


def operate_outputs(fd: int, directories: list[dict[str, Any]], *, remove: bool) -> dict[str, Any]:
    """Executor-side fd-relative operation on controller-approved ignored names.

    Git checks use controller-private metadata. The executor authenticates the
    attempt FD and selected directory inodes; it never runs checkout code as root.
    """
    if not isinstance(directories, list) or len(directories) > 128:
        raise ValueError("invalid build output selection")
    for item in directories:
        if not isinstance(item, dict) or set(item) != {"name", "device", "inode"}:
            raise ValueError("invalid build output identity")
        validate_build_output_dirs([item["name"]])
        if any(type(item[key]) is not int for key in ("device", "inode")):
            raise ValueError("invalid build output identity")
    if remove and not shutil.rmtree.avoids_symlink_attacks:
        raise RuntimeError("symlink-safe build output deletion is unavailable")
    removed: list[str] = []
    total = 0
    seen: set[tuple[int, int]] = set()
    mount_id = checkout_mount_id(fd) if remove and directories else None
    for item in directories:
        name = item["name"]
        value = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if not stat.S_ISDIR(value.st_mode) or (value.st_dev, value.st_ino) != (
            item["device"], item["inode"],
        ):
            raise RuntimeError("build output directory identity changed")
        child = os.open(name, _FLAGS, dir_fd=fd)
        try:
            opened = os.fstat(child)
            if (opened.st_dev, opened.st_ino) != (item["device"], item["inode"]):
                raise RuntimeError("opened build output identity changed")
            size = directory_bytes(child, freed=remove, seen=None if remove else seen, mount_id=mount_id)
        finally:
            os.close(child)
        if remove:
            shutil.rmtree(name, dir_fd=fd)
            removed.append(name)
        total += size
    return {
        "directories": removed, "build_output_bytes": total,
        "retained_bytes": None if remove else directory_bytes(fd),
    }


def _configured_dirs(home: Path, repo: Path) -> tuple[str, ...]:
    from ..repository import RepositoryInventory

    inventory = RepositoryInventory.load(home / "repositories.yaml")
    configured = next((
        item for item in inventory.repositories
        if repo.resolve() in {item.root, item.worklink_base}
    ), None)
    return configured.build_output_dirs if configured else DEFAULT_BUILD_OUTPUT_DIRS


def _selected_outputs(
    fd: int, names: tuple[str, ...], run: Callable[..., subprocess.CompletedProcess[str]],
) -> list[dict[str, Any]]:
    head_paths = run("ls-tree", "-r", "-z", "--name-only", "HEAD", timeout=30)
    if head_paths.returncode != 0:
        raise RuntimeError("cannot inspect tracked build output paths")
    paths = head_paths.stdout.split("\0")
    selected = []
    for name in names:
        if any(path == name or path.startswith(name + "/") for path in paths):
            continue
        try:
            value = os.stat(name, dir_fd=fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if not stat.S_ISDIR(value.st_mode):
            continue
        # Tracked descendants (including staged additions) are preservation
        # inputs, even when an ignore rule names their parent.
        ignored = run("check-ignore", "-q", "--", name + "/", timeout=30)
        tracked = run("ls-files", "-z", "--", name, timeout=30)
        if ignored.returncode != 0 or tracked.returncode != 0 or tracked.stdout:
            continue
        selected.append({"name": name, "device": value.st_dev, "inode": value.st_ino})
    return selected


@contextmanager
def _linked_checkout_git(
    fd: int, checkout: Path, common_checkout: Path, repo: Path,
) -> Iterator[Callable[..., subprocess.CompletedProcess[str]]]:
    from .identities import get_identities
    from .safe_git import SafeGitError, _read_regular_file, inspect_linked_worktree
    from .worker_client import worklink_checkout_root

    pointer = _read_regular_file(fd, ".git").decode().strip()
    if not pointer.startswith("gitdir: "):
        raise SafeGitError("linked checkout has no Git directory pointer")
    admin = Path(os.path.abspath(checkout / pointer.removeprefix("gitdir: ")))
    # A slice uses its parent clone, or the base repository for process-era
    # attempts that were themselves linked worktrees.
    for base in (common_checkout, repo):
        if admin.parent != base / ".git" / "worktrees":
            continue
        # The worker creates factory metadata; the controller owns the
        # process-era base repository and runs the read-only inspection.
        owner = (get_identities().worklink_uid
                 if base != repo and checkout.is_relative_to(worklink_checkout_root())
                 else os.geteuid())
        common_fd = _open_path(base / ".git")
        try:
            with inspect_linked_worktree(fd, checkout, common_fd, admin.name, owner=owner) as run:
                yield run
        finally:
            os.close(common_fd)
        return
    raise SafeGitError("linked checkout Git directory is outside its repository")


def _tagged_cargo_target(fd: int) -> list[dict[str, Any]]:
    """Select a target whose creator declared the whole tree disposable."""
    from .safe_git import SafeGitError, _read_regular_file

    try:
        target_fd = os.open("target", _FLAGS, dir_fd=fd)
        try:
            if not _read_regular_file(target_fd, "CACHEDIR.TAG").startswith(_CACHE_DIRECTORY_SIGNATURE):
                return []
            value = os.fstat(target_fd)
        finally:
            os.close(target_fd)
    except (OSError, SafeGitError):
        return []
    return [{"name": "target", "device": value.st_dev, "inode": value.st_ino}]


def _operate_checkout(home: Path, repo: Path, checkout: Path, common_checkout: Path,
                      names: tuple[str, ...], issue: int, attempt: int, *,
                      remove: bool, mount_id: str | None) -> tuple[dict[str, Any], str | None]:
    from .safe_git import ControllerGitPublication, SafeGitError
    from .worker_client import WorkerClient, worklink_checkout_root

    fd = _open_path(checkout)
    try:
        if mount_id is not None and checkout_mount_id(fd) != mount_id:
            raise RuntimeError("checkout crosses the attempt's mount boundary")
        linked = stat.S_ISREG(os.stat(".git", dir_fd=fd, follow_symlinks=False).st_mode)
        if not linked and checkout.is_relative_to(common_checkout / ".factory"):
            raise RuntimeError("factory slice is not a linked Git worktree")
        refusal = None
        if linked:
            with ExitStack() as stack:
                try:
                    run = stack.enter_context(_linked_checkout_git(fd, checkout, common_checkout, repo))
                except (OSError, SafeGitError, ValueError) as exc:
                    # Only an opted-in, explicitly tagged Cargo cache can be
                    # selected without a usable HEAD/index. A Git query
                    # failure after inspection opened never takes this path.
                    if not (remove and "target" in names
                            and checkout.is_relative_to(common_checkout / ".factory")):
                        raise
                    selected = _tagged_cargo_target(fd)
                    if not selected:
                        raise
                    refusal = str(exc)
                else:
                    selected = _selected_outputs(fd, names, run)
        else:
            with ControllerGitPublication.capture(
                fd, repo, f"issue/{issue}-a{attempt}", home / "state/worklink/publication",
            ) as git:
                git.use_checkout_index()
                selected = _selected_outputs(fd, names, git.run)
        if checkout.is_relative_to(worklink_checkout_root()):
            return WorkerClient(None).build_outputs(
                fd, issue=issue, attempt=attempt, directories=selected, remove=remove,
            ), refusal
        # Legacy controller-owned trees need no privilege boundary.
        if os.fstat(fd).st_uid != os.geteuid():
            raise RuntimeError("foreign checkout requires the worker executor")
        return operate_outputs(fd, selected, remove=remove), refusal
    finally:
        os.close(fd)


def _overlaps(left: Path, right: Path) -> bool:
    return left == right or left in right.parents or right in left.parents


def _has_outputs(checkout: Path, names: tuple[str, ...]) -> bool:
    """Avoid Git/issue lookups on every tick once an attempt is already clean."""
    try:
        fd = _open_path(checkout)
    except (FileNotFoundError, NotADirectoryError):
        return False
    try:
        for name in names:
            try:
                value = os.stat(name, dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if stat.S_ISDIR(value.st_mode):
                return True
        return False
    finally:
        os.close(fd)


def _subdirectories(parent: Path) -> list[Path]:
    try:
        fd = _open_path(parent)
    except (FileNotFoundError, NotADirectoryError):
        return []
    try:
        with os.scandir(fd) as entries:
            return [parent / entry.name for entry in entries if entry.is_dir(follow_symlinks=False)]
    finally:
        os.close(fd)


def _checkout_targets(checkout: Path, repo: Path) -> Iterator[tuple[Path, Path]]:
    """Yield only checkout roots, along with their possible Git worktree parent."""
    from .factory_state import _valid_record_run_id

    sandboxes = [path for path in _subdirectories(checkout / ".factory-sandboxes")
                 if _valid_record_run_id(path.name)]
    yield checkout, repo
    for sandbox in sandboxes:
        yield sandbox, checkout
    for root in (checkout, *sandboxes):
        control = root / ".factory"
        for run in _subdirectories(control / "worktrees"):
            if _valid_record_run_id(run.name) and (root == checkout or run.name == root.name):
                yield from ((slice_path, root) for slice_path in _subdirectories(run))
        # Earlier factories kept slice checkouts under the run directory.
        for run in _subdirectories(control):
            if _valid_record_run_id(run.name) and (root == checkout or run.name == root.name):
                yield from ((slice_path, root) for slice_path in _subdirectories(run / "worktrees"))


def _published_finished(evidence: dict[str, Any], run: Runner) -> bool:
    """Publication alone is not retirement: local-gate PRs can still have CI."""
    pr = evidence.get("pr_url")
    if pr is None:
        return True
    if not isinstance(pr, str) or re.fullmatch(
        r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[1-9][0-9]*", pr,
    ) is None:
        return False
    sha = evidence.get("head_sha")
    valid_sha = isinstance(sha, str) and re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha) is not None
    checks = evidence.get("ci_checks")
    if valid_sha and evidence.get("gate_mode") == "ci" and isinstance(checks, list) and checks and all(
        isinstance(row, (list, tuple)) and len(row) == 2 and row[1] in {"success", "neutral", "skipped"}
        for row in checks
    ):
        return True  # Controller-observed, head-bound CI completion.
    shown = run(["gh", "pr", "view", pr, "--json", "state,headRefOid,statusCheckRollup"])
    if shown.returncode != 0:
        return False
    data = json.loads(shown.stdout)
    if not isinstance(data, dict):
        return False
    if data.get("state") in {"MERGED", "CLOSED"}:
        return True
    if (data.get("state") != "OPEN" or not valid_sha
            or data.get("headRefOid") != sha):
        return False
    checks = data.get("statusCheckRollup")
    if not isinstance(checks, list) or not checks:
        return False
    return all(isinstance(row, dict) and (
        row.get("__typename") == "CheckRun" and row.get("status") == "COMPLETED"
        and row.get("conclusion") in {
            "SUCCESS", "FAILURE", "NEUTRAL", "SKIPPED", "CANCELLED", "TIMED_OUT",
            "ACTION_REQUIRED", "STARTUP_FAILURE", "STALE",
        }
        or row.get("__typename") == "StatusContext" and row.get("state") in {"SUCCESS", "FAILURE", "ERROR"}
    ) for row in checks)


def _terminal(home: Path, child: Path, checkout: Path, records: list[tuple[Any, bool]], run: Runner) -> bool:
    """Positive terminal evidence only; unknown ownership never authorizes."""
    from .factory_state import factory_process_is_verified_dead
    from .control import operator_stop_requested
    from .merge_closure import _read_issue

    issue, attempt = map(int, child.name.split("-"))
    resolved_child = child.resolve()
    archived_factory = False
    terminal_factory = False
    factory_publications = []
    for record, archived in records:
        sandbox = Path(record.sandbox)
        if not _overlaps(resolved_child, sandbox.resolve()):
            continue
        if not factory_process_is_verified_dead(record) or not record.children_reaped:
            return False
        if archived:
            if (record.issue_id, record.attempt) != (issue, attempt) or sandbox not in {
                checkout, checkout / ".factory-sandboxes" / record.run_id,
            }:
                return False
            archived_factory = True
            continue
        if record.controller_phase not in {"terminal", "failed", "stopped", "published-with-controller-error"}:
            return False
        if record.status is not None and record.status.is_parked:
            return False
        if record.controller_phase == "terminal" and (
            record.status is None or not record.status.is_terminal
        ):
            return False
        terminal_factory |= record.controller_phase in {"failed", "stopped"} or (
            record.status is not None and record.status.is_terminal
        )
        if (getattr(record.status, "status", None) == "completed"
                and getattr(record.status, "pr_url", None)):
            factory_publications.append({"pr_url": record.status.pr_url})

    # Evidence can predate an active retry, review, or CI handoff. Always
    # check the live issue before trusting evidence from the retained attempt.
    snapshot = _read_issue(issue, run)
    if snapshot.labels & {"worklink:in-progress", "worklink:ci-waiting", "worklink:ci-runner-starved"}:
        return False
    if snapshot.is_open and "worklink:review" in snapshot.labels:
        return False
    if not snapshot.is_open or archived_factory:
        return True
    if operator_stop_requested(home, issue, attempt):
        return True
    evidence_path = home / "state/worklink/evidence" / f"{issue}-{attempt}.json"
    if evidence_path.exists():
        evidence = json.loads(evidence_path.read_text())
        if not (evidence.get("issue") == issue and evidence.get("attempt") == attempt
                and evidence.get("status") in {"completed", "blocked", "failed", "stopped", "merged", "closed"}):
            return False
        if evidence["status"] != "completed" or _published_finished(evidence, run):
            return True
    elif terminal_factory and all(_published_finished(item, run) for item in factory_publications):
        return True
    return bool(snapshot.labels & {"worklink:blocked", "worklink:failed", "worklink:stopped", "worklink:merged"})


def _cleanup_runner(home: Path) -> Runner:
    return partial(subprocess.run, cwd=str(home), capture_output=True, text=True, check=False, timeout=30)


def retained_build_outputs(home: Path, repo: Path, *, remove: bool,
                           issue_id: int | None = None, runner: Runner | None = None) -> dict[str, int]:
    """Sweep or measure ended attempts under the checkout recovery interlocks.

    Preservation's ls-files --cached --others --exclude-standard omits these
    ignored, untracked outputs. It does not need them even before its snapshot.
    """
    from .autonomy import _log_best_effort, chainlink_bin
    from .checkout import _attempt_roots
    from .ci_recovery import retained_checkouts
    from .claims import read_lock_issue_ids
    from .control import _claim_mutex
    from .factory_state import factory_checkout_interlock, factory_issue_resource_lock, list_factory_records
    from .run_state import list_run_states, runs_dir

    totals = {"retained_bytes": 0, "build_output_bytes": 0, "attempts": 0, "unavailable": 0}
    repo = Path(os.path.abspath(repo))
    names = _configured_dirs(home, repo)
    if remove and not names:
        return totals
    run = runner or _cleanup_runner(home)

    @cache
    def lock_owners() -> set[int] | None:
        # Read once under the claim interlock, only if there is a candidate.
        # Even a lock without an in-progress label can be a retained claim.
        try:
            return read_lock_issue_ids(run([chainlink_bin(), "locks", "list", "--json"]), require_identity=True)
        except (OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as exc:
            _log_best_effort("worklink_build_outputs_cleanup_failed", reason=str(exc))
            return None

    with factory_checkout_interlock(home, pruning=True) as acquired, _claim_mutex(home):
        if not acquired:
            return {**totals, "unavailable": 1}
        try:
            listings = [
                (list_factory_records(home), False),
                (list_factory_records(home, archived=True, archived_metadata_only=True), True),
            ]
            if any(listing.failures for listing, _ in listings):
                return {**totals, "unavailable": 1}
            states = list_run_states(home)
            if len(list(runs_dir(home).glob("*.json"))) != len(states):
                return {**totals, "unavailable": 1}
            protected = {Path(state.checkout).resolve() for state in states if state.checkout}
            protected.update(retained_checkouts(home))
            records = [(record, archived) for listing, archived in listings for record in listing.records]
        except (OSError, ValueError, KeyError, TypeError, RuntimeError):
            return {**totals, "unavailable": 1}
        visited: set[Path] = set()
        for root, _ in _attempt_roots(repo, ".worklink"):
            for child in _subdirectories(root):
                if re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", child.name) is None:
                    continue
                issue, attempt = map(int, child.name.split("-"))
                if issue_id is not None and issue != issue_id:
                    continue
                if child.absolute() in visited:
                    continue
                visited.add(child.absolute())
                with factory_issue_resource_lock(home, issue) as locked:
                    if not locked:
                        continue
                    # Recovery can reuse an earlier checkout. Match paths as
                    # well as issue numbers, including CI and resumable states.
                    if (any(state.issue_id == issue for state in states)
                            or any(_overlaps(child.resolve(), path) for path in protected)):
                        continue
                    try:
                        checkout = child / "checkout" if os.path.lexists(child / "checkout") else child
                        targets = [(target, common) for target, common in _checkout_targets(checkout, repo)
                                   if _has_outputs(target, names)]
                        if remove and not targets:
                            continue
                        claimed = lock_owners()
                        if claimed is None:
                            return {**totals, "unavailable": totals["unavailable"] + 1}
                        if issue in claimed or not _terminal(home, child, checkout, records, run):
                            continue
                        fd = _open_path(child.parent)
                        try:
                            mount_id = checkout_mount_id(fd) if remove else None
                        finally:
                            os.close(fd)
                        for target, common in targets:
                            try:
                                result, refusal = _operate_checkout(
                                    home, repo, target, common, names, issue, attempt,
                                    remove=remove, mount_id=mount_id,
                                )
                            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                                result, refusal = None, str(exc)
                            if refusal is not None:
                                totals["unavailable"] += 1
                                key = (child.absolute(), refusal)
                                if key not in _reported_worktree_refusals:
                                    _reported_worktree_refusals.add(key)
                                    _log_best_effort("worklink_build_outputs_cleanup_failed",
                                                     issue_id=issue, attempt=attempt, checkout=str(target),
                                                     reason=refusal)
                            if result is None:
                                continue
                            totals["build_output_bytes"] += result["build_output_bytes"]
                            if remove and result["directories"]:
                                _log_best_effort(
                                    "worklink_build_outputs_removed", issue_id=issue, attempt=attempt,
                                    checkout=str(target), directories=result["directories"],
                                    bytes_freed=result["build_output_bytes"],
                                )
                        if not remove:
                            from .worker_client import WorkerClient, worklink_checkout_root

                            fd = _open_path(child)
                            try:
                                measured = (
                                    WorkerClient(None).build_outputs(
                                        fd, issue=issue, attempt=attempt, directories=[], remove=False,
                                    )
                                    if child.is_relative_to(worklink_checkout_root())
                                    else operate_outputs(fd, [], remove=False)
                                )
                                totals["retained_bytes"] += measured["retained_bytes"]
                            finally:
                                os.close(fd)
                        totals["attempts"] += 1
                    except (OSError, ValueError, KeyError, TypeError, RuntimeError, AttributeError,
                            subprocess.SubprocessError) as exc:
                        totals["unavailable"] += 1
                        _log_best_effort("worklink_build_outputs_cleanup_failed",
                                         issue_id=issue, attempt=attempt, reason=str(exc))
    return totals


def reclaim_issue_build_outputs(home: Path, repo: Path, issue_id: int, *, runner: Runner | None = None) -> None:
    """Best-effort immediate cleanup after the terminal transition releases its locks."""
    from .autonomy import _log_best_effort

    try:
        retained_build_outputs(home, repo, remove=True, issue_id=issue_id, runner=runner)
    except Exception as exc:  # A verified closure or archival has already committed.
        _log_best_effort("worklink_build_outputs_cleanup_failed", issue_id=issue_id, reason=str(exc))
