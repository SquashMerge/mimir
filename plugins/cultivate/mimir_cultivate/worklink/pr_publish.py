"""Drain admitted PR remediation orders through the ordinary builder to publication.

Every step that grants an effect is proof-or-defer:

* authority comes only from the protected PR ledger (``pr_ownership``), never
  from editable ordinary state, and a generation acts only while it holds the
  owner's exclusive lock;
* the candidate moves only through controller-owned Git: a bare mirror, private
  publication metadata, and a fresh gate checkout allocated from that mirror;
* a moved PR head is merged in only when the provider's authenticated activity
  names a trusted updater and the old head is an ancestor of the new one; a
  conflicted merge is resolved by a second builder generation and verified;
* a mergeability order keeps the PR current with its verified ``base_oid``
  (owner decision D6): a clean PR behind its base gets GitHub's update-branch,
  pinned to the exact head, from this controller; a conflicting PR's builder
  merges ``base_oid``. Both re-check the live base tip right before the effect
  and settle a moved base as stale, so a new triage binds the new tip;
* PR repair (review and CI orders) merges the verified live base before the
  builder runs and reconciles a base that moves again before publication,
  re-gating the exact result, within the same bounded race as a moved head
  (#2414). The controller merges a clean base; a conflict is the builder's
  work. Base history that no longer descends from its last verified tip refuses;
* a local gate or a configured CI quick gate must pass on the exact candidate
  before the full-ref compare-and-swap;
* every send (the CAS push, or update-branch) is recorded before it runs, with
  everything its report needs. The live base check is the last step before
  the send; a refusal there withdraws the unsent record;
* a send that was acknowledged is finished from that record. One whose
  outcome is unknown stays ``publishing`` and is observed again each cycle.
  Only positive evidence causes a transition:
  - a landing, recognized from the record, finishes it;
  - a closed PR, or a branch that moved off the conditional head without our
    effect, proves it can never land;
  - a branch still at the old head after the send has settled is resent in
    place with the same compare-and-swap (the same candidate and lease, or the
    same ``expected_head_sha``). It cannot apply twice and is never rebuilt.
  An inconclusive read (unavailable, lagging, unproven) never causes a
  transition;
* the retry budget counts only the repair's own failures (red CI on its
  candidate, a refused update, or a commit policy refusal). System failures
  are never charged;
* hosted CI is a separate generation for the exact published SHA, observed by
  the same proof gate as triage, and trusted only with a recorded attestation.

Anything not positively proven defers: no CAS, no settlement.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
from dataclasses import asdict, dataclass, field, fields, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Iterable, Iterator, Protocol

from .pr_ownership import (
    BUILDER_CLEANUP_UNVERIFIED, PRAttachmentsChanged, PRControlError, RepairReceiptProofs, _attached_review_at_head,
    _receipt_versions, _review_already_repaired, _review_versions, isolate_review_inputs, prove_repair_receipts,
    pr_control_directory, pr_ledger_transaction, pr_send_pending, read_pr_ledger, review_can_recheck_bindings,
    review_inputs_mutable, try_arm_pr, update_pr_owner,
)
from .publication_secrets import CommittedSecretRefused, GitBytes, SecretScanIncomplete, check_committed_secrets
from .safe_git import GIT_WITHOUT_AUTO_MAINTENANCE, SafeGitError, _git_credential_settings

if TYPE_CHECKING:
    from ..forge import PRRequiredChecks
    from .checkout import ExactPRCheckout, PREvidenceProjection
    from .compute import ComputeResult, LaunchHandle, PRRemediationCI, PreparedPRRemediation
    from .orchestrator import CommitPolicyCode
    from .safe_git import ControllerGitPublication

MAX_GENERATIONS = 3
_RETRYABLE_BATCH_REFUSALS = {
    "builder_preparation_failed", "builder_incomplete", "checkout_retire_failed", "commit_failed",
    "no_change", "evidence_tampered", "evidence_committed", "pr_body_committed", "unverified_merge", "gate_failed",
    "unverifiable_lineage",
}
_MEMBER_BINDING_REFUSALS = {"pr_head_rewritten", "base_rewritten", "foreign_principal"}
MAX_HEAD_RACES = 2
CI_PARK_SECONDS = 6 * 60 * 60
# GitHub applies update-branch asynchronously; observe the head for a bounded
# time, then leave the owner to a later generation to re-observe.
UPDATE_BRANCH_POLLS = 10
UPDATE_BRANCH_POLL_SECONDS = 3.0
# A send whose outcome is unknown is proven not to have landed only by the
# authoritative branch tip, read after the send has had this long to settle.
SEND_SETTLE_SECONDS = 300
# Leave time for session admission (a helper may take 120 seconds) and useful work.
MIN_CONTINUATION_SECONDS = 300
_SEQUENCE_STRIDE = 10
_OID = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_CONFLICT_MARKER = re.compile(r"^\+(?:<{7}|>{7}|={7})(?: |$)", re.MULTILINE)
_COMMENT_MARKER = "<!-- worklink-pr-remediation {owner} {sha} -->"
log = logging.getLogger(__name__)


class PRPublishDeferred(RuntimeError):
    """Proof is missing; the owner may be retried. Use only log-safe reason text."""


class _EffectRefused(PRPublishDeferred):
    """The provider refused this repair's own effect: retried, and charged to the budget."""


class _ReclaimUnavailable(PRPublishDeferred):
    """The worker executor could not hand the finished checkout back to the controller."""


class _BuilderCleanupPending(Exception):
    """The protected owner is waiting for the executor to release its builder session or checkout."""


class _BuilderCleanupCancelled(asyncio.CancelledError):
    """Cancellation carrying the session identity and whether release was verified."""

    def __init__(self, handle: LaunchHandle, *, quiescent: bool = False) -> None:
        super().__init__("builder cancelled")
        self.handle = handle
        self.quiescent = quiescent


class PRPublishRefused(RuntimeError):
    """A conclusive safety refusal; the owner settles without publication."""

    def __init__(self, code: str, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class _CommitRefused(PRPublishRefused):
    def __init__(self, code: CommitPolicyCode, file: str | None) -> None:
        super().__init__(code.value, code.describe(file), retryable=True)
        self.feedback = (code, file)


def _previous_commit_refusal(result: dict[str, Any]) -> _CommitRefused | None:
    if "commit_file" not in result:
        return None
    from .orchestrator import CommitPolicyCode

    try:
        code = CommitPolicyCode(result.get("refused"))
    except ValueError:
        return None
    return _CommitRefused(code, result["commit_file"])


def _stored_refusal(payload: Any) -> PRPublishRefused:
    if (not isinstance(payload, dict) or payload.keys() != {"code", "message", "retryable"}
            or not isinstance(payload["code"], str) or not payload["code"].strip()
            or not isinstance(payload["message"], str) or not payload["message"].strip()
            or type(payload["retryable"]) is not bool):
        raise PRControlError("invalid protected publication refusal")
    return PRPublishRefused(payload["code"], payload["message"], retryable=payload["retryable"])


def _continuation_refusal() -> PRPublishRefused:
    return PRPublishRefused("builder_incomplete", "the continuation did not finish with verified completion")


class _CheckoutRetireFailed(PRPublishRefused):
    def __init__(self, candidate_ref: str | None) -> None:
        message = "the builder checkout could not be retired"
        if candidate_ref is not None:
            message += f"; the unpublished candidate is retained at `{candidate_ref}`"
        super().__init__("checkout_retire_failed", message)
        self.result = {"refused": self.code}
        if candidate_ref is not None:
            self.result["candidate_ref"] = candidate_ref


class PRPublishProvider(Protocol):
    """Live, authenticated provider reads and writes; every miss returns None."""

    def live_pr(self, repo: str, number: int) -> dict[str, Any] | None: ...
    def ref_updater(self, repo: str, ref: str, before: str, after: str) -> str | None: ...
    def actor_trusted(self, repo: str, actor: str) -> bool | None: ...
    def push_target(self, order: Any, live: dict[str, Any], expected: str) -> tuple[Any, Any] | None: ...
    def ci_generation(self, repo: str, sha: str) -> Any: ...
    def required_checks(self, repo: str, base_ref: str) -> PRRequiredChecks | None: ...
    def handoff_attested(self, order: Any, sha: str) -> bool | None: ...
    def comments(self, repo: str, number: int) -> list[str] | None: ...
    def post_comment(self, repo: str, number: int, body: str) -> bool: ...
    def pr_body_is_unedited(self, repo: str, number: int, body: str) -> bool: ...
    def edit_pr_body(self, repo: str, number: int, body: str) -> bool: ...
    def base_tip(self, repo: str, base_ref: str) -> str | None: ...
    # The authoritative tip of the PR's head branch (Git refs), never the PR's possibly lagging head.
    def head_tip(self, repo: str, head_ref: str) -> str | None: ...
    # True: accepted; False: refused by the provider; None: unknown outcome.
    def update_branch(self, repo: str, number: int, expected_head: str) -> bool | None: ...


@dataclass
class PRPublishRuntime:
    home: Path
    provider: PRPublishProvider
    backend: Any
    # A return certifies cleanup, even when the builder did not report completion.
    builder: Callable[[PreparedPRRemediation], Awaitable[ComputeResult]]
    gate_compute: Any
    origin_url: str
    identity_repo: Path
    metadata_root: Path
    timeout_s: int = 3600
    clock: Callable[[], float] = time.time


def order_from_ledger(data: dict[str, Any]):
    """Rebuild a typed order from protected delivery data."""
    from .compute import (
        PRRemediationCI, PRRemediationCILimit, PRRemediationCIOverride, PRRemediationFailure,
        PRRemediationFeedback, PRRemediationHandoff, PRRemediationOrder, PRRemediationReview,
    )

    def build(kind: type, raw: Any) -> Any:
        if not isinstance(raw, dict):
            raise PRPublishDeferred("the admitted order is malformed")
        names = {item.name for item in fields(kind) if item.init}
        if not raw.keys() - {"kind"} <= names:
            raise PRPublishDeferred("the admitted order is malformed")
        return {key: raw[key] for key in names if key in raw}

    try:
        values = build(PRRemediationOrder, data)
        if data.get("kind") != "pr_remediation":
            raise PRPublishDeferred("the admitted order is not a PR remediation")
        values["reviews"] = tuple(PRRemediationReview(**build(PRRemediationReview, row)) for row in data["reviews"])
        values["feedback"] = tuple(
            PRRemediationFeedback(**build(PRRemediationFeedback, row)) for row in data.get("feedback", ())
        )
        cis = []
        for row in data["ci"]:
            item = build(PRRemediationCI, row)
            item["failure_diagnostics"] = tuple(
                PRRemediationFailure(**{**build(PRRemediationFailure, value),
                                        **{key: tuple(value[key]) for key in ("imported_modules", "inputs")}})
                for value in item.get("failure_diagnostics", ())
            )
            cis.append(PRRemediationCI(**item))
        values["ci"] = tuple(cis)
        values["suite_ids"] = tuple(data["suite_ids"])
        if data.get("handoff") is not None:
            values["handoff"] = PRRemediationHandoff(**build(PRRemediationHandoff, data["handoff"]))
        if data.get("ci_limit") is not None:
            limit = build(PRRemediationCILimit, data["ci_limit"])
            for key in ("imported_modules", "inputs", "matched_paths", "requested_edit_paths"):
                limit[key] = tuple(limit.get(key, ()))
            if limit.get("override") is not None:
                limit["override"] = PRRemediationCIOverride(**build(PRRemediationCIOverride, limit["override"]))
            for key in ("failure_job",):
                if limit.get(key) is not None:
                    limit[key] = tuple(limit[key])
            values["ci_limit"] = PRRemediationCILimit(**limit)
        return PRRemediationOrder(**values)
    except (TypeError, ValueError, KeyError) as exc:
        raise PRPublishDeferred("the admitted order could not be rebuilt") from exc


# -- Controller-owned Git ---------------------------------------------------------------------------------

# A local push starts receive-pack with its own config, so the sending Git
# process's overrides alone do not prevent maintenance in the receiving mirror.
_MIRROR_RECEIVE_PACK = f"--receive-pack={shlex.join((*GIT_WITHOUT_AUTO_MAINTENANCE, 'receive-pack'))}"
_MIRROR_GC_AUTO = 1024  # Approximate loose-object threshold used by Git's auto GC.
_MIRROR_MAINTENANCE_TIMEOUT = 600.0
_MIRROR_MAINTENANCE_COOLDOWN = 24 * 60 * 60


def _git(
    repo: Path, *args: str, check: bool = True, timeout: float = 600, mirror_lock_fd: int | None = None,
    setup_lock_fd: int | None = None, env: dict[str, str] | None = None,
    text: bool = True, input: bytes | None = None,
) -> subprocess.CompletedProcess:
    result = subprocess.run(
        [*GIT_WITHOUT_AUTO_MAINTENANCE, "-C", str(repo), "-c", "core.hooksPath=/dev/null", *args],
        capture_output=True, text=text, input=input, timeout=timeout,
        env={**(os.environ if env is None else env), "GIT_TERMINAL_PROMPT": "0"},
        # A helper (e.g. index-pack) can still be finishing after the Git
        # parent times out. It must retain the mirror lock until it exits.
        pass_fds=tuple(fd for fd in (mirror_lock_fd, setup_lock_fd) if fd is not None),
    )
    if check and result.returncode:
        raise PRPublishDeferred(f"controller git {args[0]} failed")
    return result


def mirror_path(home: Path, repo_slug: str) -> Path:
    digest = hashlib.sha256(repo_slug.lower().encode()).hexdigest()[:24]
    return home / ".mimir" / "cultivate" / "pr-mirror" / f"{digest}.git"


@contextlib.contextmanager
def _mirror_lock(mirror: Path, *, maintenance: bool = False) -> Iterator[int | None]:
    """Mirror users share a lock; maintenance takes it exclusively or skips."""
    try:
        fd = os.open(mirror.with_suffix(".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    except OSError as exc:
        if maintenance:
            raise
        raise PRPublishDeferred("the PR mirror use lock could not be opened") from exc
    try:
        if maintenance:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield None
                return
        else:
            fcntl.flock(fd, fcntl.LOCK_SH)
        yield fd
    finally:
        os.close(fd)


def _run_mirror_maintenance(mirror: Path, fd: int) -> int:
    # Ordinary Git commands use gc.auto=0. Give this explicit auto GC
    # its own threshold, and keep both maintenance and its GC in the foreground.
    with subprocess.Popen(
        ["git", "-C", str(mirror), "-c", "core.hooksPath=/dev/null", "-c", f"gc.auto={_MIRROR_GC_AUTO}",
         "-c", "maintenance.autoDetach=false", "-c", "gc.autoDetach=false",
         "maintenance", "run", "--auto", "--task=gc"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        process_group=0, pass_fds=(fd,),
    ) as process:
        try:
            return process.wait(timeout=_MIRROR_MAINTENANCE_TIMEOUT)
        except BaseException:
            # Let Git remove its lockfiles, then kill any remaining descendants.
            # Popen reaps the leader on exit before the caller cleans up.
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGTERM)
                time.sleep(0.5)
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)
            raise


def _clean_temporary_packs(mirror: Path) -> None:
    pack_dir = mirror / "objects" / "pack"
    for pattern in ("tmp_*", ".tmp-*"):
        for temporary_pack in pack_dir.glob(pattern):
            temporary_pack.unlink(missing_ok=True)


def _maintain_mirror(mirror: Path) -> None:
    try:
        with _mirror_lock(mirror, maintenance=True) as fd:
            if fd is None:
                return
            cooldown = mirror.with_suffix(".maintenance-paused")
            with contextlib.suppress(FileNotFoundError):
                age = time.time() - cooldown.stat().st_mtime
                if 0 <= age < _MIRROR_MAINTENANCE_COOLDOWN:
                    return
            # Any live Worklink maintenance still holds our lock. Git does
            # not reclaim its own maintenance.lock or all temporary packs after a crash.
            (mirror / "objects" / "maintenance.lock").unlink(missing_ok=True)
            _clean_temporary_packs(mirror)
            status = None
            failure = f"failed for {mirror.name}"
            try:
                status = _run_mirror_maintenance(mirror, fd)
                if status:
                    failure += f" (exit {status})"
            except subprocess.TimeoutExpired:
                failure = f"timed out for {mirror.name} ({_MIRROR_MAINTENANCE_TIMEOUT:.1f}s)"
            except OSError as exc:
                failure += f" ({type(exc).__name__})"
            finally:
                if status != 0:
                    log.warning("PR mirror maintenance %s; maintenance is paused for 24 hours", failure)
                    try:
                        cooldown.touch(mode=0o600)
                    finally:
                        _clean_temporary_packs(mirror)
            if status == 0:
                cooldown.unlink(missing_ok=True)
    except OSError as exc:
        log.warning("PR mirror maintenance failed for %s (%s)", mirror.name, type(exc).__name__)


def _mirror_git(mirror: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    with _mirror_lock(mirror) as fd:
        return _git(mirror, *args, check=check, mirror_lock_fd=fd)


def _is_ancestor(mirror: Path, older: str, newer: str) -> bool:
    return _mirror_git(mirror, "merge-base", "--is-ancestor", older, newer, check=False).returncode == 0


def _resolve(mirror: Path, oid: str) -> str:
    resolved = _mirror_git(mirror, "rev-parse", "--verify", "--end-of-options", f"{oid}^{{commit}}").stdout.strip()
    if resolved != oid:
        raise PRPublishDeferred("an object did not resolve to its exact commit")
    return resolved


def ensure_mirror(runtime: PRPublishRuntime, order: Any) -> Path:
    """A bare repository only the controller writes; the gate allocator's source."""
    path = mirror_path(runtime.home, order.repo_slug)
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(path.parent, 0o700)
        # Serialize initialization and config writes across PRs. Take the shared
        # use lock only once setup is our turn, so queued setup doesn't prevent maintenance.
        setup = os.open(path.with_suffix(".setup.lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(setup, fcntl.LOCK_EX)
            with _mirror_lock(path) as fd:
                if not (path / "HEAD").exists():
                    with tempfile.TemporaryDirectory(prefix=".mirror-", dir=path.parent) as scratch:
                        staging = Path(scratch) / "repo.git"
                        staging.mkdir(mode=0o700)
                        _git(staging, "init", "--quiet", "--bare", "--template=")
                        os.replace(staging, path)
                if path.is_symlink() or path.stat().st_uid != os.geteuid():
                    raise PRPublishRefused("mirror_not_controller_owned", "the PR mirror is not controller-owned")
                # Only setup writes this config, and any live writer still holds the setup lock.
                (path / "config.lock").unlink(missing_ok=True)
                _git(path, "config", "remote.origin.url", runtime.origin_url, mirror_lock_fd=fd, setup_lock_fd=setup)
                branch = order.head_ref.removeprefix("refs/heads/")
                for name in (branch, "worklink/pr-gate"):
                    _git(path, "config", f"branch.{name}.remote", "origin", mirror_lock_fd=fd, setup_lock_fd=setup)
                for key in ("user.name", "user.email"):
                    value = _git(runtime.identity_repo, "config", "--get", key, check=False,
                                 mirror_lock_fd=fd, setup_lock_fd=setup).stdout.strip()
                    if value:
                        _git(path, "config", key, value, mirror_lock_fd=fd, setup_lock_fd=setup)
        finally:
            os.close(setup)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise PRPublishDeferred(f"the PR mirror could not be set up ({type(exc).__name__})") from exc
    return path


def _fetch_mirror(mirror: Path, identity_repo: Path, refspec: str) -> None:
    """Use the current trusted checkout's helpers for this controller fetch only."""
    try:
        settings = _git_credential_settings(identity_repo, local_only=True)
        env = os.environ.copy()
        if settings:
            # Keep existing command-scope overrides later in the config order,
            # as they would be when Git reads these helpers from the checkout.
            count = int(env.get("GIT_CONFIG_COUNT") or "0")
            overrides = tuple(
                (env[f"GIT_CONFIG_KEY_{i}"], env[f"GIT_CONFIG_VALUE_{i}"]) for i in range(count)
            )
            env["GIT_CONFIG_COUNT"] = str(len(settings) + len(overrides))
            for index, (key, value) in enumerate((*settings, *overrides)):
                env[f"GIT_CONFIG_KEY_{index}"] = key
                env[f"GIT_CONFIG_VALUE_{index}"] = value
            # Git can trace a shell helper's command or its HTTP authentication.
            env.update(GIT_TRACE="0", GIT_TRACE_CURL="0", GIT_TRACE2="0", GIT_TRACE2_EVENT="0", GIT_TRACE2_PERF="0")
        with _mirror_lock(mirror) as fd:
            _git(mirror, "fetch", "--quiet", "--no-tags", "origin", refspec, env=env, mirror_lock_fd=fd)
    except (SafeGitError, OSError, subprocess.SubprocessError, KeyError, ValueError):
        raise PRPublishDeferred("controller git fetch failed") from None


def fetch_pr_head(mirror: Path, identity_repo: Path, number: int, expected: str) -> None:
    """Fetch the PR's provider ref and require the exact observed head."""
    ref = f"refs/worklink/pr/{number}/head"
    _fetch_mirror(mirror, identity_repo, f"+refs/pull/{number}/head:{ref}")
    if _mirror_git(mirror, "rev-parse", "--verify", ref).stdout.strip() != expected:
        raise PRPublishDeferred("the fetched PR head does not match the observed head")
    _resolve(mirror, expected)


def fetch_base(mirror: Path, identity_repo: Path, number: int, base_ref: str, expected: str) -> None:
    """Fetch the PR's base branch and require the order's exact verified tip."""
    ref = f"refs/worklink/pr/{number}/base"
    _fetch_mirror(mirror, identity_repo, f"+{base_ref}:{ref}")
    if _mirror_git(mirror, "rev-parse", "--verify", ref).stdout.strip() != expected:
        raise PRPublishDeferred("the fetched base does not match the verified base")
    _resolve(mirror, expected)


@contextlib.contextmanager
def owner_lock(home: Path, key: str) -> Iterator[bool]:
    """An exclusive, crash-released lock proving this process drives the owner."""
    directory = pr_control_directory(home) / "owners"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    name = hashlib.sha256(key.encode()).hexdigest()
    fd = os.open(directory / name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True
    finally:
        os.close(fd)


# -- Recovery and arming ----------------------------------------------------------------------------------


def _key_parts(key: str) -> tuple[str, int]:
    repo, number = key.rsplit("#", 1)
    return repo, int(number)


async def recover_orphaned_owners(runtime: PRPublishRuntime) -> list[str]:
    """Recover interrupted owners, from protected state only.

    A recorded send (a push or an update-branch) is resolved by ``_resolve_send``:
    - one that landed is finished from its protected record: one report with
      its evidence, the published head recorded, then CI;
    - one proven not to have landed readmits, without charging the budget;
    - one still unseen after its settle window is resent with the same
      compare-and-swap (``_resend``);
    - one still positively not applied at its deadline (``CI_PARK_SECONDS``
      after the first send) settles for re-triage, without charge;
    - anything inconclusive (or a report that cannot be confirmed yet) stays
      ``publishing`` and is observed again next cycle.
    A running owner never sent anything and readmits, without charge.
    A builder with unverified cleanup waits for release of its exact session,
    or of the checkout alone, before it can settle or readmit.
    """
    phases = {"running", "publishing", BUILDER_CLEANUP_UNVERIFIED}
    recovered = []
    for key, row in read_pr_ledger(runtime.home)["prs"].items():
        if row["owner_kind"] != "pr" or row["phase"] not in phases:
            continue
        with owner_lock(runtime.home, key) as held:
            if not held:
                continue  # A live generation still owns it.
            # An earlier "running" snapshot must not readmit a generation
            # that recorded an unverified cleanup before we acquired its lock.
            row = read_pr_ledger(runtime.home)["prs"].get(key)
            if row is None or row["owner_kind"] != "pr" or row["phase"] not in phases:
                continue
            cas = row.get("cas") or {}
            try:
                if row["phase"] == BUILDER_CLEANUP_UNVERIFIED:
                    if not await _recover_builder_cleanup(runtime, key, row):
                        continue
                elif row["phase"] == "publishing" and cas.get("expected"):
                    order = order_from_ledger(row["order"])
                    gen = _Generation(runtime, key, row, order, mirror_path(runtime.home, order.repo_slug))
                    if cas.get("stage") in {"rejected", "not_landed"} and "refusal" in cas:
                        if _recover_recorded_refusal(gen, cas):
                            recovered.append(key)
                        continue
                    outcome, cas = _resolve_send(gen, cas)
                    if outcome == "resend" and runtime.clock() >= cas["deadline"]:
                        # Positively still at the expected head at the deadline: GitHub dropped the
                        # request, or every resend was refused. Nothing blocks and nothing is charged:
                        # the batch splits or the standalone owner settles for re-triage.
                        message = "the send was not applied before its deadline"
                        if row["members"]:
                            # Record the proof before releasing the batch fence. A crash here
                            # must retry the split, not start another combined build.
                            _record_stage(gen, cas, "not_landed", refusal={
                                "code": "send_not_applied", "message": message, "retryable": False,
                            })
                        raise PRPublishRefused("send_not_applied", message)
                    if outcome == "resend":
                        try:
                            outcome, cas = _resend(gen, cas)
                        except PRPublishRefused:
                            if row["members"] or cas.get("priors"):
                                continue  # A failed resend check cannot resolve the sends still being observed.
                            raise
                    if outcome == "landed":
                        _finalize_publication(gen, cas)
                    elif outcome in {"not_landed", "rebase"}:
                        _readmit(runtime, key, row)  # Uncharged: neither is the repair's own failure.
                    else:
                        continue
                else:
                    _readmit(runtime, key, row)
            except PRPublishRefused as exc:
                _settle(gen, exc)
            except (PRControlError, PRPublishDeferred):
                continue
            recovered.append(key)
    return recovered


async def _recover_builder_cleanup(runtime: PRPublishRuntime, key: str, row: dict[str, Any]) -> bool:
    """Release the exact session or checkout before settling or allowing a fresh build."""
    from .checkout import ExactPRCheckout, PREvidenceProjection
    from .compute import LaunchHandle, OpenCodeDaemonComputeBackend
    from .publication_checkout import reclaim_for_publication
    from .session_diagnostics import SessionOperationError

    step = "saved record"
    try:
        pending = row["result"]["builder_cleanup"]
        record = pending["checkout"]
        checkout = ExactPRCheckout(**{
            **record, "path": Path(record["path"]), "repo": Path(record["repo"]),
            "boundary": tuple(tuple(identity) for identity in record["boundary"]),
        })
        step = "checkout identity"
        # With its session released, a checkout that is gone was retired and only
        # the executor's reply was lost. A session still needs its own release.
        retired = pending["handle"] is None and checkout.retired()
        if not retired:
            # Rebind only to the original allocation. Opening checks identity and
            # does not inspect or modify the builder's files.
            fd = checkout.open()
            step = "checkout reclaim"
            try:
                if pending["handle"] is None:
                    # Only the executor was missing: once it answers, the
                    # checkout can be retired.
                    reclaim_for_publication(fd)
            finally:
                os.close(fd)
        if pending["handle"] is not None:
            step = "session release"
            compute = OpenCodeDaemonComputeBackend(report_home=runtime.home)
            compute.bind_retained_checkout(checkout.path, issue_id=checkout.issue_id, attempt=checkout.attempt)
            handle = LaunchHandle(**pending["handle"])
            if handle.identifier == "admission":
                handle = await compute.recover_admission(handle.launch_generation)
            # Release either proves quiescence now or checks the executor's durable
            # retirement witness if the earlier release succeeded without replying.
            if handle is not None:
                await compute.cleanup(handle)
        refusal = None
        if "continuation_evidence" in pending:
            step = "evidence check"
            evidence = pending["continuation_evidence"]
            projection = PREvidenceProjection(checkout, **evidence) if evidence is not None else None
            try:
                _verify_builder_evidence(checkout, projection)
            except PRPublishRefused as exc:
                refusal = exc
            else:
                refusal = _continuation_refusal()
    except Exception as exc:
        # Only the checkout's own refusals are fixed text. Executor and session
        # errors can quote a builder's output, so they give no more than their type.
        reason = type(exc).__name__
        if step == "checkout identity":
            reason += ": " + " ".join(str(exc).split())[:300]
        elif isinstance(cause := exc.__cause__, SessionOperationError):
            reason += f": {cause.operation} {cause.error_type}"
            if cause.status is not None:
                reason += f", HTTP {cause.status}"
        log.warning("%s for %s during recovery at %s (%s)", BUILDER_CLEANUP_UNVERIFIED, key, step, reason)
        return False

    # Record the outcome before removing the checkout on which release depends.
    if refusal is not None and not pr_send_pending(row):
        order = order_from_ledger(row["order"])
        _settle(_Generation(runtime, key, row, order, mirror_path(runtime.home, order.repo_slug)), refusal)
    else:
        # When an earlier send still owns the publication fence, readmit with
        # the refusal to resolve that send without starting another builder.
        _readmit(runtime, key, row, refusal=refusal)
    if retired:
        return True
    try:
        checkout.retire()
    except (OSError, RuntimeError, ValueError) as exc:
        log.warning("Could not retire released PR builder checkout %s (%s)", checkout.path, type(exc).__name__)
    return True


def _readmit(
    runtime: PRPublishRuntime, key: str, row: dict, *, charge: bool = False, refusal: PRPublishRefused | None = None,
) -> None:
    """Return an owner to the shared FIFO; the next arm takes a new (fencing) generation.

    Only the repair's own failure spends the retry budget (``charge``); a
    provider outage or other system failure is simply retried on a later cycle.
    """
    repo, number = _key_parts(key)
    updates = {}
    if row["phase"] == BUILDER_CLEANUP_UNVERIFIED:
        result = {name: value for name, value in row["result"].items() if name != "builder_cleanup"}
        if refusal is not None:
            result["pending_refusal"] = {"code": refusal.code, "message": str(refusal), "retryable": refusal.retryable}
        updates["result"] = result or None
    update_pr_owner(runtime.home, repo, number, owner_id=row["owner_id"],
                    generation=row["launch_generation"], phase="queued", charge=charge, **updates)


def arm_next_pr(runtime: PRPublishRuntime, *, claims: Any, cap: int,
                 controller_identity: dict[str, Any], skip_prs: Iterable[str] = ()) -> tuple[str, dict[str, Any]] | None:
    """Take the next PR owner only through the shared arbiter and slot count."""
    from .pr_ownership import next_ready_owner

    with pr_ledger_transaction(runtime.home) as state:
        selected = next_ready_owner(state, skip_prs=skip_prs)
    if selected is None or selected[0] != "pr":
        return None
    repo, number = _key_parts(selected[1])
    row = state["prs"][selected[1]]
    proofs = {}
    if review_inputs_mutable(row):
        orders_by_head = {}
        for delivery_id in (*row["members"], *row["attachments"]):
            order = state["deliveries"][delivery_id]["order"]
            if order.get("feedback"):
                orders_by_head.setdefault(order["head_oid"], []).append(order)
        mirror = mirror_path(runtime.home, repo)
        for head, orders in orders_by_head.items():
            proofs[head] = _prove_receipts(state, repo, number, head, orders, mirror)
    row = try_arm_pr(runtime.home, repo, number, claims=claims, cap=cap, controller_identity=controller_identity,
                     skip_prs=skip_prs, receipt_proofs=proofs)
    return (selected[1], row) if row is not None else None


# -- One generation ---------------------------------------------------------------------------------------


@dataclass
class _Generation:
    runtime: PRPublishRuntime
    key: str
    row: dict[str, Any]
    order: Any
    mirror: Path
    sequence: int = 0
    merges: int = 0
    candidate_ref: str | None = None
    # Earlier sends of this owner that may still land (superseded when the
    # base moved before a resend). Each is recognized as ours if it lands.
    priors: list[dict[str, Any]] = field(default_factory=list)
    omitted_excerpts: set[tuple[str, int]] | None = None
    covered_excerpts: set[tuple[str, int]] = field(default_factory=set)
    covered_feedback: set[tuple[str, int, str]] = field(default_factory=set)
    pr_body_section: str | None = None

    @property
    def repo(self) -> str:
        return self.order.repo_slug

    @property
    def number(self) -> int:
        return self.order.pr_number

    @property
    def owner_id(self) -> str:
        return self.row["owner_id"]

    @property
    def owner_digest(self) -> str:
        # Delivery IDs are unique across orders but need not be valid Git ref components.
        return hashlib.sha256(self.owner_id.encode()).hexdigest()

    @property
    def generation(self) -> int:
        return self.row["launch_generation"]

    def next_sequence(self) -> int:
        self.sequence += 1
        if self.sequence >= _SEQUENCE_STRIDE:
            raise PRPublishDeferred("the generation exhausted its checkout sequences")
        return self.generation * _SEQUENCE_STRIDE + self.sequence

    def _review_handoff_proofs(self, head: str, snapshot: dict[str, Any]) -> RepairReceiptProofs:
        deliveries = snapshot["deliveries"]
        now = int(time.time())
        attached_orders = (
            deliveries[delivery_id]["order"] for delivery_id in snapshot["prs"][self.key]["attachments"]
            if deliveries[delivery_id]["expires"] > now
        )
        return _prove_receipts(snapshot, self.repo, self.number, head, attached_orders, self.mirror)

    def update(self, phase: str, **updates: Any) -> bool:
        return update_pr_owner(self.runtime.home, self.repo, self.number, owner_id=self.owner_id,
                               generation=self.generation, phase=phase, **updates)


def _live(gen: _Generation) -> dict[str, Any]:
    live = gen.runtime.provider.live_pr(gen.repo, gen.number)
    if not isinstance(live, dict) or not isinstance(live.get("head_oid"), str) or not _OID.fullmatch(live["head_oid"]):
        raise PRPublishDeferred("the live PR could not be observed")
    if live.get("state") != "open":
        raise PRPublishRefused("pr_closed", "the PR is no longer open")
    if (str(live.get("head_repo", "")).lower(), live.get("head_ref")) != (gen.order.head_repo.lower(), gen.order.head_ref):
        raise PRPublishRefused("pr_branch_changed", "the PR no longer targets the admitted head branch")
    return live


def _trusted_move(gen: _Generation, old: str, new: str, *, fetched: bool = False) -> None:
    """Accept a moved head only with ancestry and an authenticated trusted updater."""
    contains = _contains(gen, new, old, fetched=fetched)
    if contains is None:
        raise PRPublishDeferred("the PR head ancestry could not be verified")
    if not contains:
        raise PRPublishRefused("pr_head_rewritten", "the PR head was rewritten; refusing to merge it")
    # The provider returns every actor on the authenticated activity chain
    # from the old head to the new one; each must be independently trusted.
    actors = gen.runtime.provider.ref_updater(gen.order.head_repo, gen.order.head_ref, old, new)
    actors = (actors,) if isinstance(actors, str) else tuple(actors or ())
    if not actors or not all(isinstance(actor, str) and actor for actor in actors):
        raise PRPublishDeferred("the PR head update has no authenticated activity")
    verdicts = [gen.runtime.provider.actor_trusted(gen.repo, actor) for actor in actors]
    if False in verdicts:
        raise PRPublishRefused("foreign_principal", "an untrusted principal moved the PR head")
    if any(verdict is not True for verdict in verdicts):
        raise PRPublishDeferred("the PR head updater's trust could not be verified")


def _head_tip(runtime: PRPublishRuntime, order: Any) -> str | None:
    tip = runtime.provider.head_tip(order.head_repo, order.head_ref)
    return tip if isinstance(tip, str) and _OID.fullmatch(tip) else None


def _current_head(gen: _Generation, known: str, *, for_review_start: bool = False) -> tuple[dict[str, Any], bool]:
    """The live PR, and whether a read lagging behind ``known`` was corrected by the branch tip.

    The PR's head (and its pull ref) can trail a push. A lagging read of an
    older head never stands in for the branch: when the branch tip is
    ``known``, the PR is at ``known``. A fresh review build waits if the
    readable branch tip and PR disagree and this correction does not apply.
    """
    live = _live(gen)
    if gen.row["members"] and live.get("base_ref") != gen.order.base_ref:
        raise PRPublishRefused("base_branch_changed", "the PR no longer targets the admitted base branch")
    tip = _head_tip(gen.runtime, gen.order) if for_review_start or live["head_oid"] != known else None
    if live["head_oid"] != known and tip == known:
        return {**live, "head_oid": known}, True
    if for_review_start and tip not in (None, live["head_oid"]):
        raise PRPublishDeferred("the PR read has not caught up with its head branch")
    return live, False


def _have_head(gen: _Generation, head: str, *, lagged: bool) -> None:
    """The exact head in the mirror: fetched from a PR ref that matches it, or, when the
    PR read lags behind the branch tip, the owner's own earlier head already in the mirror."""
    if lagged:
        _resolve(gen.mirror, head)
    else:
        fetch_pr_head(gen.mirror, gen.runtime.identity_repo, gen.number, head)


def _contains(gen: _Generation, head: str, oid: str, *, fetched: bool = False) -> bool | None:
    """Whether ``head`` contains ``oid``; None when the ancestry cannot be proven yet."""
    try:
        if not fetched:
            fetch_pr_head(gen.mirror, gen.runtime.identity_repo, gen.number, head)
        result = _mirror_git(gen.mirror, "merge-base", "--is-ancestor", oid, head, check=False)
        if result.returncode == 128:
            # The exact head brings its history. A missing candidate cannot
            # be in it, even if the controller mirror was rebuilt.
            candidate = _mirror_git(gen.mirror, "cat-file", "-e", oid, check=False)
            if candidate.returncode == 1 and not candidate.stderr:
                return False
    except (PRPublishDeferred, OSError, subprocess.SubprocessError):
        return None
    return {0: True, 1: False}.get(result.returncode)


def _observed_pr_head(live: dict[str, Any] | None) -> str | None:
    head = live.get("head_oid") if isinstance(live, dict) else None
    return head if isinstance(head, str) and _OID.fullmatch(head) else None


class _SendPending(Exception):
    """A send whose effect is acknowledged-but-unrecorded or unknown: the owner stays publishing."""


def _record_send(gen: _Generation, fields: dict[str, Any]) -> dict[str, Any]:
    """Durable send intent, written before the last check and the send itself.

    ``deadline`` (the CI park's ``CI_PARK_SECONDS``, from this first send;
    resends never extend it) bounds how long a send that is positively not
    applied can hold the owner.
    """
    now = int(gen.runtime.clock())
    cas = {**fields, "generation": gen.generation, "stage": "sending", "sent_at": now,
           "deadline": now + CI_PARK_SECONDS}
    if gen.priors:
        cas["priors"] = gen.priors  # Still observed: any of them may land.
    gen.update("publishing", cas=cas)
    return cas


def _record_stage(gen: _Generation, cas: dict[str, Any], stage: str, **fields: Any) -> dict[str, Any]:
    cas = {**cas, **fields, "stage": stage}
    gen.update("publishing", cas=cas)
    return cas


def _last_check(gen: _Generation, cas: dict[str, Any], check: Callable[[], None]) -> None:
    """The final check, immediately before the send; a refusal withdraws the unsent record."""
    try:
        check()
    except Exception:
        _record_stage(gen, cas, "withdrawn")
        raise


def _final_base_check(gen: _Generation, base: str | None) -> None:
    """The base the candidate was gated with is still the live base: the last read before a push."""
    if gen.order.base_update is not None:
        _require_base(gen)  # A base-update order settles a moved base for re-derivation (D6).
        return
    tip = gen.runtime.provider.base_tip(gen.repo, gen.order.base_ref)
    if not isinstance(tip, str) or not _OID.fullmatch(tip):
        raise PRPublishDeferred("the live base tip could not be observed")
    if tip != base:
        raise _BaseRace(tip)  # PR repair merges it and re-gates (#2414).


def _destination(
    gen: _Generation, live: dict[str, Any], expected: str, *, for_resend: bool = False,
) -> tuple[Any, Any] | None:
    """The verified push destination of the admitted PR branch at ``expected``; None when unverifiable."""
    from .safe_git import ExistingPRPushRefusal

    try:
        target = gen.runtime.provider.push_target(gen.order, live, expected)
    except ExistingPRPushRefusal as exc:
        if for_resend:
            return None  # A fresh denial cannot resolve an earlier send.
        raise PRPublishRefused(exc.code.value, str(exc)) from exc
    if target is not None and (target[0].head_ref != gen.order.head_ref or target[0].expected_oid != expected):
        raise PRPublishRefused("destination_mismatch", "the verified destination is not the admitted PR branch")
    return target


def _require_base(gen: _Generation) -> None:
    """The live base tip must still be the order's verified ``base_oid``.

    A moved base is never merged stale: the owner settles, and the poller's
    bounded mergeability triage binds a new order to the new tip.
    """
    tip = gen.runtime.provider.base_tip(gen.repo, gen.order.base_ref)
    if not isinstance(tip, str) or not _OID.fullmatch(tip):
        raise PRPublishDeferred("the live base tip could not be observed")
    if tip != gen.order.base_oid:
        raise PRPublishRefused("base_moved", "the base branch moved after the order was verified")


def _fetched_base_tip(gen: _Generation) -> str:
    tip = gen.runtime.provider.base_tip(gen.repo, gen.order.base_ref)
    if not isinstance(tip, str) or not _OID.fullmatch(tip):
        raise PRPublishDeferred("the live base tip could not be observed")
    fetch_base(gen.mirror, gen.runtime.identity_repo, gen.number, gen.order.base_ref, tip)
    return tip


def _verified_base_tip(gen: _Generation, verified: str) -> str:
    """PR repair's live base (#2414): the exact base-ref tip, descending from ``verified``.

    The tip is read from the provider's exact base ref of the PR repository and
    fetched into the mirror as observed. Base history that no longer descends
    from the last verified tip (rewritten or force-moved) is never merged.
    """
    tip = _fetched_base_tip(gen)
    if not _is_ancestor(gen.mirror, verified, tip):
        raise PRPublishRefused("base_rewritten", "the base branch no longer descends from its verified tip")
    return tip


def _verified_update(gen: _Generation, expected: str, head: str) -> str:
    """A base update is proven only by the observed head: trusted descent that contains base_oid."""
    _trusted_move(gen, expected, head)
    if not _is_ancestor(gen.mirror, gen.order.base_oid, head):
        raise PRPublishRefused("pr_head_moved", "the PR head moved without the verified base")
    return head


async def _update_branch(gen: _Generation, trusted_head: str) -> dict[str, Any]:
    """Bring a clean PR up to date with GitHub's update-branch, pinned to the exact head.

    Returns the protected record of the observed update. The controller, never
    a builder or the triage turn, makes the call. The record is written before
    the last base check and the call. A refused call leaves the PR unchanged
    and the owner retryable. An accepted or unknown call that is not observed
    yet stays ``publishing``: orphan recovery resolves it from the authoritative
    branch, and it is never readmitted to request again.
    """
    runtime, order = gen.runtime, gen.order
    live, lagged = _current_head(gen, trusted_head)
    head = live["head_oid"]
    if head != trusted_head:
        # A later generation recognizes an update that landed by the same proof.
        published = _verified_update(gen, trusted_head, head)
        return _record_stage(gen, {"kind": "update_branch", "expected": trusted_head, "base": order.base_oid,
                                   "generation": gen.generation, "sent_at": int(runtime.clock())},
                             "acknowledged", published=published)
    _have_head(gen, head, lagged=lagged)
    if _is_ancestor(gen.mirror, order.base_oid, head):
        raise PRPublishRefused("no_change", "the PR already contains the verified base")
    attested = runtime.provider.handoff_attested(order, head)
    if attested is False:
        raise PRPublishRefused("ownership_changed", "the PR is no longer attested to its recorded owner")
    if attested is not True:
        raise PRPublishDeferred("the PR ownership attestation could not be verified")
    if _destination(gen, live, head) is None:
        raise PRPublishDeferred("the PR push destination could not be verified")
    cas = _record_send(gen, {"kind": "update_branch", "expected": head, "base": order.base_oid})
    _last_check(gen, cas, lambda: _require_base(gen))
    accepted = runtime.provider.update_branch(gen.repo, gen.number, head)
    if accepted is True:
        cas = _record_stage(gen, cas, "sending", accepted=True)  # Queued at GitHub: never requested again.
    observed = None
    for attempt in range(UPDATE_BRANCH_POLLS if accepted is not False else 1):
        if attempt:
            await asyncio.sleep(UPDATE_BRANCH_POLL_SECONDS)
        current = runtime.provider.live_pr(gen.repo, gen.number)
        observed = current.get("head_oid") if isinstance(current, dict) else None
        if observed not in (None, head):
            break
    if observed is None or observed == head:
        if accepted is False:
            _record_stage(gen, cas, "rejected")
            raise _EffectRefused("the provider refused the branch update")
        raise _SendPending("the branch update is not observed yet")
    try:
        published = _verified_update(gen, head, observed)
    except PRPublishDeferred as exc:
        if accepted is False:
            raise
        raise _SendPending("the branch update is not proven yet") from exc
    return _record_stage(gen, cas, "acknowledged", published=published)


def _capture_publication(gen: _Generation, checkout: ExactPRCheckout) -> ControllerGitPublication:
    from .safe_git import ControllerGitPublication

    fd = checkout.open()
    try:
        with _mirror_lock(gen.mirror) as lock_fd:
            return ControllerGitPublication.capture(
                fd, gen.mirror, checkout.branch, gen.runtime.metadata_root, mirror_lock_fd=lock_fd,
            )
    finally:
        os.close(fd)


def _review_ci_for_start(gen: _Generation, start: str) -> tuple[tuple[PRRemediationCI, ...], int]:
    sources = gen.row.get("review_orders")
    evidence = gen.order.ci if not sources else (
        item for source in sources.values() for item in order_from_ledger(source).ci
    )
    availability = {"unavailable": 0, "reference_only": 1, "available": 2}

    def completeness(item: PRRemediationCI) -> tuple[int, bool, int]:
        return availability[item.availability], not item.truncated, len(item.log_text or item.excerpt)

    applicable, omitted = {}, set()
    for item in evidence:
        key = (item.head_oid, item.run_id, item.job_id)
        if item.head_oid != start:
            omitted.add(key)
        elif key not in applicable or completeness(item) > completeness(applicable[key]):
            applicable[key] = item
    return tuple(applicable.values()), len(omitted)


async def _build(
    gen: _Generation, start: str, *, merge_oid: str | None = None, base_oid: str | None = None,
    base_tip: str | None = None,
) -> str:
    """Build and capture one candidate; a clean early exit can continue on the same checkout.

    ``base_oid`` (a conflicting-base order) is fetched into the checkout, the
    builder is told to merge it unless ``start`` already contains it, and the
    candidate must contain it, as for a moved head. ``base_tip`` is PR repair's
    verified live base when it does not merge cleanly into ``start``: the
    builder resolves that merge first, and the candidate must contain it.
    """
    from .backends.base import SessionAdmissionCancelled, SessionAdmissionError
    from .checkout import PR_REMEDIATION_EVIDENCE_DIR, create_pr_remediation_checkout
    from .compute import (
        ComputeCleanupError, ComputeLaunchError, LaunchHandle, cleanup_pr_remediation_evidence,
        continue_pr_remediation_leaf, pr_remediation_small_caps, prepare_pr_remediation_leaf,
    )
    from .lease_wait import BuilderDeadlineExceeded
    from .orchestrator import _PR_BODY_SECTION_FILE

    runtime = gen.runtime
    sequence = gen.next_sequence()
    parents = tuple(dict.fromkeys(oid for oid in (start, merge_oid, base_oid, base_tip) if oid))
    merge_base = base_oid is not None and not _is_ancestor(gen.mirror, base_oid, start)
    checkout = None
    safe_to_retire = True  # No builder admitted yet.
    unavailable = False
    cancelled = False
    evidence_refused = False
    try:
        # Rebind the frozen CI edit limit to this exact start. Keep the
        # reviewed request intact; commit feedback is separate from it.
        previous_refusal = _previous_commit_refusal(gen.row["result"] or {})
        limit = gen.order.ci_limit
        ci = gen.order.ci
        review_ci, omitted_ci = None, 0
        if (gen.row["order"].get("feedback") or gen.order.reviews) and limit is None and gen.order.base_update is None:
            review_ci, omitted_ci = _review_ci_for_start(gen, start)
            ci = ()
        order = replace(gen.order, head_oid=start, ci=ci,
                        ci_limit=replace(limit, head_oid=start) if limit is not None else None)
        try:
            with _mirror_lock(gen.mirror) as fd:
                checkout = create_pr_remediation_checkout(
                    gen.mirror, repo_slug=gen.repo, pr_number=gen.number, launch_sequence=sequence,
                    reviewed_head=start, head_ref=gen.order.head_ref, identity_repo=gen.mirror,
                    extra_oids=tuple(oid for oid in (merge_oid, base_oid, base_tip) if oid), owner_id=gen.owner_id,
                    mirror_lock_fd=fd,
                )
            prepared = prepare_pr_remediation_leaf(
                order, checkout, backend=runtime.backend, home=runtime.home,
                timeout_s=runtime.timeout_s, merge_oid=merge_oid, merge_base=merge_base, base_tip=base_tip,
                admitted_head=gen.order.head_oid, combined_request=gen.row.get("combined_request"),
                review_ci=review_ci, omitted_ci=omitted_ci,
                commit_feedback=previous_refusal.feedback if previous_refusal is not None else None,
            )
        except PRPublishDeferred:
            raise
        except Exception as exc:
            # A preparation error is local to this order. Details can contain
            # controller configuration; report only the exception class.
            log.warning("PR remediation preparation failed for %s (%s)", gen.key, type(exc).__name__)
            raise PRPublishRefused("builder_preparation_failed", "the builder could not be prepared") from exc

        complete = False
        for turn in range(2):
            if turn:
                # The first session is released. Deliver a pending cancellation
                # before admitting another session on the same allocation.
                await asyncio.sleep(0)
                prepared = continue_pr_remediation_leaf(prepared, result, timeout_s=remaining)
            failed_continuation = prepared if prepared.continuation else None
            safe_to_retire = False
            try:
                result = await runtime.builder(prepared)
            except (
                ComputeCleanupError, _BuilderCleanupCancelled, SessionAdmissionError,
                SessionAdmissionCancelled, ComputeLaunchError, BuilderDeadlineExceeded,
            ) as exc:
                safe_to_retire = getattr(exc, "quiescent", False)
                handle = getattr(exc, "handle", None)
                if (handle is None and isinstance(exc, (SessionAdmissionError, SessionAdmissionCancelled))
                        and exc.uncertain and exc.launch_generation is not None):
                    handle = LaunchHandle("opencode_daemon", "admission", launch_generation=exc.launch_generation)
                if handle is not None and not safe_to_retire:
                    reason = exc if isinstance(exc, ComputeCleanupError) else type(exc).__name__
                    # A cancellation (a restart, for example) isn't the repair's own
                    # failure: after the release it is readmitted, not refused.
                    _retain_checkout(gen, checkout, asdict(handle), reason, failed_continuation=(
                        None if isinstance(exc, asyncio.CancelledError) else failed_continuation
                    ))
                    if isinstance(exc, asyncio.CancelledError):
                        raise
                    raise _BuilderCleanupPending from exc
                if isinstance(exc, asyncio.CancelledError):
                    raise
                if turn or safe_to_retire:
                    _verify_builder_evidence(checkout, prepared.projection)
                if not turn:
                    raise
                # The first builder ended early, so this repair ends as it would
                # without a continuation. Without proof that no session runs,
                # leave the checkout on disk.
                log.warning("PR remediation continuation failed for %s (%s)", gen.key, type(exc).__name__)
                raise _continuation_refusal() from exc
            safe_to_retire = True
            _verify_builder_evidence(checkout, prepared.projection)
            raw = await runtime.backend.interpret(prepared.work_order, result)
            outcome = result.session_outcome
            if (raw.backend_status != "success" or raw.exit_code != 0
                    or (outcome is not None and outcome.cancellation_state != "none")):
                break
            if raw.builder_complete:
                complete = True
                break
            if not turn:
                active_s = max(0, result.run_duration_s - result.lease_extension_s)
                remaining = math.floor(prepared.spec.timeout_s - active_s)
                if remaining >= MIN_CONTINUATION_SECONDS:
                    continue
            # Only the last normal exit can use the narrow cap exception. Its
            # job service record includes any still-valid caps carried forward.
            if order.base_update is None and raw.pending_capped_step_ids:
                request = prepared.spec.session_request
                assert request is not None
                complete = set(raw.pending_capped_step_ids) <= pr_remediation_small_caps(request, result).keys()
                if complete:
                    log.info("PR remediation %s deferred capped configured steps %s to hosted CI",
                             gen.key, raw.pending_capped_step_ids)
            break
        if not complete:
            raise PRPublishRefused("builder_incomplete", "the builder did not report completion")
        try:
            cleanup_pr_remediation_evidence(checkout, prepared.projection)
        except RuntimeError as exc:
            raise PRPublishRefused("evidence_tampered", "the builder altered the projected evidence") from exc
        with _capture_publication(gen, checkout) as publication:
            section = _commit_builder_changes(
                gen, checkout.path, publication, prepared.spec.backend_config.get("model"),
                merge_parents=parents if len(parents) > 1 else (),
            )
            if section is not None and gen.order.base_update is None:
                gen.pr_body_section = section
            candidate = publication.run("rev-parse", "--verify", "HEAD^{commit}", check=True).stdout.strip()
            if not _OID.fullmatch(candidate):
                raise PRPublishDeferred("the builder candidate is not an exact commit")
            summary_history = publication.run(
                "log", "--full-history", "-m", "--format=%H", f"{start}..{candidate}", "--",
                _PR_BODY_SECTION_FILE,
            )
            if summary_history.returncode != 0:
                raise PRPublishDeferred("the candidate's PR summary history could not be verified")
            if summary_history.stdout:
                raise PRPublishRefused("pr_body_committed", "the candidate commits the reserved PR summary file")
            _check_publication_secrets(
                gen, lambda *args, input=None: publication.run(*args, text=False, input=input),
                candidate, parents,
            )
            target = f"refs/worklink/pr/{gen.number}/candidate-{gen.owner_digest}-{sequence}"
            # An empty expected value makes the push create-only, even for a fast-forward.
            with _mirror_lock(gen.mirror) as fd:
                pushed = publication.run("push", "--quiet", "--no-verify", _MIRROR_RECEIVE_PACK,
                                         f"--force-with-lease={target}:",
                                         str(gen.mirror), f"{candidate}:{target}", mirror_lock_fd=fd)
            if pushed.returncode != 0:
                raise PRPublishDeferred("controller git push failed while retaining the builder candidate")
            gen.candidate_ref = target
    except _ReclaimUnavailable:
        unavailable = True
        raise
    except asyncio.CancelledError:
        cancelled = True
        raise
    except PRPublishRefused as exc:
        evidence_refused = exc.code == "evidence_tampered"
        raise
    finally:
        if checkout is not None and safe_to_retire:
            try:
                checkout.retire()
            except Exception as exc:
                if evidence_refused:
                    log.warning("Could not retire released PR builder checkout %s (%s)",
                                checkout.path, type(exc).__name__)
                elif unavailable or cancelled:
                    # Removing the builder's directories can need the same
                    # executor. Its outage must not settle the repair.
                    _retain_checkout(gen, checkout, None, type(exc).__name__)
                    if not cancelled:
                        raise _BuilderCleanupPending from exc
                else:
                    refusal = _CheckoutRetireFailed(gen.candidate_ref)
                    log.warning("PR remediation %s for %s: %s (%s)",
                                refusal.code, gen.key, refusal, type(exc).__name__)
                    raise refusal from exc
    _resolve(gen.mirror, candidate)
    # A description can settle a review, but cannot fix CI for either a CI order
    # or a generation repairing this owner's own published head.
    description_only = (gen.pr_body_section is not None and gen.order.ci_limit is None
                        and not (gen.row["result"] or {}).get("published"))
    if candidate == start and not description_only:
        raise PRPublishRefused("no_change", "the builder made no change")
    if _mirror_git(gen.mirror, "ls-tree", "-r", "--name-only", candidate, "--", PR_REMEDIATION_EVIDENCE_DIR).stdout:
        raise PRPublishRefused("evidence_committed", "the candidate commits the reserved evidence directory")
    for parent in parents:
        if not _is_ancestor(gen.mirror, parent, candidate):
            raise PRPublishRefused("unverified_merge", "the candidate does not contain its required parent")
    # Markers a merge leaves are new relative to the start head. Diffing from
    # the base would also show the PR's own lines and could flag legitimate
    # marker-like text it adds.
    for parent in filter(None, (start, merge_oid)):
        _no_conflict_markers(gen.mirror, parent, candidate)
    # A conflict builder starts from the earlier candidate, so either brief
    # can supply an excerpt. Preserve that coverage if the send must resume.
    omitted = gen.covered_excerpts.union(prepared.omitted_excerpts)
    if gen.omitted_excerpts is None:
        gen.omitted_excerpts = omitted
    else:
        gen.omitted_excerpts.intersection_update(omitted)
    return candidate


def _verify_builder_evidence(checkout: ExactPRCheckout, projection: PREvidenceProjection | None) -> None:
    from .compute import verify_pr_remediation_evidence

    try:
        verify_pr_remediation_evidence(checkout, projection)
    except (OSError, RuntimeError, ValueError) as exc:
        raise PRPublishRefused("evidence_tampered", "the builder altered the projected evidence") from exc


def _retain_checkout(
    gen: _Generation, checkout: ExactPRCheckout, handle: dict | None, reason: object, *,
    failed_continuation: PreparedPRRemediation | None = None,
) -> None:
    """Record the exact checkout, and its unreleased session if any, for ``_recover_builder_cleanup``."""
    pending = {
        "checkout": {**asdict(checkout), "path": str(checkout.path), "repo": str(checkout.repo)},
        "handle": handle,
    }
    if failed_continuation is not None:
        projection = failed_continuation.projection
        pending["continuation_evidence"] = (
            {"device": projection.device, "inode": projection.inode, "seal": projection.seal}
            if projection is not None else None
        )
    log.warning("%s for %s; retained checkout %s: %s",
                BUILDER_CLEANUP_UNVERIFIED, gen.key, checkout.path, reason)
    gen.update(BUILDER_CLEANUP_UNVERIFIED, result={**(gen.row["result"] or {}), "builder_cleanup": pending})


def _commit_builder_changes(
    gen: _Generation, path: Path, publication: ControllerGitPublication, model: object,
    *, merge_parents: tuple[str, ...],
) -> str | None:
    """Commit the changes the builder left uncommitted, as the ordinary leaf path does.

    The builder is asked for a patch, not for a commit. Only commits reach the
    candidate, so an uncommitted repair would otherwise be dropped with the
    checkout. The shared commit step also scans the staged content for secrets.
    """
    from .backends.registry import WorklinkConfig
    from .checkout import PR_REMEDIATION_EVIDENCE_DIR
    from .orchestrator import (
        _COMMIT_SUBJECT_FILE, _PR_BODY_SECTION_FILE, CommitPolicyRefused, WorklinkError, _commit_checkout_changes,
        _ensure_clean_checkout, _gate_checkout_snapshot, _log_event, _publication_attribution,
        _read_pr_body_section,
    )

    try:
        failed = publication.reclaim_checkout()
    except (OSError, RuntimeError, ValueError) as exc:
        # The worker executor did not answer: a system failure, not the repair's.
        raise _ReclaimUnavailable("the builder checkout could not be reclaimed") from exc
    try:
        if failed:
            raise WorklinkError("checkout reclaim failed")
        section = None
        try:
            section = _read_pr_body_section(path)
        except OSError as exc:
            with contextlib.suppress(Exception):
                _log_event("worklink_pr_body_update", repo=gen.repo, pr_number=gen.number,
                           operation="repair_summary", outcome="failed", reason=type(exc).__name__)
        dirty = _gate_checkout_snapshot(path, runner=subprocess.run, publication=publication, protected=()).dirty
        # Never commit a change to the reserved evidence: deleting it here would
        # hide evidence the builder committed from the check on the candidate.
        reserved = {_COMMIT_SUBJECT_FILE, _PR_BODY_SECTION_FILE, PR_REMEDIATION_EVIDENCE_DIR}
        excluded = {name for name in dirty if name.split("/", 1)[0] in reserved}
        if not dirty - excluded:
            return section
        config = WorklinkConfig.load(gen.runtime.home / "worklink.yaml")
        _commit_checkout_changes(
            path, None, runner=subprocess.run, publication=publication, paths=dirty, excluded=excluded,
            max_new_untracked_files=config.defaults.max_new_untracked_files,
            subject=f"Repair PR #{gen.number}",
            attribution=_publication_attribution(config.publication, gen.runtime.backend.name, model),
            reclaimed=True,  # A second executor call here would have its own outage to handle.
            merge_parents=merge_parents,
        )
        _ensure_clean_checkout(path, runner=subprocess.run, publication=publication, excluded=excluded)
        return section
    except CommitPolicyRefused as exc:
        refusal = _CommitRefused(exc.code, exc.file)
        log.warning("PR remediation commit refused for %s: %s", gen.key, refusal)
        raise refusal from None
    except SecretScanIncomplete as exc:
        raise PRPublishDeferred(str(exc)) from None
    except (OSError, subprocess.SubprocessError):
        raise PRPublishDeferred("controller git could not complete the commit step") from None
    except (WorklinkError, SafeGitError) as exc:
        # Git output can contain worker-controlled paths and content.
        log.warning("PR remediation commit failed for %s (%s)", gen.key, type(exc).__name__)
        raise PRPublishRefused("commit_failed", "the builder's changes could not be committed") from None


def _check_publication_secrets(gen: _Generation, git: GitBytes, candidate: str, parents: tuple[str, ...]) -> None:
    from .orchestrator import CommitPolicyCode

    try:
        check_committed_secrets(git, candidate, parents)
    except CommittedSecretRefused as exc:
        code = {
            "content": CommitPolicyCode.SECRET,
            "message": CommitPolicyCode.SECRET_MESSAGE,
            "name": CommitPolicyCode.SECRET_NAME,
        }[exc.kind]
        refusal = _CommitRefused(code, exc.file)
        log.warning("PR remediation commit refused for %s: %s", gen.key, refusal)
        raise refusal from None
    except SecretScanIncomplete as exc:
        raise PRPublishDeferred(str(exc)) from None


def _no_conflict_markers(mirror: Path, base: str, candidate: str) -> None:
    diff = _mirror_git(mirror, "diff", "--no-ext-diff", "--no-color", "--unified=0", base, candidate).stdout
    if _CONFLICT_MARKER.search(diff):
        raise PRPublishRefused("unverified_merge", "the candidate adds unresolved conflict markers")


def _controller_merge(gen: _Generation, start: str, other: str) -> str | None:
    """Merge a verified commit into ``start`` in controller-owned Git; None when it conflicts."""
    gen.merges += 1
    with tempfile.TemporaryDirectory(dir=gen.runtime.metadata_root) as scratch:
        work = Path(scratch) / "merge"
        with _mirror_lock(gen.mirror) as fd:
            _git(Path(scratch), "clone", "--quiet", "--no-checkout", "--no-hardlinks", str(gen.mirror), str(work),
                 mirror_lock_fd=fd)
        _git(work, "checkout", "--quiet", "--detach", start)
        for key in ("user.name", "user.email"):
            value = _mirror_git(gen.mirror, "config", "--get", key, check=False).stdout.strip()
            if value:
                _git(work, "config", key, value)
        merged = _git(work, "merge", "--no-ff", "--no-edit", other, check=False)
        if merged.returncode:
            return None
        head = _git(work, "rev-parse", "--verify", "HEAD^{commit}").stdout.strip()
        _check_publication_secrets(
            gen, lambda *args, input=None: _git(work, *args, check=False, text=False, input=input),
            head, (start, other),
        )
        target = f"refs/worklink/pr/{gen.number}/merged-{gen.owner_digest}-{gen.generation}-{gen.merges}"
        with _mirror_lock(gen.mirror) as fd:
            _git(work, "push", "--quiet", "--no-verify", _MIRROR_RECEIVE_PACK, f"--force-with-lease={target}:",
                 str(gen.mirror), f"{head}:{target}", mirror_lock_fd=fd)
    for parent in (start, other):
        if not _is_ancestor(gen.mirror, parent, head):
            raise PRPublishRefused("unverified_merge", "the controller merge lost a parent")
    return head


async def _merge_moved(gen: _Generation, candidate: str, moved: str, *, base: bool = False) -> str:
    """The controller merges a trusted moved head or verified base; a builder resolves any conflict."""
    merged = _controller_merge(gen, candidate, moved)
    if merged is not None:
        return merged
    return await (_build(gen, candidate, base_tip=moved) if base else _build(gen, candidate, merge_oid=moved))


def gate_command(suites: tuple[Any, ...], *, leased: bool) -> str:
    """One combined command; with the repository's heavy-run script each leg takes its own lease."""
    legs = []
    for suite in suites:
        for leg in suite.legs:
            argv = ["env", *(f"{name}={value}" for name, value in leg.env), *leg.command] if leg.env else [*leg.command]
            legs.append(shlex.join(["sh", "scripts/heavy_run.sh", *argv] if leased else argv))
    return " && ".join(legs)


def _gate_checkout(gen: _Generation, candidate: str, tree: str, sequence: int) -> ExactPRCheckout:
    from .checkout import create_pr_gate_checkout

    with _mirror_lock(gen.mirror) as fd:
        return create_pr_gate_checkout(
            gen.mirror, repo_slug=gen.repo, pr_number=gen.number, gate_sequence=sequence,
            candidate_oid=candidate, candidate_tree=tree, owner_id=gen.owner_id, mirror_lock_fd=fd,
        )


async def _gate(gen: _Generation, candidate: str, base: str) -> dict[str, Any]:
    """Observe the repository's pre-publication gate on the exact candidate."""
    from ..repository import RepositoryInventory
    from .compute import WorkSpec, resolve_pr_remediation_suites
    from .evidence import observe_evidence

    runtime = gen.runtime
    repository = RepositoryInventory.load(runtime.home / "repositories.yaml").repository(gen.repo)
    ci_gate = repository is not None and repository.worklink_gate == "ci"
    quick_command = repository.quick_gate_command if ci_gate else None
    tree = _mirror_git(gen.mirror, "rev-parse", "--verify", f"{candidate}^{{tree}}").stdout.strip()
    if ci_gate and quick_command is None:
        return {"mode": "ci", "command": None, "tree": tree, "suites": [], "status": "pending_ci"}

    sequence = gen.next_sequence()
    checkout = _gate_checkout(gen, candidate, tree, sequence)
    try:
        # The allocator proved the exact candidate tree before any execution.
        # Running the gate may refresh its index or add files; publication
        # uses the mirror's object, never this checkout.
        suites = ()
        if quick_command is not None:
            command = quick_command
        else:
            suites = resolve_pr_remediation_suites(gen.order, root=checkout.path, repository=repository)
            leased = _mirror_git(gen.mirror, "cat-file", "-e", f"{candidate}:scripts/heavy_run.sh",
                                 check=False).returncode == 0
            command = gate_command(suites, leased=leased)
        spec = WorkSpec(
            gen.number, sequence, f"https://github.com/{gen.repo}.git", candidate, checkout.branch, "", None,
            command, "opencode", runtime.timeout_s, local_checkout=checkout.path,
        )
        started = datetime.now(UTC)
        validation = await observe_evidence(
            issue=gen.number, attempt=sequence, backend="opencode", branch=checkout.branch,
            checkout=checkout.path, started_at=started, base_ref=base, backend_status="success",
            test_command=command, gate_mode="ci" if ci_gate else "local",
            work_spec=spec, compute=runtime.gate_compute,
            builder_complete=True,
        )
        tests = validation.evidence.tests
        if tests is None or not tests.observed or tests.cmd != command or tests.skipped_reason is not None:
            raise PRPublishDeferred("the gate produced no fresh observed result for the exact command")
        if tests.exit_code != 0:
            check = "quick gate" if ci_gate else "configured suites"
            raise PRPublishRefused("gate_failed", f"the exact candidate failed its {check}")
        if ci_gate and validation.status != "completed":
            raise PRPublishDeferred("the quick gate did not prove a passing result")
        return {"command": command, "sequence": sequence, "tree": tree, "suites": [s.name for s in suites],
                "status": validation.status, **({"mode": "ci"} if ci_gate else {})}
    finally:
        checkout.retire()


def _check_edit_limit(gen: _Generation, expected: str, candidate: str, base_tip: str | None = None) -> None:
    """Recheck the frozen CI edit limit against the exact candidate before CAS.

    When PR repair merged its verified live base, the candidate is measured
    against a plain merge of that base into ``expected``, so only the builder's
    own edits count. A conflict's resolution is the builder's edit: outside the
    limit it still refuses.
    """
    limit = gen.order.ci_limit
    if limit is None:
        return
    allowed = set(limit.requested_edit_paths) | set(limit.matched_paths)
    # The synthesized reference tree is unreferenced while we diff it.
    with _mirror_lock(gen.mirror) as fd:
        reference = expected
        if base_tip is not None and not _is_ancestor(gen.mirror, base_tip, expected):
            merged = _git(gen.mirror, "merge-tree", "--write-tree", "--no-messages", expected, base_tip,
                          check=False, mirror_lock_fd=fd)
            lines = merged.stdout.splitlines()
            if merged.returncode not in (0, 1) or not lines or not _OID.fullmatch(lines[0]):
                raise PRPublishDeferred("the merged-base edit reference could not be computed")
            reference = lines[0]
        changed = set(filter(None, _git(
            gen.mirror, "diff", "--name-only", "--no-renames", reference, candidate, mirror_lock_fd=fd,
        ).stdout.splitlines()))
    if not changed <= allowed:
        raise PRPublishRefused("edit_limit", "the candidate changes paths outside the verified CI edit limit")


def _publish(
    gen: _Generation, live: dict[str, Any], expected: str, candidate: str, *, gate: dict[str, Any],
    base: str | None,
) -> dict[str, Any]:
    """Full-ref CAS of the exact candidate; record intent first, re-observe unknown outcomes.

    Local preparation (the publication checkout and its private Git metadata)
    comes first. Then the protected record is written: everything the report
    needs (the candidate, its conditional head, the gate evidence and any base
    it merges). The live base check is the last step before the send; a
    refusal there withdraws the unsent record.

    After the send:
    - an acknowledged push is finished from the record, whatever the PR read
      shows;
    - a definitive rejection (the lease or the provider) means nothing landed;
    - an unknown outcome stays ``publishing`` until the branch resolves it.
    Returns the record of a send that landed.
    """
    from .safe_git import ExistingPRPushCode, ExistingPRPushRefusal

    runtime = gen.runtime
    target = _destination(gen, live, expected)
    if target is None:
        raise PRPublishDeferred("the PR push destination could not be verified")
    destination, credential = target
    tree = _mirror_git(gen.mirror, "rev-parse", "--verify", f"{candidate}^{{tree}}").stdout.strip()
    checkout = _gate_checkout(gen, candidate, tree, gen.next_sequence())
    try:
        with _capture_publication(gen, checkout) as publication:
            fields = {
                "kind": "push", "expected": expected, "candidate": candidate, "gate": gate,
                "base": base if base is not None and not _is_ancestor(gen.mirror, base, expected) else None,
                "gated_base": base,  # A resend revalidates against it at its own write boundary.
                "omitted_excerpts": sorted(gen.omitted_excerpts or ()),
            }
            if gen.covered_feedback:
                # Keep the same open-review labels if a recorded refusal is recovered.
                fields["covered_feedback"] = sorted(gen.covered_feedback)
            if gen.pr_body_section:
                fields["pr_body_section"] = gen.pr_body_section
            cas = _record_send(gen, fields)
            _last_check(gen, cas, lambda: _final_base_check(gen, base))
            try:
                publication.push_existing_pr(destination, credential=credential, candidate_oid=candidate)
            except ExistingPRPushRefusal as exc:
                if exc.code is ExistingPRPushCode.PUSH_FAILED:
                    outcome = "unknown"  # Timed out or unrecognized: the effect is unresolved.
                else:
                    if exc.code in {ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED,
                                    ExistingPRPushCode.UNVERIFIABLE_LINEAGE}:
                        refusal = {"code": exc.code.value, "message": str(exc), "retryable": exc.retryable}
                        _record_stage(gen, cas, "rejected", refusal=refusal)
                        raise PRPublishRefused(**refusal) from exc
                    cas = _record_stage(gen, cas, "rejected")
                    outcome = exc.code.value
            else:
                return _record_stage(gen, cas, "acknowledged")
    finally:
        checkout.retire()
    observed = runtime.provider.live_pr(gen.repo, gen.number)
    head = observed.get("head_oid") if isinstance(observed, dict) else None
    if outcome == "unknown":
        # Only the candidate on the PR or its branch resolves it now; a read of
        # the old head may lag, so anything else stays pending.
        if candidate in (head, _head_tip(runtime, gen.order)):
            return _record_stage(gen, cas, "acknowledged")
        raise _SendPending(f"the conditional update was not resolved ({outcome})")
    if head == candidate:
        return _record_stage(gen, cas, "acknowledged")
    if head == expected or head is None:
        raise PRPublishDeferred(f"the conditional update was refused ({outcome})")
    raise _HeadRace(head)


class _HeadRace(Exception):
    def __init__(self, head: str) -> None:
        super().__init__(head)
        self.head = head


class _BaseRace(Exception):
    """The verified base moved after the gate; PR repair merges it and re-gates."""

    def __init__(self, tip: str) -> None:
        super().__init__(tip)
        self.tip = tip


def _comment(gen: _Generation, sha: str, body: str) -> dict[str, Any]:
    marker = _COMMENT_MARKER.format(owner=gen.row["owner_id"], sha=sha)
    existing = gen.runtime.provider.comments(gen.repo, gen.number)
    if existing is None:
        raise PRPublishDeferred("PR comments could not be read for an idempotent report")
    if not any(marker in text for text in existing):
        if not gen.runtime.provider.post_comment(gen.repo, gen.number, f"{marker}\n{body}"):
            raise PRPublishDeferred("the PR report comment was not confirmed")
    return {"marker": marker, "sha": sha}


def _park(runtime: PRPublishRuntime, key: str, row: dict, sha: str) -> None:
    repo, number = _key_parts(key)
    update_pr_owner(runtime.home, repo, number, owner_id=row["owner_id"], generation=row["launch_generation"],
                    phase="parked_ci", ci={"head": sha, "deadline": int(runtime.clock()) + CI_PARK_SECONDS})


def _publication_report(order: Any, cas: dict[str, Any]) -> str:
    gate, published = cas["gate"], cas["candidate"]
    merged = f" It merges the verified base `{cas['base']}`." if cas.get("base") else ""
    if gate.get("mode") == "ci":
        detail = (
            f"Quick gate: `{gate['command']}` passed on the exact candidate (tree `{gate['tree']}`). "
            if gate["command"] is not None else ""
        )
        testing = f"{detail}Hosted CI for `{published}` is pending and is the full-suite gate."
    else:
        testing = (f"Gate: `{gate['command']}` passed on the exact candidate (tree `{gate['tree']}`; "
                   f"suites: {', '.join(gate['suites'])}). Hosted CI for `{published}` is pending.")
    return (
        f"Worklink published remediation `{published}` to `{order.head_ref}` "
        f"(conditional on `{cas['expected']}`).{merged}\n\n{testing}"
    )


def _update_pr_summary(gen: _Generation, section: str | None, *, expected_head: str | None = None) -> str:
    if not section:
        return "unchanged"
    from .orchestrator import _replace_leaf_pr_summary, _try_update_leaf_pr_body

    provider = gen.runtime.provider

    def read(history: bool) -> tuple[str, bool]:
        live = _live(gen)
        if expected_head is not None and live["head_oid"] != expected_head:
            raise PRPublishRefused("pr_head_moved", "the PR head moved before the summary-only update")
        body = live.get("body")
        if not isinstance(body, str):
            raise PRPublishDeferred("the live PR body could not be observed")
        return body, history and provider.pr_body_is_unedited(gen.repo, gen.number, body)

    return _try_update_leaf_pr_body(
        gen.runtime.home, gen.repo, gen.number, operation="repair_summary", read=read,
        transform=lambda body, issue_id: _replace_leaf_pr_summary(body, section, issue_id),
        edit=lambda body: provider.edit_pr_body(gen.repo, gen.number, body),
    )


def _finalize_publication(gen: _Generation, cas: dict[str, Any]) -> None:
    """Finish a provider-confirmed CAS from its protected record: one report, the result, then CI.

    The record was written before the CAS, so a generation that dies after the
    CAS lands is finished by orphan recovery exactly as it would have finished
    itself, and the next generation builds on the published head with its
    gate evidence. A report that cannot be confirmed yet defers; the owner
    stays ``publishing`` and is never readmitted to rebuild a landed candidate.
    """
    if cas.get("kind") == "update_branch":
        published = cas.get("published")
        if not isinstance(published, str) or not _OID.fullmatch(published):
            raise PRPublishDeferred("the update record has no observed head")
        comment = _comment(gen, published, (
            f"Worklink brought `{gen.order.head_ref}` up to date with the verified base `{cas['base']}` "
            f"through GitHub's update-branch, conditional on head `{cas['expected']}`. Hosted CI for "
            f"`{published}` is pending."
        ))
        gen.update("publishing", comment=comment, result={
            "published": published, "update_branch": {"expected": cas["expected"], "base": cas["base"]},
        })
        _park(gen.runtime, gen.key, gen.row, published)
        return
    if cas.get("kind") == "body":
        outcome = _update_pr_summary(gen, cas.get("pr_body_section"), expected_head=cas["expected"])
        described = outcome in {"updated", "unchanged"}
        if outcome == "updated":
            description = "It answered the review in the PR description."
        elif outcome == "unchanged":
            description = "The PR description already contained the review response."
        else:
            description = f"The PR description was not updated either ({outcome})."
        _comment(gen, f"description-{gen.generation}", (
            f"Worklink changed no code for this remediation of `{cas['expected']}`. {description}"
        ))
        # The description can be the entire review fix. Its failure does not
        # readmit the owner; only a confirmed update earns a review receipt.
        gen.update("terminal", result={"body_update": outcome},
                   ci={"head": cas["expected"]} if described else None)
        return
    if not isinstance(cas.get("gate"), dict) or not isinstance(cas.get("candidate"), str):
        raise PRPublishDeferred("the publication record has no gate evidence")
    published = cas["candidate"]
    comment = _comment(gen, published, _publication_report(gen.order, cas))
    _update_pr_summary(gen, cas.get("pr_body_section"))
    result = {"published": published, "gate": cas["gate"]}
    if "checkout_retirement" in cas:
        result["checkout_retirement"] = cas["checkout_retirement"]
    gen.update("publishing", comment=comment, result=result)
    _park(gen.runtime, gen.key, gen.row, published)


def _resolve_send(gen: _Generation, cas: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Resolve a recorded send: ``landed``, ``not_landed``, ``resend`` or ``pending``.

    Only positive evidence causes a transition:
    - landed: the record was acknowledged, or the candidate (or our verified
      update) is on the PR or its branch, or a later head fetched exactly
      contains it. A late landing of an earlier send is recognized here, from
      the protected record, never as a foreign move; so is a landing of an
      earlier send this one superseded (``priors``);
    - not landed: the send was withdrawn or refused, the PR is closed, or the
      branch moved off the expected head without our effect. Every send is
      conditional on that exact head, so it can no longer land;
    - resend: the branch is still at the expected head after the send has had
      ``SEND_SETTLE_SECONDS`` to land. ``_resend`` decides whether a new write
      may be made, through every check the original send made.
    Anything inconclusive (an unavailable read, a lagging PR read, a head that
    cannot be fetched or proven yet) stays pending for the next cycle.
    """
    stage = cas.get("stage", "sending")
    if stage == "acknowledged":
        return "landed", cas
    if stage in {"withdrawn", "rejected", "not_landed"}:
        return "not_landed", cas
    runtime = gen.runtime
    live = runtime.provider.live_pr(gen.repo, gen.number)
    pr_head = _observed_pr_head(live)
    tip = _head_tip(runtime, gen.order)
    closed = isinstance(live, dict) and live.get("state") == "closed"
    expected = cas["expected"]
    moved = [head for head in dict.fromkeys((tip, pr_head)) if head not in (None, expected)]
    if cas.get("kind") == "update_branch":
        verdicts = []
        for head in moved:
            try:
                return "landed", _record_stage(gen, cas, "acknowledged",
                                               published=_verified_update(gen, expected, head))
            except PRPublishRefused:
                verdicts.append(False)  # Not this owner's update.
            except PRPublishDeferred:
                verdicts.append(None)
    else:
        candidate = cas["candidate"]
        verdicts = [head == candidate or _contains(gen, head, candidate) for head in moved]
        if True in verdicts:
            return "landed", _record_stage(gen, cas, "acknowledged")
        landed, priors, inconclusive = _inspect_priors(gen, cas.get("priors", ()), tip, pr_head, closed=closed)
        if landed is not None:
            return "landed", _record_stage(gen, {**landed, "generation": gen.generation}, "acknowledged")
        if inconclusive:
            verdicts.append(None)
        if priors != cas.get("priors", []):
            cas = {**cas, "priors": priors}
    if closed:
        return "not_landed", _record_stage(gen, cas, "not_landed")
    if tip is None or None in verdicts:
        return "pending", cas  # Inconclusive: look again next cycle.
    if tip != expected:
        # The branch moved off the expected head without our effect; the
        # conditional send can never land now.
        return "not_landed", _record_stage(gen, cas, "not_landed")
    if runtime.clock() - cas.get("sent_at", 0) >= SEND_SETTLE_SECONDS:
        if cas.get("priors") and runtime.clock() >= cas["deadline"]:
            return "not_landed", _record_stage(gen, cas, "not_landed")
        return "resend", cas
    return "pending", cas


def _resend(gen: _Generation, cas: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Repeat an unseen send with the same compare-and-swap, only through the checks of a new write.

    A resend is a new write: the destination and the applicable base are
    revalidated. As in ``_publish``, the base is read last, after all
    preparation (attestation, destination, checkout, capture) and the resend's
    record, immediately before the write (``_resend_base``). A refusal there
    writes nothing and keeps the earlier send's record, since that send may
    still land; it is never withdrawn.
    - A base-update order whose base moved settles stale (D6): nothing is
      sent against a base this order did not verify.
    - PR repair never re-sends a candidate gated against a base that has since
      moved. The record is ``superseded`` (``rebase``): the owner readmits,
      uncharged, and the next generation resumes from that candidate through
      the normal merge-base and re-gate path. The superseded send may still
      land; it is carried as a prior and recognized as ours if it does.

    A push resend repeats the same candidate and lease
    (``--force-with-lease=<ref>:<expected>``). Git checks the lease when it
    updates the ref, so at most one of the original and its resends lands,
    and none can once the branch leaves ``expected``.

    GitHub queues an accepted update-branch and documents its
    ``expected_head_sha`` check only when the request is made. An accepted
    request is never requested again: only its landing, a moved head or base,
    a closed PR, or the send's deadline resolves it. A request whose answer was
    unknown is replayed, pinned to the same head, until GitHub accepts one.

    The answer to a resend never resolves the earlier send, which may still
    land. Accepted, refused or unknown, the owner stays ``publishing``: no
    charge, no readmission. The record is updated before the call, so a crash
    leaves it resolvable.
    """
    from .safe_git import ExistingPRPushRefusal

    runtime, order = gen.runtime, gen.order

    def resending() -> dict[str, Any]:
        # Durable before the call: a fresh settle window, the count of resends.
        return _record_stage(gen, cas, "sending", sent_at=int(runtime.clock()), resends=cas.get("resends", 0) + 1)

    live = _live(gen)
    if cas.get("kind") == "update_branch":
        if cas.get("accepted"):
            _require_base(gen)  # Nothing is written; a moved base still settles the order (D6).
            return "pending", cas
        attested = runtime.provider.handoff_attested(order, cas["expected"])
        if attested is False:
            raise PRPublishRefused("ownership_changed", "the PR is no longer attested to its recorded owner")
        if attested is not True or _destination(gen, live, cas["expected"], for_resend=True) is None:
            return "pending", cas
        earlier, cas = cas, resending()
        # The last read before the request: GitHub merges the base it holds when it applies it.
        if (verdict := _resend_base(gen, earlier)) is not None:
            return verdict
        if runtime.provider.update_branch(gen.repo, gen.number, cas["expected"]) is True:
            cas = _record_stage(gen, cas, "sending", accepted=True)
        return "pending", cas
    target = _destination(gen, live, cas["expected"], for_resend=True)
    if target is None:
        return "pending", cas
    candidate = _resolve(gen.mirror, cas["candidate"])
    tree = _mirror_git(gen.mirror, "rev-parse", "--verify", f"{candidate}^{{tree}}").stdout.strip()
    checkout = _gate_checkout(gen, candidate, tree, gen.next_sequence())
    try:
        with _capture_publication(gen, checkout) as publication:
            earlier, cas = cas, resending()
            # The last read before the push, after checkout, capture and the record (as in _publish).
            if (verdict := _resend_base(gen, earlier)) is not None:
                return verdict
            try:
                publication.push_existing_pr(target[0], credential=target[1], candidate_oid=candidate)
            except ExistingPRPushRefusal:
                return "pending", cas  # Refused or unknown: the earlier send may still land.
    finally:
        checkout.retire()
    return "landed", _record_stage(gen, cas, "acknowledged")


def _resend_base(gen: _Generation, earlier: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """A resend's final base check, immediately before its write; None lets the write proceed.

    Otherwise nothing is written, and the earlier send's record is kept as it
    was, never withdrawn: that send may still land.
    - PR repair whose base moved supersedes it (``rebase``): the next
      generation merges the new tip and re-gates.
    - An unobservable base keeps it pending.
    - A base-update order whose base moved settles stale (D6).
    """
    if gen.order.base_update is None:
        tip = gen.runtime.provider.base_tip(gen.repo, gen.order.base_ref)
        if not isinstance(tip, str) or not _OID.fullmatch(tip):
            return "pending", _keep_earlier(gen, earlier)
        if tip != earlier["gated_base"]:
            return "rebase", _record_stage(gen, earlier, "superseded")
        return None
    try:
        _require_base(gen)
    except (PRPublishRefused, PRPublishDeferred):
        _keep_earlier(gen, earlier)
        raise
    return None


def _keep_earlier(gen: _Generation, earlier: dict[str, Any]) -> dict[str, Any]:
    gen.update("publishing", cas=earlier)
    return earlier


def _resume_point(row: dict[str, Any]) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Where PR repair resumes, and every earlier send of the owner that may still land.

    A send superseded by a moved base resumes from its candidate. A later send
    that did not land can supply its candidate while an earlier send is
    still pending.
    """
    cas = row.get("cas") or {}
    if cas.get("kind") != "push":
        return None, []
    if cas.get("stage") == "superseded":
        return cas, [*cas.get("priors", ()), {key: value for key, value in cas.items() if key != "priors"}]
    if cas.get("stage") in {"withdrawn", "rejected", "not_landed"} and cas.get("priors"):
        return cas, list(cas["priors"])
    return None, []


def _inspect_priors(
    gen: _Generation, priors: Iterable[dict[str, Any]], tip: str | None, pr_head: str | None, *, closed: bool,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], bool]:
    """Find a landing first; otherwise retain sends still possible or awaiting proof."""
    pending = []
    inconclusive = False
    for prior in priors:
        moved = [head for head in dict.fromkeys((tip, pr_head)) if head not in (None, prior["expected"])]
        if prior["candidate"] in moved:
            return prior, [], False
        verdicts = [_contains(gen, head, prior["candidate"]) for head in moved]
        if True in verdicts:
            return prior, [], False
        unproven = tip is None or None in verdicts
        if not closed and (unproven or (tip == prior["expected"] and gen.runtime.clock() < prior["deadline"])):
            pending.append(prior)
            inconclusive |= unproven
    return None, pending, inconclusive


def _refresh_priors(gen: _Generation, row: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Observe frozen sends, returning a resumable candidate only with conclusive reads."""
    resume, priors = _resume_point(row)
    if not priors:
        gen.priors = []
        return None, None
    live = gen.runtime.provider.live_pr(gen.repo, gen.number)
    landed, gen.priors, inconclusive = _inspect_priors(
        gen, priors, _head_tip(gen.runtime, gen.order), _observed_pr_head(live),
        closed=isinstance(live, dict) and live.get("state") == "closed",
    )
    if landed is not None:
        return None, landed
    if gen.priors != priors:
        cas = {**resume, "priors": gen.priors}
        if cas["stage"] == "superseded":
            # Its own record is included last by _resume_point.
            if priors[-1] in gen.priors:
                cas["priors"] = gen.priors[:-1]
            else:
                cas["stage"] = "not_landed"
        gen.update(row["phase"], cas=cas)
        gen.row = {**gen.row, "cas": cas}
        row["cas"] = cas
    return resume if gen.priors and not inconclusive else None, None


def _finish_prior(gen: _Generation, prior: dict[str, Any]) -> str:
    result = gen.row["result"] or {}
    if "candidate_ref" in result and "candidate_ref" not in prior.get("checkout_retirement", {}):
        prior = {**prior, "checkout_retirement": {
            "refused": "checkout_retire_failed", "candidate_ref": result["candidate_ref"],
        }}
    return _finish(gen, _record_stage(gen, {**prior, "generation": gen.generation}, "acknowledged"))


def _recover_recorded_refusal(gen: _Generation, cas: dict[str, Any]) -> bool:
    """Recover a recorded refusal; return false while a deadline recheck is inconclusive."""
    payload = cas["refusal"]
    if (cas["stage"] == "not_landed" and isinstance(payload, dict) and payload.get("code") == "send_not_applied"):
        refusal = _stored_refusal(payload)
        # A deadline proves the send had not landed at the time of the write.
        # Recheck it along with any earlier sends before releasing the group.
        live = gen.runtime.provider.live_pr(gen.repo, gen.number)
        landed, pending, _ = _inspect_priors(
            gen, [cas, *cas.get("priors", ())], _head_tip(gen.runtime, gen.order), _observed_pr_head(live),
            closed=isinstance(live, dict) and live.get("state") == "closed",
        )
        if pending:
            return False
        if landed is None and cas.get("priors"):
            _record_stage(gen, cas, "not_landed", priors=[])
    else:
        _, landed = _refresh_priors(gen, gen.row)
        refusal = None
    if landed is not None:
        _finish_prior(gen, landed)
    else:
        gen.covered_feedback = {tuple(item) for item in cas.get("covered_feedback", ())}
        _settle(gen, refusal or _stored_refusal(payload))
    return True


def _prove_receipts(
    snapshot: dict[str, Any], repo: str, number: int, head: str, orders: Iterable[dict[str, Any]], mirror: Path,
) -> RepairReceiptProofs:
    def is_ancestor(older: str, newer: str) -> bool | None:
        try:
            return _is_ancestor(mirror, older, newer)
        except (PRPublishDeferred, OSError, subprocess.SubprocessError):
            return None

    return prove_repair_receipts(snapshot, repo, number, head, orders, is_ancestor=is_ancestor)


def _check_review_inputs(gen: _Generation, live: dict[str, Any], *, lagged: bool) -> tuple[str, str | None]:
    """Verify a fresh batch against one observed head/base, then freeze its usable subset."""
    head = live["head_oid"]
    _have_head(gen, head, lagged=lagged)
    inputs = gen.row.get("review_orders", {gen.owner_id: gen.row["order"]})
    published = (gen.row["result"] or {}).get("published")
    base = None
    if gen.row["members"]:
        if _destination(gen, live, head) is None:
            raise PRPublishDeferred("the PR push destination could not be verified")
        base = _fetched_base_tip(gen)
    if published is not None and published != head:
        _trusted_move(gen, published, head, fetched=True)  # All members share this publication.

    snapshot = read_pr_ledger(gen.runtime.home)
    proofs = _prove_receipts(snapshot, gen.repo, gen.number, head, inputs.values(), gen.mirror)
    _, covered = _receipt_versions(snapshot, gen.key, proofs)
    input_versions = _review_versions(item for order in inputs.values() for item in order.get("feedback", ()))
    gen.covered_feedback = covered & input_versions
    outcomes, refusals = {}, {}
    for delivery_id, order in inputs.items():
        try:
            # A conclusive base refusal still applies when the head move alone
            # is unproven. The two conditions are independent.
            if base is not None and not _is_ancestor(gen.mirror, order["base_oid"], base):
                raise PRPublishRefused("base_rewritten", "the base branch no longer descends from its verified tip")
            if published is None and order["head_oid"] != head:
                _trusted_move(gen, order["head_oid"], head, fetched=True)
        except PRPublishRefused as exc:
            refusals[delivery_id] = exc
            outcomes[delivery_id] = "stale"
        except (PRPublishDeferred, subprocess.SubprocessError):
            outcomes[delivery_id] = "attached"
        else:
            if _review_already_repaired(snapshot, gen.key, order, proofs):
                outcomes[delivery_id] = "consumed"

    if not gen.row["members"]:
        if refusals:
            raise refusals[gen.owner_id]
        if outcomes.get(gen.owner_id) == "attached" and not any(
            snapshot["deliveries"][delivery_id].get("mode", "code_change") == "code_change"
            and snapshot["deliveries"][delivery_id]["expires"] > time.time()
            for delivery_id in snapshot["prs"][gen.key]["attachments"]
        ):
            raise PRPublishDeferred("the review's head binding could not be verified")
    for delivery_id, refusal in refusals.items():
        _stopped_comment(gen, refusal, (delivery_id,), marker=f"member-{delivery_id}", published=published)
    if outcomes:
        armed = isolate_review_inputs(gen.runtime.home, gen.key, gen.row, outcomes)
        if armed is None:
            if "attached" in outcomes.values():
                return "deferred", base
            if refusals:
                return f"refused:{next(iter(refusals.values())).code}", base
            return "consumed", base
        gen.row = armed
        gen.order = order_from_ledger(armed["order"])

    # Keep the admitted orders intact. The brief omits feedback from receipts
    # proven at this exact head; this candidate does not get new credit for it.
    if covered:
        feedback = tuple(item for item in gen.order.feedback
                         if (item.source_type, item.provider_id, item.version) not in covered)
        removed = {(item.source_type, item.provider_id) for item in gen.order.feedback} - {
            (item.source_type, item.provider_id) for item in feedback
        }
        reviews = tuple(item for item in gen.order.reviews if (item.source_type, item.provider_id) not in removed)
        gen.covered_excerpts = {(item.source_type, item.provider_id) for item in gen.order.reviews} & removed
        gen.order = replace(gen.order, feedback=feedback, reviews=reviews)
    return "ready", base


async def run_generation(runtime: PRPublishRuntime, key: str, row: dict[str, Any]) -> str:
    """Drive one armed generation to parked CI, readmission or settlement."""
    order = order_from_ledger(row["order"])
    gen = _Generation(runtime, key, row, order, mirror_path(runtime.home, order.repo_slug))
    checked_reviews = False
    resume = None
    had_pending_send = pr_send_pending(row)
    try:
        ensure_mirror(runtime, order)
        resume, landed = _refresh_priors(gen, row)
        if landed is not None:
            return _finish_prior(gen, landed)
        result = row["result"] or {}
        has_pending_refusal = "pending_refusal" in result
        if gen.priors and (resume is None or has_pending_refusal or row["charged"] >= MAX_GENERATIONS):
            # Keep the group frozen while the prior's status is inconclusive or
            # the group has reached the point where it would otherwise settle.
            _readmit(runtime, key, row)
            return "deferred"
        if has_pending_refusal:
            try:
                pending_refusal = _stored_refusal(result["pending_refusal"])
            except PRControlError as exc:
                raise PRPublishRefused("invalid_pending_refusal", "the protected pending refusal is invalid") from exc
        else:
            pending_refusal = None
        # The budget counts only the repair's own failures; the generation is a fence.
        if row["charged"] >= MAX_GENERATIONS:
            if commit_refusal := _previous_commit_refusal(result):
                raise commit_refusal
            raise PRPublishRefused("generations_exhausted", "the bounded remediation generations are exhausted")
        if pending_refusal is not None:
            gen.covered_feedback = {tuple(item) for item in (gen.row["cas"] or {}).get("covered_feedback", ())}
            raise pending_refusal
        if had_pending_send and not gen.priors:
            # Once the send is resolved, ordinary delivery expiry applies again.
            delivery = read_pr_ledger(runtime.home)["deliveries"][gen.owner_id]
            if delivery["expires"] <= time.time():
                _readmit(runtime, key, gen.row)
                return "deferred"
        row = gen.row
        _maintain_mirror(gen.mirror)
        # The last head this owner may build on: the reviewed head, or its own
        # previously published head (recorded only after the provider showed it).
        trusted_head = (row.get("result") or {}).get("published") or order.head_oid
        if order.base_update == "update_branch":
            try:
                cas = await _update_branch(gen, trusted_head)
            except _SendPending:
                return "publishing"  # Accepted or unknown: recovery resolves it from the branch.
            return _finish(gen, cas)
        # A conflicting-base order merges its verified base_oid (D6). PR repair
        # (review and CI orders) merges the verified live base first and
        # reconciles a base that moves again before publication (#2414).
        repair = order.base_update is None
        review = repair and order.ci_limit is None and bool(order.feedback or order.reviews)
        base = order.base_oid if order.base_update == "merge" else None
        live, lagged = _current_head(gen, trusted_head, for_review_start=review and resume is None)
        if review and (review_inputs_mutable(row) or (row["members"] and review_can_recheck_bindings(row))):
            status, base = _check_review_inputs(gen, live, lagged=lagged)
            if status != "ready":
                return status
            row, order = gen.row, gen.order
            checked_reviews = True
        elif live["head_oid"] == trusted_head:
            _have_head(gen, trusted_head, lagged=lagged)
        else:
            _trusted_move(gen, trusted_head, live["head_oid"])
        expected = live["head_oid"] if review else trusted_head
        start, base_tip = expected, None
        if resume is not None:
            # The candidate is already built; the race below merges the moved
            # base into it and re-gates it (#2414).
            candidate, base = _resolve(gen.mirror, resume["candidate"]), resume["gated_base"]
            expected = trusted_head
            gen.omitted_excerpts = {tuple(item) for item in resume.get("omitted_excerpts", ())}
            gen.pr_body_section = resume.get("pr_body_section")
            gen.covered_feedback = {tuple(item) for item in resume.get("covered_feedback", ())}
        else:
            if not repair:
                _require_base(gen)  # Spend no builder on an order whose base already moved.
                fetch_base(gen.mirror, runtime.identity_repo, gen.number, order.base_ref, base)
            else:
                if base is None:
                    base = _verified_base_tip(gen, order.base_oid)
                if not _is_ancestor(gen.mirror, base, start):
                    merged = _controller_merge(gen, start, base)
                    if merged is None:
                        base_tip = base  # Conflicts are remediation work: the builder merges first.
                    else:
                        start = merged
            candidate = await _build(gen, start, base_oid=None if repair else base, base_tip=base_tip)
        for _race in range(MAX_HEAD_RACES + 1):
            live, _ = _current_head(gen, expected)
            if live["head_oid"] != expected:
                _trusted_move(gen, expected, live["head_oid"])
                candidate = await _merge_moved(gen, candidate, live["head_oid"])
                expected = live["head_oid"]
            if repair:
                tip = _verified_base_tip(gen, base)
                if not _is_ancestor(gen.mirror, tip, candidate):
                    candidate = await _merge_moved(gen, candidate, tip, base=True)
                base = tip
            if candidate == expected and gen.pr_body_section:
                # Metadata alone does not create a commit or need another CI
                # run. Checkpoint the completed builder before the best-effort write.
                cas = _record_stage(gen, {
                    "kind": "body", "expected": expected, "pr_body_section": gen.pr_body_section,
                    "omitted_excerpts": sorted(gen.omitted_excerpts or ()),
                }, "acknowledged")
                return _finish(gen, cas)
            # Fresh proof of the exact candidate, then the frozen edit limit,
            # both against the head the CAS is conditional on.
            gate = await _gate(gen, candidate, expected)
            _check_edit_limit(gen, expected, candidate, base if repair else None)
            try:
                cas = _publish(gen, _current_head(gen, expected)[0], expected, candidate, gate=gate, base=base)
                break
            except (_HeadRace, _BaseRace):
                continue
            except _SendPending:
                return "publishing"  # Unknown outcome: recovery resolves it from the branch.
        else:
            raise PRPublishDeferred("the PR head or base kept moving; the bounded race is exhausted")
        return _finish(gen, cas)
    except _BuilderCleanupPending:
        return BUILDER_CLEANUP_UNVERIFIED
    except PRPublishRefused as exc:
        latest = read_pr_ledger(runtime.home)["prs"][key]
        _, landed = _refresh_priors(gen, latest)
        if landed is not None:
            if not isinstance(exc, _CheckoutRetireFailed):
                return _finish_prior(gen, landed)  # An earlier send landed: it is published, not stopped.
            # Preserve the earlier publication and the new retirement refusal.
            _finish_prior(gen, {**landed, "checkout_retirement": exc.result})
        elif ((checked_reviews or resume is not None) and gen.row["members"] and exc.code in _MEMBER_BINDING_REFUSALS
              and (gen.priors or review_can_recheck_bindings(latest))):
            # The shared candidate was built before the rewrite. Recheck the
            # original inputs once the earlier send is resolved, never publish it.
            _readmit(runtime, key, latest)
        else:
            _settle(gen, exc)
        return f"refused:{exc.code}"
    except PRPublishDeferred as exc:
        # A system failure (an unavailable or unproven read, a provider error)
        # retries next cycle without spending the budget; a refused effect does.
        if gen.priors:
            _, landed = _refresh_priors(gen, read_pr_ledger(runtime.home)["prs"][key])
            if landed is not None:
                return _finish_prior(gen, landed)
        log.warning("PR remediation deferred for %s (generation %d): %s", key, gen.generation, exc)
        with contextlib.suppress(PRControlError):
            _readmit(runtime, key, gen.row, charge=isinstance(exc, _EffectRefused))
        return "deferred"


def _finish(gen: _Generation, cas: dict[str, Any]) -> str:
    """Finish a landed send from its record; it is never readmitted to rebuild or resend."""
    try:
        _finalize_publication(gen, cas)
    except PRPublishDeferred:
        return "publishing"  # Orphan recovery finishes the report from the protected record.
    return "completed" if cas.get("kind") == "body" else "parked_ci"


def _review_labels(gen: _Generation, delivery_ids: Iterable[str]) -> str:
    deliveries = read_pr_ledger(gen.runtime.home)["deliveries"]
    sources = dict.fromkeys(
        (item["source_type"], item["provider_id"])
        for delivery_id in delivery_ids if deliveries[delivery_id]["status"] in {"queued", "attached"}
        for item in deliveries[delivery_id]["order"].get("feedback", ())
        if (item["source_type"], item["provider_id"], item["version"]) not in gen.covered_feedback
    )
    return ", ".join(f"{source_type} #{provider_id}" for source_type, provider_id in sources)


def _stopped_comment(
    gen: _Generation, refusal: PRPublishRefused, delivery_ids: Iterable[str], *, marker: str,
    published: str | None = None,
) -> None:
    reviews = _review_labels(gen, delivery_ids)
    with contextlib.suppress(PRPublishDeferred):
        detail = f"\n\nReviews stopped: {reviews}." if reviews else ""
        publication = f"after publishing `{published}`" if published else "without publishing"
        _comment(gen, marker, f"Worklink stopped this PR remediation {publication}: {refusal}.{detail}")


def _batch_retry_comment(gen: _Generation, reason: str, *, fallback: bool) -> None:
    action = ("will repair the reviews individually" if fallback else "will retry the combined review repair")
    with contextlib.suppress(PRPublishDeferred):
        _comment(gen, f"retry-{gen.generation}", f"Worklink {action}: {reason}.")


def _settle_commit_refusal(gen: _Generation, row: dict[str, Any], refusal: _CommitRefused) -> None:
    # An exhausted repair can return here once an earlier send is resolved.
    charge = row["charged"] < MAX_GENERATIONS
    exhausted = row["charged"] + int(charge) >= MAX_GENERATIONS
    # Only the fixed reason and already escaped file name follow the repair.
    _, file = refusal.feedback
    result = {**(row["result"] or {}), "refused": refusal.code, "commit_file": file}
    if gen.priors or not exhausted:
        if exhausted:
            with contextlib.suppress(PRPublishDeferred):
                _comment(gen, f"retry-{gen.generation}", (
                    f"Worklink could not commit the latest repair: {refusal}. An earlier send is still being checked."
                ))
        elif row["members"]:
            _batch_retry_comment(gen, str(refusal), fallback=False)
        else:
            with contextlib.suppress(PRPublishDeferred):
                _comment(gen, f"retry-{gen.generation}", f"Worklink will retry this PR remediation: {refusal}.")
        gen.update("queued", charge=charge, result=result)
    elif row["members"]:
        _batch_retry_comment(gen, str(refusal), fallback=True)
        # The refused changes are gone; the next builder still learns the reason.
        gen.update("queued", charge=charge, standalone_fallback=True,
                   result={"refused": refusal.code, "commit_file": file})
    else:
        _stopped_comment(gen, refusal, (gen.owner_id,), marker=f"refused-{refusal.code}",
                         published=result.get("published"))
        gen.update("terminal", disposition="stale", charge=charge, result=result)


def _settle(gen: _Generation, refusal: PRPublishRefused) -> None:
    row = read_pr_ledger(gen.runtime.home)["prs"][gen.key]
    if isinstance(refusal, _CommitRefused):
        _settle_commit_refusal(gen, row, refusal)
        return
    previous = row["result"] or {}
    result = {"refused": refusal.code}
    if isinstance(refusal, _CheckoutRetireFailed):
        result = refusal.result
    elif "pending_refusal" in previous and "candidate_ref" in previous:
        result["candidate_ref"] = previous["candidate_ref"]
    cas = row["cas"] or {}
    retryable_destination = (
        refusal.code == "destination_not_authorized" and refusal.retryable
        and cas.get("stage") == "rejected"
    )
    retryable = refusal.code in _RETRYABLE_BATCH_REFUSALS or retryable_destination
    if gen.priors:
        # The exact group still owns the earlier send. Charge local failures now,
        # but postpone any change of ownership until the send is resolved.
        if not row["members"] or not retryable or row["charged"] + 1 >= MAX_GENERATIONS:
            result["pending_refusal"] = {
                "code": refusal.code, "message": str(refusal), "retryable": refusal.retryable,
            }
        else:
            _batch_retry_comment(gen, str(refusal), fallback=False)
        gen.update("queued", charge=retryable, result={**previous, **result})
        return
    split = refusal.code in {"send_not_applied", "base_branch_changed"}
    if row["members"] and not pr_send_pending(row) and (split or retryable or refusal.code == "generations_exhausted"):
        fallback = split or row["charged"] + 1 >= MAX_GENERATIONS
        _batch_retry_comment(gen, str(refusal), fallback=fallback)
        # Keep a retained checkout candidate and any confirmed publication.
        if not fallback and previous.get("published"):
            result = {**previous, **result}
        gen.update("queued", charge=retryable, standalone_fallback=fallback, result=result)
        return
    delivery_ids = [gen.owner_id, *row["members"]]
    published = previous.get("published")
    if published:
        result["published"] = published
    _stopped_comment(gen, refusal, delivery_ids, marker=f"refused-{refusal.code}", published=published)
    gen.update("terminal", disposition="stale", result=result)


def observe_parked_ci(runtime: PRPublishRuntime) -> dict[str, str]:
    """Free observation: a parked owner holds no slot and readmits fairly when repair is needed."""
    outcomes = {}
    for key, row in read_pr_ledger(runtime.home)["prs"].items():
        if row["owner_kind"] != "pr" or row["phase"] != "parked_ci" or not (row.get("ci") or {}).get("head"):
            continue
        with owner_lock(runtime.home, key) as held:
            if not held:
                continue
            # Another controller may have taken over since the scan.
            row = read_pr_ledger(runtime.home)["prs"][key]
            if row["owner_kind"] == "pr" and row["phase"] == "parked_ci" and (row.get("ci") or {}).get("head"):
                try:
                    outcomes[key] = _observe_one(runtime, key, row)
                except PRPublishDeferred as exc:
                    log.warning("Parked PR CI observation deferred for %s: %s", key, exc)
                    outcomes[key] = "deferred"
    return outcomes


def _observe_one(runtime: PRPublishRuntime, key: str, row: dict[str, Any]) -> str:
    from ..forge import PRRemediationDeferred

    repo, number = _key_parts(key)
    order = order_from_ledger(row["order"])
    sha = row["ci"]["head"]
    gen = _Generation(runtime, key, row, order, mirror_path(runtime.home, order.repo_slug))
    live = runtime.provider.live_pr(repo, number)
    if isinstance(live, dict) and live.get("state") == "closed":
        return _readmit_parked(gen)  # Confirmed: the next generation settles the closed PR.
    current = isinstance(live, dict) and live.get("state") == "open" and live.get("head_oid") == sha
    if not current:
        snapshot = read_pr_ledger(runtime.home)
        # A PR read trailing the parked SHA while its branch is at it is a lag, not a move.
        tip = _head_tip(runtime, order)
        if tip not in (None, sha):
            return _observe_parked_move(gen, tip, snapshot)
        current = tip == sha
    if not current:
        # An unreadable tip leaves a review that could take over waiting for
        # another observation. Otherwise the deadline ends the park.
        if row["ci"]["deadline"] <= runtime.clock():
            return _apply_parked_ci(gen, "queued") or "deferred"
        return "deferred"
    handoff = _apply_parked_ci(gen, "parked_ci")
    if handoff is not None:
        return handoff
    attested = runtime.provider.handoff_attested(order, sha)
    # The PR can have another base by now, and its old one may be gone.
    base_ref = (live or {}).get("base_ref") or order.base_ref
    required = runtime.provider.required_checks(repo, base_ref.removeprefix("refs/heads/"))
    try:
        generation = runtime.provider.ci_generation(repo, sha)
        green = (
            attested is True and generation.green and required is not None
            and required.permits_green(generation.effective_checks)
        )
    except PRRemediationDeferred:
        generation = None
        green = False
    # Only a proven failure is a reason to rebuild. Missing attestation, an
    # unproven generation or a required check without success waits,
    # bounded by the park deadline.
    charge = attested is True and generation is not None and bool(generation.failed)
    if charge:
        phase = "queued"
    elif green:
        # Report before settling: nothing observes a terminal owner again, so a
        # crash in between would lose the comment. It is true even after a reset.
        with contextlib.suppress(PRPublishDeferred):
            _comment(gen, f"ci-green-{sha}", f"Hosted CI is green for `{sha}`.")
        phase = "terminal"
    else:
        phase = "queued" if row["ci"]["deadline"] <= runtime.clock() else "parked_ci"

    # Recheck for attachments when applying the verdict: one may have arrived
    # while the provider reads were in progress.
    return _apply_parked_ci(gen, phase, charge=charge) or "deferred"


def _apply_parked_ci(gen: _Generation, phase: str, *, charge: bool = False) -> str | None:
    """Offer a handover before applying the CI verdict. None means it is still pending."""
    sha = gen.row["ci"]["head"]
    green = phase == "terminal"
    snapshot = read_pr_ledger(gen.runtime.home)
    attachments = tuple(snapshot["prs"][gen.key]["attachments"])
    proofs = gen._review_handoff_proofs(sha, snapshot) if attachments else frozenset()
    handoff = dict(yield_to_review_at=sha, proven_receipts=proofs, expected_attachments=attachments)
    if attachments or phase != "parked_ci":
        # CI and receipt history are about a commit, not the branch. Read the
        # tip last: the PR read can still show a commit that was reset away.
        tip = _head_tip(gen.runtime, gen.order)
        if tip is None:
            # Nothing is consumed without the tip. A note or an expired review
            # cannot take over, so it must not hold back the other verdicts.
            row = snapshot["prs"][gen.key]
            if green or _attached_review_at_head(snapshot, row, sha, int(time.time()), proofs) is not None:
                return "deferred"
            handoff = dict(expected_attachments=attachments)
        elif tip != sha:
            return _observe_parked_move(gen, tip, snapshot)

    if phase == "queued":
        return _readmit_parked(gen, charge=charge, **handoff)
    updates = {"ci": {**gen.row["ci"], "outcome": "green"}} if green else {}
    try:
        if gen.update(phase, **handoff, **updates):
            return "review_requested"
    except PRAttachmentsChanged:
        # A new reminder may have observed a reset after our branch read.
        return "deferred"
    return "green" if green else None


def _observe_parked_move(gen: _Generation, tip: str, snapshot: dict[str, Any]) -> str:
    """Settle a published repair only when a trusted move preserves it."""
    sha = gen.row["ci"]["head"]
    try:
        # A reset can point to an exact commit we already have while the PR
        # ref still lags. Otherwise publication fetches and verifies the tip.
        _resolve(gen.mirror, tip)
    except (PRPublishDeferred, OSError, subprocess.SubprocessError):
        fetched = False
    else:
        fetched = True
    try:
        _trusted_move(gen, sha, tip, fetched=fetched)
    except PRPublishRefused:
        return _readmit_parked(gen)
    except PRPublishDeferred:
        return _readmit_parked(gen) if gen.row["ci"]["deadline"] <= gen.runtime.clock() else "deferred"

    attachments = tuple(snapshot["prs"][gen.key]["attachments"])
    proofs = gen._review_handoff_proofs(tip, snapshot) if attachments else frozenset()
    # Ancestry, updater and receipt reads can outlast the observed tip.
    latest = _head_tip(gen.runtime, gen.order)
    if latest is None and gen.row["ci"]["deadline"] <= gen.runtime.clock():
        return _readmit_parked(gen)
    if latest != tip:
        return "deferred"  # The next observation judges the newer tip.
    try:
        if gen.update("terminal", yield_to_review_at=sha, superseded_by=tip,
                      proven_receipts=proofs, expected_attachments=attachments):
            return "review_requested"
    except PRAttachmentsChanged:
        return "deferred"
    return "superseded"


def _readmit_parked(gen: _Generation, *, charge: bool = False, **handoff: Any) -> str:
    """Readmit a parked owner; only a charged failure can exhaust the retry budget."""
    exhausted = charge and gen.row["charged"] + 1 >= MAX_GENERATIONS
    fallback = exhausted and bool(gen.row["members"])
    try:
        if gen.update(
            "terminal" if exhausted and not fallback else "queued",
            disposition="stale" if exhausted and not fallback else "consumed",
            charge=charge, standalone_fallback=fallback, **handoff,
        ):
            return "review_requested"
    except PRAttachmentsChanged:
        return "deferred"
    except PRControlError:
        return "readmitted"
    if charge and gen.row["members"]:
        _batch_retry_comment(gen, "hosted CI failed", fallback=fallback)
    elif exhausted:
        sha = gen.row["ci"]["head"]
        with contextlib.suppress(PRPublishDeferred):
            _comment(gen, f"refused-ci-{gen.generation}", (
                f"Hosted CI failed after the last attempt for the published remediation `{sha}`. "
                "Worklink stopped retrying."
            ))
    return "readmitted"


async def _finish_builder_task(task: asyncio.Task) -> asyncio.CancelledError | None:
    """Wait for the task without forwarding caller cancellation into admission or release."""
    cancelled = None
    while not task.done():
        try:
            await asyncio.wait((task,))
        except asyncio.CancelledError as exc:
            cancelled = exc
    return cancelled


def production_runtime(home: Path, repo: Path) -> tuple[PRPublishRuntime, Any, int, dict[str, Any]]:
    """Wire the real daemon builder, path-addressed gate executor and GitHub provider."""
    from ..forge import GitHubPRPublishProvider
    from ..server import controller_identity_now
    from .autonomy import make_claims, worklink_defaults
    from .backends.base import SessionAdmissionCancelled, SessionAdmissionError
    from .backends.opencode import OpenCodeBackend
    from .backends.registry import BackendRegistry, WorklinkConfig
    from .compute import ComputeCleanupError, LocalSubprocessComputeBackend, OpenCodeDaemonComputeBackend
    from .identities import get_identities
    from .lease_wait import BuilderDeadlineExceeded

    token = os.environ.get("GITHUB_TOKEN", "")
    identity = controller_identity_now()
    if not token or not identity:
        raise RuntimeError("PR publication requires a GitHub token and a verified controller identity")
    backend = BackendRegistry(WorklinkConfig.load(home / "worklink.yaml")).get("opencode")
    if not isinstance(backend, OpenCodeBackend):
        raise RuntimeError("PR remediation requires the ordinary OpenCode leaf backend")

    async def builder(prepared: PreparedPRRemediation) -> ComputeResult:
        compute = OpenCodeDaemonComputeBackend(
            report_home=home, pr_remediation_continuation=prepared.continuation,
            prior_lease_credit_s=prepared.prior_lease_credit_s,
        )
        started = time.monotonic()
        admission = asyncio.create_task(compute.launch(prepared.spec))
        cancelled = await _finish_builder_task(admission)
        try:
            handle = admission.result()
        except (SessionAdmissionError, BuilderDeadlineExceeded) as exc:
            if cancelled is None:
                raise
            if isinstance(exc, SessionAdmissionError):
                error = SessionAdmissionCancelled(exc.handle, uncertain=exc.uncertain, generation=exc.launch_generation)
                error.quiescent = exc.quiescent
                raise error from cancelled
            if exc.handle is not None and not exc.quiescent:
                raise _BuilderCleanupCancelled(exc.handle) from cancelled
            raise cancelled
        except Exception:
            if cancelled is not None:
                raise cancelled
            raise
        result = None
        deadline = None
        try:
            if cancelled is not None:
                raise cancelled
            result = await compute.wait(handle, prepared.spec.timeout_s)
            elapsed = result.run_duration_s or (time.monotonic() - started)
        except asyncio.CancelledError as exc:
            cancelled = exc
            raise
        except BuilderDeadlineExceeded as exc:
            deadline = exc
            raise
        except ComputeCleanupError as exc:
            if not prepared.continuation or exc.builder_timeout is None:
                raise
            deadline = BuilderDeadlineExceeded(exc.builder_timeout)
            raise deadline from exc
        finally:
            cleanup = asyncio.create_task(compute.cleanup(handle))
            cancelled = await _finish_builder_task(cleanup) or cancelled
            try:
                cleanup.result()
            except (Exception, asyncio.CancelledError) as exc:
                if cancelled is not None or isinstance(exc, asyncio.CancelledError):
                    raise _BuilderCleanupCancelled(handle) from exc
                if (deadline is None and prepared.continuation and result is not None
                        and result.timed_out and result.builder_timeout is not None):
                    deadline = BuilderDeadlineExceeded(result.builder_timeout)
                if deadline is not None:
                    deadline.handle = handle
                    raise deadline from exc
                if isinstance(exc, ComputeCleanupError):
                    raise
                raise ComputeCleanupError(handle, type(exc).__name__) from exc
            if cancelled is not None:
                raise _BuilderCleanupCancelled(handle, quiescent=True) from cancelled
            if deadline is not None:
                deadline.quiescent = True
        return replace(result, run_duration_s=elapsed)

    origin = _git(repo, "config", "--get", "remote.origin.url").stdout.strip()
    metadata = home / ".mimir" / "cultivate" / "pr-publication"
    metadata.mkdir(mode=0o700, parents=True, exist_ok=True)
    runtime = PRPublishRuntime(
        home=home, provider=GitHubPRPublishProvider(token, home=home), backend=backend, builder=builder,
        gate_compute=LocalSubprocessComputeBackend.for_path_checkout(get_identities().worklink_uid),
        origin_url=origin, identity_repo=repo, metadata_root=metadata,
    )
    return runtime, make_claims(home, agent_id="worklink-pr-drain"), worklink_defaults(home).max_concurrent, identity


async def run_drain(runtime: PRPublishRuntime, *, claims: Any, cap: int,
                    controller_identity: dict[str, Any]) -> str | None:
    return await drain(runtime, claims=claims, cap=cap, controller_identity=controller_identity)


def drain_needed(home: Path) -> bool:
    """Kick for non-terminal PR owners, or when the lock prevents checking."""
    try:
        state = read_pr_ledger(home, blocking=False)
    except BlockingIOError:
        # Let the detached drain wait for the lock and check for work itself.
        return True
    return any(row["owner_kind"] == "pr" and row["phase"] != "terminal" for row in state["prs"].values())


async def drain(runtime: PRPublishRuntime, *, claims: Any, cap: int, controller_identity: dict[str, Any]) -> str | None:
    """One ready-queue kick: recover, observe CI, then start each eligible PR at most once."""
    await recover_orphaned_owners(runtime)
    observe_parked_ci(runtime)
    outcome = None
    started = set()
    while (armed := arm_next_pr(runtime, claims=claims, cap=cap, controller_identity=controller_identity,
                                skip_prs=started)) is not None:
        key, row = armed
        started.add(key)
        with owner_lock(runtime.home, key) as held:
            if not held:
                continue
            outcome = await run_generation(runtime, key, row)
    return outcome
