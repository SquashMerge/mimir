"""Cultivate's owner-bound repo and pull-request action vocabulary."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
import hashlib
import json
import os
import re
from pathlib import Path
import selectors
import signal
import subprocess
import threading
import time
from types import MappingProxyType
from typing import TYPE_CHECKING
from urllib.parse import quote

from mimir.tool_descriptors import (
    ResultOriginKind, SinkCategory, ToolDescriptor, _argument_payload, _fixed_target, _generic_target,
)
from mimir.plugins.registry import TrustedScopeConstructors

if TYPE_CHECKING:
    from mimir.access_control import RepoPRScopeResolution
    from mimir.models import AuthContext
    from mimir.plugins.registry import PolicyRegistrar
    from mimir.pollers import GithubPRHandoff, GithubPRReviewBinding
    from .repository import PRCheckoutLease, _RepoTestRetry
    from .worklink.compute import PRRemediationCILimit


class RepoPRScopeProvenance(StrEnum):
    POLLER_PAYLOAD = "poller_payload"
    SERVER_DISCOVERED = "server_discovered"


class RepoPRAction(StrEnum):
    INSPECT = "repo.inspect"
    CHECKOUT = "repo.checkout"
    TEST = "repo.test"
    WRITE = "repo.write"
    COMMIT = "repo.commit"
    PUSH = "repo.push"
    PR_COMMENT = "pr.comment"
    PR_EDIT = "pr.edit"
    PR_REREQUEST = "pr.rerequest"
    PR_REVIEW = "pr.review"


@dataclass(frozen=True)
class RepoPRActionScope:
    """Immutable server-issued authority for actions on one observed PR state."""

    provenance: RepoPRScopeProvenance
    canonical_repo: str
    canonical_root: str
    canonical_origin: str
    principal: str
    event_type: str
    allowed_operations: frozenset[str]
    pr_number: int
    head_repo: str
    head_remote: str
    destination_ref: str
    observed_head_sha: str
    base_ref: str
    observed_base_sha: str
    checkout_ref: str | None = None
    pull_request_author: str | None = None
    owner: str = "cultivate"
    pinned_review: bool = False
    pr_handoff: GithubPRHandoff | None = None
    pr_control_home: str | None = None
    scope_id: str = field(init=False)

    def __post_init__(self) -> None:
        provenance = RepoPRScopeProvenance(self.provenance)
        object.__setattr__(self, "provenance", provenance)
        if not isinstance(self.allowed_operations, frozenset):
            raise TypeError("allowed_operations must be a frozenset")
        unknown_actions = self.allowed_operations - frozenset(action.value for action in RepoPRAction)
        if unknown_actions:
            raise ValueError("unsupported repo/PR action")
        authority = {
            "provenance": self.provenance,
            "canonical_repo": self.canonical_repo,
            "canonical_root": self.canonical_root,
            "canonical_origin": self.canonical_origin,
            "principal": self.principal,
            "event_type": self.event_type,
            "allowed_operations": sorted(self.allowed_operations),
            "pr_number": self.pr_number,
            "head_repo": self.head_repo,
            "head_remote": self.head_remote,
            "destination_ref": self.destination_ref,
            "observed_head_sha": self.observed_head_sha,
            "base_ref": self.base_ref,
            "observed_base_sha": self.observed_base_sha,
        }
        if self.checkout_ref is not None:
            authority["checkout_ref"] = self.checkout_ref
        if self.pull_request_author is not None:
            authority["pull_request_author"] = self.pull_request_author
        if self.pinned_review:
            if self.checkout_ref != f"refs/pull/{self.pr_number}/head" or not self.allowed_operations <= _REVIEW_ACTIONS:
                raise ValueError("pinned PR scopes are review only")
            authority["pinned_review"] = True
        if self.pr_handoff is not None:
            from mimir.pollers import GithubPRHandoff, GithubPRHead

            if (
                not self.pinned_review or type(self.pr_handoff) is not GithubPRHandoff
                or self.pr_handoff.head != GithubPRHead(
                    self.canonical_repo, self.pr_number, self.pull_request_author,
                    self.head_repo, self.head_ref, self.observed_head_sha,
                )
                or self.pr_handoff.recipient != self.principal.casefold()
                or not self.pr_control_home or not Path(self.pr_control_home).is_absolute()
            ):
                raise ValueError("PR handoff must bind the exact pinned scope")
            authority["pr_handoff"] = asdict(self.pr_handoff)
            authority["pr_control_home"] = self.pr_control_home
        encoded = json.dumps(authority, sort_keys=True, separators=(",", ":")).encode()
        object.__setattr__(self, "scope_id", hashlib.sha256(encoded).hexdigest())

    @property
    def head_ref(self) -> str:
        return self.destination_ref.removeprefix("refs/heads/")


@dataclass(frozen=True)
class InterruptedPROperation:
    """Turn-local evidence, never reconstructed from a stranded checkout."""

    scope_id: str
    lease_identity: tuple[str, str]
    turn_nonce: str
    observed_head: str
    observed_base: str
    base_ref: str
    target: str
    original_head: str
    kind: str


@dataclass(frozen=True)
class RepoReviewState:
    """Immutable PR authority plus typed checkout-lease and execution evidence."""

    action_scope: RepoPRActionScope
    dispatch_binding: GithubPRReviewBinding | None = field(default=None, repr=False, compare=False)
    ci_remediation_limit: PRRemediationCILimit | None = field(default=None, init=False, repr=False, compare=False)
    ci_unrelated_probe: tuple[str, tuple[str, ...], tuple[str, ...], tuple[str, ...]] | None = field(
        default=None, init=False, repr=False, compare=False,
    )
    checkout_recovery_notices: list[dict[str, str]] = field(
        default_factory=list, init=False, repr=False, compare=False,
    )
    checked_out: bool = field(default=False, init=False, compare=False)
    checkout_lease: object = field(default=None, init=False, repr=False, compare=False)
    checkout_cleanup_deferred: bool = field(default=False, init=False, repr=False, compare=False)
    pinned_checkout_refused: bool = field(default=False, init=False, repr=False, compare=False)
    detached_review_lease: object = field(default=None, init=False, repr=False, compare=False)
    git_expected_head: str | None = field(default=None, init=False, repr=False, compare=False)
    full_tested_head: str | None = field(default=None, init=False, repr=False, compare=False)
    # Host-only proof of passed legs from an incomplete background run.
    _repo_test_retry: _RepoTestRetry | None = field(default=None, init=False, repr=False, compare=False)
    conflict_evidence_head: str | None = field(default=None, init=False, repr=False, compare=False)
    conflict_merge: object = field(default=None, init=False, repr=False, compare=False)
    interrupted_operation: InterruptedPROperation | None = field(
        default=None, init=False, repr=False, compare=False,
    )
    # Host-only progress for this repair (including a repo_test continuation).
    verified_merge_base: str | None = field(default=None, init=False, repr=False, compare=False)
    base_merge_advances: int = field(default=0, init=False, repr=False, compare=False)
    remerge_needs_test: bool = field(default=False, init=False, repr=False, compare=False)
    remerge_tested_head: str | None = field(default=None, init=False, repr=False, compare=False)
    # Host-only evidence for the current repair commit in this lease. Keep
    # unavailable lanes separate from results of actual suite invocations.
    _remediation_test_results: dict[tuple[str, tuple[str, ...]], str] = field(
        default_factory=dict, init=False, repr=False, compare=False,
    )
    _remediation_unavailable_lanes: set[str] = field(
        default_factory=set, init=False, repr=False, compare=False,
    )
    # Host-only evidence, never reconstructed from checkout metadata. The last
    # element anchors subsequent clean commits; the prefix binds the exact lease
    # and the original forge observations (not the rewritten local head).
    _scoped_rebase: tuple[tuple[object, ...], str] | None = field(
        default=None, init=False, repr=False, compare=False,
    )
    _author_attestation_verdicts: dict[tuple[str, str], tuple[bool, str]] = field(
        default_factory=dict, init=False, repr=False, compare=False,
    )
    _author_attestation_lock: object = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False,
    )
    # Host-only (head, review ID) receipts from successful same-turn requests.
    rerequested_reviews: dict[str, tuple[str, str]] = field(
        default_factory=dict, init=False, repr=False, compare=False,
    )

    @property
    def repo(self) -> str:
        return self.action_scope.canonical_repo

    @property
    def pr_number(self) -> int:
        return self.action_scope.pr_number

    @property
    def head_ref(self) -> str:
        return self.action_scope.head_ref

    @property
    def root(self) -> str:
        lease = self.checkout_lease
        if lease is not None and getattr(lease, "is_active", False):
            return str(lease.path)
        if self.action_scope.pinned_review:
            return ""  # An inactive pinned checkout is not the canonical worktree.
        return self.action_scope.canonical_root

    def attach_checkout_lease(self, lease: object) -> None:
        if (
            getattr(lease, "scope_id", None) != self.action_scope.scope_id
            or getattr(lease, "owner", None) != self.action_scope.principal
            or not getattr(lease, "is_active", False)
        ):
            raise ValueError("checkout lease does not match review scope")
        object.__setattr__(self, "checkout_lease", lease)
        object.__setattr__(self, "checked_out", True)
        object.__setattr__(self, "git_expected_head", self.action_scope.observed_head_sha.lower())
        object.__setattr__(self, "interrupted_operation", None)
        object.__setattr__(self, "_scoped_rebase", None)
        object.__setattr__(self, "conflict_merge", None)
        self._remediation_test_results.clear()
        self._remediation_unavailable_lanes.clear()

    def record_git_head(self, scope_id: str, head: str) -> None:
        lease = self.checkout_lease
        normalized = head.lower()
        if (
            lease is None
            or scope_id != self.action_scope.scope_id
            or getattr(lease, "scope_id", None) != scope_id
            or not getattr(lease, "is_active", False)
            or len(normalized) != 40
            or any(character not in "0123456789abcdef" for character in normalized)
        ):
            raise ValueError("Git HEAD update does not match active review scope")
        object.__setattr__(self, "git_expected_head", normalized)
        object.__setattr__(self, "full_tested_head", None)
        object.__setattr__(self, "remerge_tested_head", None)
        object.__setattr__(self, "conflict_evidence_head", None)
        self._remediation_test_results.clear()
        self._remediation_unavailable_lanes.clear()
        with self._author_attestation_lock:
            self._author_attestation_verdicts.clear()

    def author_attestation_verdict(self, head: str, verify: Callable[[], tuple[bool, str]]) -> tuple[bool, str]:
        key = (self.action_scope.scope_id, head.lower())
        with self._author_attestation_lock:
            cached = self._author_attestation_verdicts.get(key)
            if cached is not None:
                return cached
            verdict = verify()
            self._author_attestation_verdicts[key] = verdict
            return verdict

    def record_full_test(self, scope_id: str, head: str) -> None:
        self._record_checkout_proof(scope_id, head, "full_tested_head")

    def record_remerge_test(self, scope_id: str, head: str) -> None:
        self._record_checkout_proof(scope_id, head, "remerge_tested_head")

    def record_conflict_evidence(self, scope_id: str, head: str) -> None:
        self._record_checkout_proof(scope_id, head, "conflict_evidence_head")

    def _record_checkout_proof(self, scope_id: str, head: str, field_name: str) -> None:
        lease = self.checkout_lease
        normalized = head.lower()
        if (
            lease is None
            or scope_id != self.action_scope.scope_id
            or getattr(lease, "scope_id", None) != scope_id
            or not getattr(lease, "is_active", False)
            or normalized != self.git_expected_head
        ):
            raise ValueError("checkout proof does not match the current scoped HEAD")
        object.__setattr__(self, field_name, normalized)

    def revoke_checkout_lease(self, lease: object) -> None:
        if self.detached_review_lease is lease:
            object.__setattr__(self, "detached_review_lease", None)
        if self.checkout_lease is lease:
            object.__setattr__(self, "checkout_cleanup_deferred", False)
            object.__setattr__(self, "checkout_lease", None)
            object.__setattr__(self, "checked_out", False)
            object.__setattr__(self, "git_expected_head", None)
            object.__setattr__(self, "full_tested_head", None)
            object.__setattr__(self, "conflict_evidence_head", None)
            object.__setattr__(self, "interrupted_operation", None)
            object.__setattr__(self, "_scoped_rebase", None)
            object.__setattr__(self, "conflict_merge", None)
            self._remediation_test_results.clear()
            self._remediation_unavailable_lanes.clear()

    def defer_checkout_cleanup(self) -> None:
        """Keep the parent's lease live until host turn-end cleanup."""
        object.__setattr__(self, "checkout_cleanup_deferred", True)

    def refuse_pinned_checkout(self) -> None:
        object.__setattr__(self, "pinned_checkout_refused", True)
        lease = self.checkout_lease
        if lease is not None:
            lease.revoke()
            self.revoke_checkout_lease(lease)
            object.__setattr__(self, "detached_review_lease", lease)


@dataclass(frozen=True)
class RepoPRScopeRegistry:
    """Immutable per-turn registry of independently checked-out PR scopes."""

    review_states: tuple[RepoReviewState, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.review_states, tuple):
            raise TypeError("review_states must be a tuple")
        targets: set[tuple[str, int]] = set()
        for state in self.review_states:
            if not isinstance(state, RepoReviewState):
                raise TypeError("review_states must contain RepoReviewState values")
            target = (state.repo.lower(), state.pr_number)
            if target in targets:
                raise ValueError("duplicate pull-request scope target")
            targets.add(target)

    @property
    def action_scopes(self) -> tuple[RepoPRActionScope, ...]:
        return tuple(state.action_scope for state in self.review_states)

    def resolve(self, repository: object, pull_request: object) -> RepoReviewState | None:
        if (
            not isinstance(repository, str)
            or not repository
            or not isinstance(pull_request, int)
            or isinstance(pull_request, bool)
        ):
            return None
        target = (repository.lower(), pull_request)
        return next(
            (state for state in self.review_states if (state.repo.lower(), state.pr_number) == target),
            None,
        )

    def resolve_checkout_path(self, path: object) -> RepoReviewState | None:
        if not isinstance(path, (str, Path)):
            return None
        candidate = Path(path)
        if not candidate.is_absolute() or ".." in candidate.parts:
            return None
        try:
            resolved = candidate.resolve(strict=False)
        except (OSError, RuntimeError):
            return None
        for state in self.review_states:
            lease = state.checkout_lease
            if (
                lease is None
                or not getattr(lease, "is_active", False)
                or getattr(lease, "scope_id", None) != state.action_scope.scope_id
                or getattr(lease, "owner", None) != state.action_scope.principal
            ):
                continue
            try:
                lease_root = Path(lease.lease_root).resolve(strict=True)
                checkout = Path(lease.path).resolve(strict=True)
                if checkout.parent != lease_root or checkout == lease_root:
                    continue
                resolved.relative_to(checkout)
            except (OSError, RuntimeError, ValueError):
                continue
            return state
        return None


@dataclass(frozen=True)
class RetainedFactoryScope:
    """Server-derived authority for one retained factory incident."""

    issue_id: int
    signature: str
    occurrence_id: str
    run_id: str
    attempt: int
    session: str
    repository: str
    branch: str
    sandbox: str
    scope_id: str = field(init=False)

    def __post_init__(self) -> None:
        if (
            not isinstance(self.issue_id, int)
            or isinstance(self.issue_id, bool)
            or self.issue_id < 1
            or not isinstance(self.attempt, int)
            or isinstance(self.attempt, bool)
            or self.attempt < 1
            or any(
                not isinstance(value, str) or not value or "\x00" in value
                for value in (
                    self.signature, self.occurrence_id, self.run_id, self.session,
                    self.repository, self.branch, self.sandbox,
                )
            )
            or not Path(self.sandbox).is_absolute()
        ):
            raise ValueError("retained factory scope identity is invalid")
        authority = {
            "issue_id": self.issue_id, "signature": self.signature,
            "occurrence_id": self.occurrence_id, "run_id": self.run_id,
            "attempt": self.attempt, "session": self.session,
            "repository": self.repository, "branch": self.branch,
            "sandbox": self.sandbox,
        }
        encoded = json.dumps(authority, sort_keys=True, separators=(",", ":")).encode()
        object.__setattr__(self, "scope_id", hashlib.sha256(encoded).hexdigest())

    def resolve_path(self, path: object, *, strict: bool = False) -> Path | None:
        if not isinstance(path, (str, Path)):
            return None
        candidate = Path(path)
        if not candidate.is_absolute() or ".." in candidate.parts:
            return None
        try:
            root = Path(self.sandbox).resolve(strict=True)
            resolved = candidate.resolve(strict=strict)
            relative = resolved.relative_to(root)
        except (OSError, RuntimeError, ValueError):
            return None
        return resolved if relative.parts else None


@dataclass
class ServerDiscoveredPRStates:
    """Per-turn cache of review states derived from live provider snapshots."""

    _states: dict[tuple[str, int], RepoReviewState] = field(default_factory=dict, init=False, repr=False)
    _lock: object = field(default_factory=threading.Lock, init=False, repr=False)
    _remint_attempts: set[tuple[str, int]] = field(default_factory=set, init=False, repr=False)
    _refusals: dict[tuple[str, int], str] = field(default_factory=dict, init=False, repr=False)
    _escalation_states: dict[tuple[str, int], RepoReviewState] = field(default_factory=dict, init=False, repr=False)

    def remember_escalation_scope(self, scope: RepoPRActionScope) -> None:
        with self._lock:
            self._escalation_states[(scope.canonical_repo, scope.pr_number)] = RepoReviewState(scope)

    @property
    def escalation_states(self) -> tuple[RepoReviewState, ...]:
        """Host-bound scopes retained after discovery/write authority refuses."""
        with self._lock:
            return tuple(self._escalation_states.values())

    def resolve_for_tool(self, tool_name: str, repository: str, pull_request: int) -> RepoReviewState | None:
        state = self.resolve(repository, pull_request)
        if state is None and tool_name == "unsupported_operation":
            with self._lock:
                return self._escalation_states.get((repository.lower(), pull_request))
        return state

    @property
    def review_states(self) -> tuple[RepoReviewState, ...]:
        with self._lock:
            return tuple(self._states.values())

    def resolve(self, repository: str, pull_request: int) -> RepoReviewState | None:
        with self._lock:
            return self._states.get((repository.lower(), pull_request))

    def resolve_checkout_path(self, path: object) -> RepoReviewState | None:
        return RepoPRScopeRegistry(self.review_states).resolve_checkout_path(path)

    def remember(self, state: RepoReviewState) -> RepoReviewState:
        target = (state.repo.lower(), state.pr_number)
        with self._lock:
            return self._states.setdefault(target, state)

    def refresh_heartbeat_base(
        self, previous: RepoReviewState, scope: RepoPRActionScope,
    ) -> RepoReviewState:
        """Replace consumed inputs only before a checkout has acquired evidence."""
        from mimir.access_control import heartbeat_cached_scope_refusal

        if (
            scope.event_type != "heartbeat_pr_maintenance"
            or heartbeat_cached_scope_refusal(previous.action_scope, scope) is not None
            or previous.checked_out
        ):
            raise ValueError("heartbeat base refresh requires unchanged authority without a checkout")
        target = (scope.canonical_repo, scope.pr_number)
        with self._lock:
            current = self._states.get(target)
            if current is not None and current is not previous:
                return current
            state = RepoReviewState(scope)
            self._states[target] = state
            return state

    def refusal(self, repository: str, pull_request: int) -> str | None:
        with self._lock:
            return self._refusals.get((repository.lower(), pull_request))

    def remember_refusal(self, repository: str, pull_request: int, refusal: str) -> str:
        target = (repository.lower(), pull_request)
        with self._lock:
            return self._refusals.setdefault(target, refusal)

    def begin_remint(self, repository: str, pull_request: int) -> bool:
        target = (repository.lower(), pull_request)
        with self._lock:
            if target in self._remint_attempts:
                return False
            self._remint_attempts.add(target)
            return True

    def remember_remint(self, original: RepoReviewState, state: RepoReviewState) -> RepoReviewState:
        target = (original.repo.lower(), original.pr_number)
        replacement_target = (state.repo.lower(), state.pr_number)
        if (
            target != replacement_target
            or original.action_scope.pinned_review
            or state.action_scope.pinned_review
            or original.action_scope.event_type not in {"pr_changes_requested_stale", "pr_ci_failure"}
            or state.action_scope.event_type != original.action_scope.event_type
            or state.action_scope.provenance != RepoPRScopeProvenance.SERVER_DISCOVERED
        ):
            raise ValueError("reminted review scope does not match original remediation target")
        with self._lock:
            if target not in self._remint_attempts:
                raise ValueError("reminted review scope was not reserved")
            return self._states.setdefault(target, state)


@dataclass
class ServerDiscoveredPRScopeStore:
    """Agent-owned immutable scope snapshots available to later turns."""

    _scopes: dict[tuple[str, int], RepoPRActionScope] = field(default_factory=dict, init=False, repr=False)
    _lock: object = field(default_factory=threading.Lock, init=False, repr=False)

    def resolve(self, repository: object, pull_request: object) -> RepoPRActionScope | None:
        if (
            not isinstance(repository, str)
            or not repository
            or not isinstance(pull_request, int)
            or isinstance(pull_request, bool)
        ):
            return None
        with self._lock:
            return self._scopes.get((repository.lower(), pull_request))

    def remember_server_discovery(self, scope: RepoPRActionScope) -> None:
        if (
            not isinstance(scope, RepoPRActionScope)
            or scope.provenance != RepoPRScopeProvenance.SERVER_DISCOVERED
        ):
            raise ValueError("only server-discovered pull-request scopes can be stored")
        target = (scope.canonical_repo, scope.pr_number)
        with self._lock:
            self._scopes[target] = scope

    def discard(
        self, repository: str, pull_request: int, *, expected_scope: RepoPRActionScope,
    ) -> None:
        target = (repository.lower(), pull_request)
        with self._lock:
            if self._scopes.get(target) is expected_scope:
                self._scopes.pop(target, None)


_REMEDIATION_ACTIONS = frozenset({
    RepoPRAction.INSPECT.value, RepoPRAction.CHECKOUT.value,
    RepoPRAction.TEST.value, RepoPRAction.WRITE.value,
    RepoPRAction.COMMIT.value, RepoPRAction.PUSH.value,
    RepoPRAction.PR_COMMENT.value, RepoPRAction.PR_EDIT.value,
    RepoPRAction.PR_REREQUEST.value,
})
_REVIEW_ACTIONS = frozenset({
    RepoPRAction.INSPECT.value, RepoPRAction.CHECKOUT.value,
    RepoPRAction.TEST.value, RepoPRAction.PR_REVIEW.value,
    RepoPRAction.PR_COMMENT.value,
})


def _live_base_sha(repo: str, base_ref: str) -> str | None:
    """Resolve server-discovered remediation independently of PR base.sha."""
    from mimir.pollers import _github_api_attestation

    result = _github_api_attestation(
        f"repos/{repo}/git/ref/heads/{quote(base_ref, safe='')}",
        os.environ.get("GITHUB_TOKEN", ""),
    )
    tip = result[1] if result is not None and result[0] == 200 else None
    obj = tip.get("object") if isinstance(tip, dict) else None
    sha = obj.get("sha") if isinstance(obj, dict) else None
    if (
        isinstance(tip, dict) and tip.get("ref") == f"refs/heads/{base_ref}"
        and isinstance(obj, dict) and obj.get("type") == "commit"
        and isinstance(sha, str) and re.fullmatch(r"[0-9a-fA-F]{40}", sha)
    ):
        return sha.lower()
    return None


def issue_repo_scope(
    *, is_remediation: bool, **fields: object,
) -> RepoPRActionScope | RepoPRScopeResolution:
    """Preserve remediation grants, including body edits on others' PRs.

    CI-only repairs exclude edit/re-request grants unless an own PR has an
    unresolved trusted changes request. The live lookup fails closed without
    interpreting reviewer prose. Ready has its own exact-authorship guard.
    """
    if fields.get("pinned_review") is True:
        return RepoPRActionScope(allowed_operations=_REVIEW_ACTIONS, **fields)
    if (
        is_remediation
        and fields.get("provenance") == RepoPRScopeProvenance.SERVER_DISCOVERED
        and fields.get("event_type") not in {"pr_mergeability_conflicting", "pr_mergeability_rebase"}
    ):
        base = _live_base_sha(fields["canonical_repo"], fields["base_ref"])
        if base is None:
            from mimir.access_control import RepoPRScopeResolution
            from mimir.event_logger import log_event_sync

            try:
                log_event_sync(
                    "github_base_tip_unavailable",
                    repo=fields["canonical_repo"], number=fields["pr_number"],
                    base_ref=fields["base_ref"], trigger_event_type=fields["event_type"],
                )
            except RuntimeError:
                # Standalone callers may not initialize the process logger.
                pass
            return RepoPRScopeResolution(refusal_reason=(
                "pull-request operation deferred: live base tip for "
                f"{fields['base_ref']} unavailable; the next event for this PR "
                "re-resolves it (no action needed)"
            ))
        fields["observed_base_sha"] = base
    own_remediation = (
        is_remediation
        and fields.get("pull_request_author") == fields.get("principal")
        and bool(fields.get("principal"))
    )
    allowed = _REMEDIATION_ACTIONS if is_remediation else _REVIEW_ACTIONS
    if is_remediation:
        from .pr_write_retirement import write_retirement_active

        if write_retirement_active():
            # Retired: no write-capable PR scope is minted. The turn keeps the
            # review-only checkout and forge tools; Worklink makes the change.
            return RepoPRActionScope(allowed_operations=_REVIEW_ACTIONS, **fields)
    # Non-CI remediation keeps its existing body-edit grants regardless of
    # authorship; pr_mark_ready enforces own-PR authorship at the tool boundary.
    if is_remediation and fields.get("event_type") == "pr_ci_failure":
        from .forge import has_trusted_changes_request

        candidate = RepoPRActionScope(allowed_operations=allowed, **fields)
        if not own_remediation or not has_trusted_changes_request(candidate):
            allowed -= {RepoPRAction.PR_EDIT.value, RepoPRAction.PR_REREQUEST.value}
    return RepoPRActionScope(allowed_operations=frozenset(allowed), **fields)


@dataclass(frozen=True)
class CultivateState:
    """Owner-scoped turn state; these references alone confer no authority."""

    repo_pr_scope_registry: RepoPRScopeRegistry | None = None
    repo_review_state: RepoReviewState | None = None
    repo_pr_action_scope: RepoPRActionScope | None = None
    server_discovered_pr_states: ServerDiscoveredPRStates | None = None
    server_discovered_pr_scope_store: ServerDiscoveredPRScopeStore | None = None
    retained_factory_scope: RetainedFactoryScope | None = None
    retained_factory_scope_refusal: str | None = None
    ci_run_targets: frozenset[tuple[str, int]] = frozenset()
    ci_branch_targets: frozenset[tuple[str, str, int | None]] = frozenset()
    tracker_issue_targets: frozenset[tuple[str, str, str]] = frozenset()

    @classmethod
    def project_trusted_auth(cls, auth: object) -> CultivateState | None:
        """Copy only host-issued ingress fields, never plugin or tool arguments."""
        values = {
            name: object.__getattribute__(auth, name)
            for name in cls.__dataclass_fields__
        }
        service = object.__getattribute__(auth, "service_authority")
        if (
            object.__getattribute__(auth, "trigger") == "scheduled_tick"
            and getattr(service, "authority_profile", None) not in {"github", "heartbeat"}
            and values["repo_pr_scope_registry"] is None
            and values["repo_review_state"] is None
            and values["repo_pr_action_scope"] is None
            and not getattr(values["server_discovered_pr_states"], "review_states", ())
            and values["retained_factory_scope"] is None
            and not values["ci_run_targets"]
            and not values["ci_branch_targets"]
            and not values["tracker_issue_targets"]
        ):
            return None
        return cls(**values)


def register_action_protocol(
    registrar: PolicyRegistrar, validate_scope: Callable[..., bool], *,
    checkout_tool: str | None = None,
) -> None:
    """Bind the vocabulary and grant validator to this selected registrar."""
    registrar.register_scoped_action(
        RepoPRAction, validate_scope, checkout_action=RepoPRAction.CHECKOUT,
        live_lease=_live_scoped_pr_lease, checkout_tool=checkout_tool,
        trusted_scope=TrustedScopeConstructors(
            scope_type=RepoPRActionScope,
            issue=issue_repo_scope, review=RepoReviewState,
            registry=RepoPRScopeRegistry, discovered=ServerDiscoveredPRStates,
            store=ServerDiscoveredPRScopeStore, retained=RetainedFactoryScope,
        ),
    )


def rearm_released_pr_checkout(
    auth_context: AuthContext | None, state: RepoReviewState, lease: PRCheckoutLease,
) -> None:
    """Restore checkout authority after explicit cleanup of this turn's lease."""
    from mimir.access_control import ScopedPRGrants

    grants = getattr(auth_context, "scoped_pr_grants", None)
    if not isinstance(grants, ScopedPRGrants):
        return
    scope = state.action_scope
    action = RepoPRAction.CHECKOUT.value
    key = (scope.owner, scope.scope_id)
    expected = grants._grant(scope.owner, scope, action, lease)
    with grants._lock:
        if (
            state.checkout_lease is not None
            or key in grants._pending
            or grants._follow.get(key, {}).get(action) != expected
        ):
            return
        # Leave follow-on grants bound to the old lease so they still fail
        # closed. Observing the fresh checkout replaces all of them together.
        grants._prelease[key] = replace(expected, lease_identity=None)


def _scoped_rebase_binding(scope: object, lease: object) -> tuple[object, ...]:
    return (
        scope.scope_id, scope.canonical_repo, scope.pr_number,
        str(lease.path), lease.recovery_id, scope.observed_head_sha.lower(),
        scope.observed_base_sha.lower(),
    )


def _live_scoped_pr_lease(
    scope: object, review_state: object, *, diagnostics: list[str] | None = None,
    tool_name: str | None = None, turn_nonce: str | None = None,
    refusal_codes: list[str] | None = None,
) -> object | None:
    def refuse(reason: str, code: str = "lease_invalid") -> None:
        if diagnostics is not None:
            diagnostics.append(reason)
        if refusal_codes is not None:
            refusal_codes.append(code)
        return None

    attached = getattr(review_state, "checkout_lease", None)
    if attached is None or not getattr(attached, "is_active", False):
        return refuse("checkout lease absent or inactive")
    if getattr(scope, "pinned_review", False) and (
        not getattr(attached, "pinned_review", False)
        or attached.head_sha != scope.observed_head_sha
        or review_state.git_expected_head != scope.observed_head_sha
    ):
        return refuse("pinned review lease does not match the exact head")
    try:
        root = Path(os.environ["MIMIR_PR_CHECKOUT_LEASE_ROOT"])
        if not root.is_absolute() or root.is_symlink():
            return refuse("configured lease root is relative or a symlink")
        root = root.resolve(strict=True)
        path = Path(attached.path)
        if path.is_symlink() or path.resolve(strict=True).parent != root:
            return refuse("checkout leaf is a symlink or resolves outside configured lease root")
        if Path(attached.lease_root).resolve(strict=True) != root:
            return refuse("attached lease root differs from configured lease root")
        metadata = path / ".git/mimir-pr-checkout-lease.json"
        if (metadata.is_symlink() or metadata.parent.is_symlink()
                or (path / ".git/mimir-pr-checkout-lease-reclamation.json").exists()):
            return refuse("metadata symlink or reclaimed checkout")
        raw = json.loads(metadata.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return refuse("lease metadata is not an object")
        # The creator records canonical paths, while an attached lease can retain
        # a lexical spelling through an ancestor alias (e.g. /var on macOS).
        # Compare resolved identities only after confining the checkout to root.
        if any(not Path(raw[field]).is_absolute()
               or Path(raw[field]).resolve(strict=True) != Path(getattr(attached, field)).resolve(strict=True)
               for field in ("path", "lease_root")):
            return refuse("lease metadata path or root differs from attached lease")
        if any(raw.get(field) != getattr(attached, field) for field in (
            "recovery_id", "scope_id", "owner", "head_sha", "canonical_origin",
            "canonical_repo", "pr_number", "destination_ref",
        )) or raw.get("repair_publication_sha") != getattr(attached, "repair_publication_sha", None):
            return refuse("lease metadata identity differs from attached lease")
        if getattr(scope, "pinned_review", False) and raw.get("pinned_review") is not True:
            return refuse("pinned review lease metadata does not match")
        expires = datetime.fromisoformat(raw["expires_at"])
        if expires.tzinfo is None or expires <= datetime.now(UTC) or expires != attached.expires_at:
            return refuse("lease metadata expiry is invalid, elapsed or differs from attached lease")
    except (OSError, KeyError, ValueError, TypeError, AttributeError) as exc:
        return refuse(f"lease metadata or path could not be read: {type(exc).__name__}: {exc}")
    if (attached.scope_id != scope.scope_id or attached.owner != scope.principal
            or attached.canonical_repo.lower() != scope.canonical_repo.lower()
            or attached.pr_number != scope.pr_number
            or attached.destination_ref != scope.destination_ref
            or getattr(review_state, "action_scope", None) is not scope):
        return refuse("lease identity or bound review state differs from scope")
    try:
        # A checkout-admitted earlier-turn operation has narrow recovery authority,
        # not same-turn write authority. Both paths use the repository's single
        # interrupted-checkout identity observer.
        recovered = attached.recovery_checkout_state(scope)
        if recovered is not None:
            observed = recovered
        else:
            from .repository import interrupted_pr_checkout

            receipt = getattr(review_state, "interrupted_operation", None)
            interrupted = interrupted_pr_checkout(
                attached, scope, verified_merge_target=_merge_receipt_target(receipt),
            )
            if interrupted is not None:
                if not _valid_interrupted_operation(
                    scope, review_state, tool_name, turn_nonce, interrupted=interrupted,
                ):
                    return refuse("interrupted operation lacks matching turn-local recovery evidence")
                return attached
            observed = _observed_checkout_state(path)
    except (OSError, RuntimeError, ValueError) as exc:
        return refuse(f"invalid interrupted checkout: {exc}")
    if isinstance(observed, str):
        return refuse(f"checkout Git state differs from scope: {observed}")
    if observed != (
        scope.head_ref, getattr(review_state, "git_expected_head", None)
    ):
        return refuse(f"checkout Git state differs from scope: {observed!r}", "lease_head_mismatch")
    if attached.head_sha.lower() != scope.observed_head_sha.lower():
        from mimir.access_control import _lease_has_clean_lineage
        from .repository import hardened_git_command

        ancestry = hardened_git_command(
            path, ("merge-base", "--is-ancestor", scope.observed_head_sha, attached.head_sha),
            timeout=10,
        )
        head_bound = ancestry.returncode == 0 and not ancestry.timed_out and not ancestry.output_limited
        if (ancestry.returncode == 1 and not ancestry.timed_out and not ancestry.output_limited
                and getattr(attached, "repair_publication_sha", None) is not None):
            # Before this repair incorporates the new publication, only admit
            # checkout and the operations needed to start/finish that merge.
            head_bound = tool_name in {None, "repo_checkout", "repo_merge", "repo_status", "repo_unmerged"}
            if recovered is not None:
                head_bound = head_bound or tool_name in {"repo_commit", "repo_merge_abort"}
        if not head_bound:
            proof = getattr(review_state, "_scoped_rebase", None)
            if (proof is not None and proof[0] == _scoped_rebase_binding(scope, attached)
                    and attached.base_sha.lower() == scope.observed_base_sha.lower()
                    and attached.verified_base_sha == attached.base_sha):
                descendant = hardened_git_command(
                    path, ("merge-base", "--is-ancestor", proof[1], attached.head_sha), timeout=10,
                )
                head_bound = (descendant.returncode == 0 and not descendant.timed_out
                              and not descendant.output_limited)
        if (not head_bound or not _lease_has_clean_lineage(
                    path, attached, scope, scope.observed_head_sha.lower(), attached.head_sha.lower(),
                )):
            return refuse("checkout head ancestry or clean lineage differs from scope", "lease_head_mismatch")
    return attached


def _merge_receipt_target(receipt: object) -> str | None:
    if isinstance(receipt, InterruptedPROperation) and receipt.kind == "merge":
        return receipt.target
    return None


def _valid_interrupted_operation(scope, state, tool_name, turn_nonce, *, interrupted=None) -> bool:
    """Add same-turn operation authority to the shared Git recovery identity."""
    from .repository import hardened_git_command, interrupted_pr_checkout

    evidence = state.interrupted_operation
    lease = state.checkout_lease
    if not isinstance(evidence, InterruptedPROperation) or not turn_nonce:
        return False
    try:
        interrupted = interrupted or interrupted_pr_checkout(
            lease, scope, verified_merge_target=_merge_receipt_target(evidence),
        )
    except (OSError, RuntimeError, ValueError):
        return False
    if (interrupted is None or interrupted.kind != evidence.kind
            or interrupted.branch != scope.head_ref
            or interrupted.original_head != evidence.original_head):
        return False
    if (evidence.scope_id != scope.scope_id
            or evidence.lease_identity != (str(lease.path), lease.recovery_id)
            or evidence.turn_nonce != turn_nonce
            or evidence.observed_head != scope.observed_head_sha.lower()
            or evidence.observed_base != scope.observed_base_sha.lower()
            or evidence.base_ref != scope.base_ref
            or evidence.original_head != state.git_expected_head):
        return False
    # Recovery follows our admitted operation, including merges onto feature
    # bases. Protected-base policy belongs at repo_rebase admission, where it
    # guards history rewriting, not here where it could strand our own merge.
    # Escalating a limitation and reporting it must remain possible while our
    # own checkout is interrupted. These names still require the same scope,
    # lease, turn nonce and Git markers checked here, plus their ordinary action
    # grants and IFC gates. Only the exact content-free escalation status is
    # non-ingesting; PR reads retain their normal content provenance.
    allowed = {
        "repo_status", "repo_unmerged", "unsupported_operation",
        "pr_metadata", "pr_comments", "pr_reviews", "pr_comment",
        "ls", "read_file", "glob", "grep",
    }
    if evidence.kind == "rebase":
        allowed.add("repo_rebase_abort")
    elif evidence.kind == "merge":
        # Resolving our own merge does not detach or advance HEAD. Preserve the
        # ordinary scoped writes through commit, but never publish MERGE_HEAD.
        # Historical reads retain their base/head ancestry check and provenance;
        # rebases deliberately remain limited to inspection and abort above.
        allowed.update({
            "repo_merge_abort", "edit_file", "write_file", "repo_stage",
            "repo_file_at_revision", "repo_restore_file", "repo_test", "repo_commit", "repo_exec",
            "repo_diff", "pr_files", "pr_file_content",
            # Typed fetch only fills objects/FETCH_HEAD for the bound refs; it
            # cannot update our branch, detach HEAD or replace MERGE_HEAD.
            "repo_fetch",
        })
    else:
        return False
    if tool_name not in allowed:
        return False
    git_dir = Path(lease.path) / ".git"
    try:
        if evidence.kind == "rebase":
            # Our typed rebase uses the merge backend; do not adopt an unrelated
            # apply-backend operation or a merge nested inside the rebase.
            recovery = git_dir / "rebase-merge"
            if (git_dir / "rebase-apply").exists() or (git_dir / "MERGE_HEAD").exists():
                return False
            expected = {
                "head-name": scope.destination_ref,
                "orig-head": evidence.original_head,
                "onto": evidence.target,
            }
            if any((recovery / name).read_text().strip() != value for name, value in expected.items()):
                return False
            ancestor = hardened_git_command(
                lease.path, ("merge-base", "--is-ancestor", evidence.observed_base, evidence.target),
                timeout=10,
            )
            return ancestor.returncode == 0 and not ancestor.timed_out and not ancestor.output_limited
        # The target may be the verified descendant fetched by this turn's
        # typed merge. Checkout metadata alone cannot authorize that target.
        targets = {evidence.observed_base, state.verified_merge_base}
        if interrupted.pr_head_merge:
            targets.add(evidence.observed_head)
        if evidence.target not in targets:
            return False
        if any((git_dir / marker).exists() for marker in ("rebase-merge", "rebase-apply")):
            return False
        return (
            (git_dir / "MERGE_HEAD").read_text().strip() == evidence.target
            and (git_dir / "ORIG_HEAD").read_text().strip() == evidence.original_head
            and _observed_checkout_state(Path(lease.path)) == (scope.head_ref, evidence.original_head)
        )
    except (OSError, ValueError):
        return False


def _observed_checkout_state(path: Path) -> tuple[str, str] | str:
    """Read branch and HEAD, or return a command-specific failure reason."""
    env = {
        "PATH": "/usr/bin:/bin", "HOME": "/nonexistent", "LC_ALL": "C.UTF-8",
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_ATTR_NOSYSTEM": "1", "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0",
    }
    base = ("/usr/bin/git", "-C", str(path), "-c", "core.fsmonitor=",
            "-c", "core.hooksPath=/dev/null", "-c", "core.pager=cat",
            "-c", "protocol.allow=never", "-c", "submodule.recurse=false",
            "--no-pager", "--no-optional-locks")
    values = []
    # One bound for both ref-only calls: a loaded macOS CI host can stall past
    # five seconds, while 30 seconds still bounds a stalled checkout check.
    deadline = time.monotonic() + 30
    for args in (("symbolic-ref", "--quiet", "--short", "HEAD"),
                 ("rev-parse", "--verify", "HEAD")):
        command = f"git {' '.join(args)}"
        output = bytearray()
        try:
            process = subprocess.Popen(
                (*base, *args), env=env, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                close_fds=True, start_new_session=True,
            )
            try:
                assert process.stdout is not None and process.stderr is not None
                with selectors.DefaultSelector() as selector:
                    for stream in (process.stdout, process.stderr):
                        os.set_blocking(stream.fileno(), False)
                        selector.register(stream, selectors.EVENT_READ)
                    remaining_bytes = 1024
                    while selector.get_map():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return f"{command} timed out"
                        for key, _ in selector.select(min(remaining, 0.1)):
                            stream = key.fileobj
                            chunk = os.read(stream.fileno(), min(65_536, remaining_bytes + 1))
                            if not chunk:
                                selector.unregister(stream)
                                continue
                            if len(chunk) > remaining_bytes:
                                return f"{command} exceeded 1024-byte output budget"
                            remaining_bytes -= len(chunk)
                            if stream is process.stdout:
                                output.extend(chunk)
                    try:
                        exit_code = process.wait(timeout=max(0, deadline - time.monotonic()))
                    except subprocess.TimeoutExpired:
                        return f"{command} timed out"
                    if exit_code != 0:
                        return f"{command} exited with code {exit_code}"
            finally:
                if process.poll() is None:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                process.wait()
                process.stdout.close()
                process.stderr.close()
        except (OSError, subprocess.SubprocessError) as exc:
            return f"{command} failed: {type(exc).__name__}: {exc}"
        values.append(output.decode("utf-8", errors="replace").strip())
    branch, head = values[0], values[1].lower()
    if not branch or branch == "(detached)":
        return "git symbolic-ref --quiet --short HEAD returned invalid branch"
    if len(head) != 40 or any(char not in "0123456789abcdef" for char in head):
        return "git rev-parse --verify HEAD returned invalid head"
    return branch, head


def validate_scoped_pr_action(action: RepoPRAction, scope: object, grant: object) -> bool:
    """Validate the selected owner's action against host-observed authority."""
    return (
        type(action) is RepoPRAction
        and action.value in getattr(scope, "allowed_operations", ())
        and getattr(grant, "scope_id", None) == getattr(scope, "scope_id", None)
        and getattr(grant, "owner", None) == "cultivate"
        and getattr(grant, "action", None) == action.value
    )


# The Worklink factory's retained incident grants only these five operations;
# PR checkout leases use the separately declared repo_actions membership and
# per-tool result origin below. Do not broaden factory authority for PR results.
_RETAINED = ("repo_status", "repo_diff", "repo_test", "repo_stage", "repo_commit")
_BUILDS = ("worklink_run", "worklink_resume")
_PUBLISH = ("repo_commit", "repo_merge", "repo_rebase", "repo_revert", "repo_push")


def host_membership_projection() -> dict[str, tuple[str, ...]]:
    return {
        "retained_repo_tools": _RETAINED,
        "worklink_build_tools": _BUILDS,
        "repo_publish_tools": _PUBLISH,
    }


def resolve_review_state_for_context(auth_context: object, repository: object, pull_request: object) -> object:
    from .forge import resolve_review_state_for_context as resolve

    return resolve(auth_context, repository, pull_request)


def revalidate_review_head_for_context(auth_context: object, repository: object, pull_request: object) -> object:
    from .forge import revalidate_review_head_for_context as revalidate

    return revalidate(auth_context, repository, pull_request)


def _names(value: str) -> frozenset[str]:
    return frozenset(value.split())


_FORGE = _names("""pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content
    pr_checks pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments
    pr_review_requests pr_submit_review pr_inline_review_comment pr_comment
    pr_edit_body pr_mark_ready issue_comment pr_rerequest_review unsupported_operation package_compare""")
# Provider declaration for PR-lease result classification (with the registered
# result_origin); the host additionally verifies the exact live checkout lease.
_REPO = _names("""repo_checkout repo_cleanup repo_fetch repo_status repo_test repo_format repo_exec
    repo_diff repo_file_at_revision repo_restore_file repo_delete_paths repo_unmerged repo_stage repo_commit repo_merge repo_merge_abort
    repo_rebase repo_rebase_abort repo_revert repo_revert_abort repo_push""")
CODING_TOOLS = _FORGE | _REPO | frozenset(_BUILDS) | {"spawn_open_code"}
TRACKER_TOOL_NAMES = _names("tracker_file_work tracker_comment tracker_set_state")
CULTIVATE_TOOL_NAMES = CODING_TOOLS | TRACKER_TOOL_NAMES | {"scratch_exec"}


def _spawn_target(_name: str, arguments: dict, _context: object) -> tuple[str | None, ...]:
    target = arguments.get("cwd") or os.environ.get("MIMIR_HOME")
    artifact = arguments.get("artifact_root")
    return (str(target) if target else None, str(artifact)) if artifact else (
        str(target) if target else None,
    )


def _worklink_target(_name: str, _arguments: dict, _context: object) -> tuple[str | None, ...]:
    target = os.environ.get("WORKLINK_REPO") or os.environ.get("MIMIR_WORKLINK_REPO")
    return (str(target) if target else None,)


def _matches_pr_remediation_checkout(
    checkout: Path, repository: str, canonical_binding: tuple[str, str],
) -> bool:
    """Match a resolved checkout without changing the PR scope's repository binding."""
    from yaml import YAMLError

    from mimir.access_control import _repository_inventory

    from .repository import dedicated_worklink_base

    if checkout == Path(canonical_binding[0]):
        return True

    home = os.environ.get("MIMIR_HOME", "").strip()
    try:
        inventory = _repository_inventory(home) if home else None
    except YAMLError as exc:
        raise ValueError("invalid repository inventory YAML") from exc
    record = inventory.repository(repository) if inventory is not None else None
    return (
        record is not None
        and (str(record.root), record.origin) == canonical_binding
        and checkout == dedicated_worklink_base(inventory, record)
    )


def pr_remediation_repo_target(repository: str) -> bool | None:
    """Match the configured Worklink checkout, deferring on an uncertain binding."""
    from yaml import YAMLError

    from mimir.access_control import _canonical_repo_binding_resolution

    (target,) = _worklink_target("worklink_run", {}, None)
    if not target:
        return False
    try:
        resolution = _canonical_repo_binding_resolution(repository)
    except YAMLError as exc:
        # Let the poller defer this delivery as it does for invalid inventory fields.
        raise ValueError("invalid repository inventory YAML") from exc
    if resolution.binding is None:
        return None
    try:
        checkout = Path(target).resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if _matches_pr_remediation_checkout(checkout, repository, resolution.binding):
        return True
    try:
        current = _canonical_repo_binding_resolution(repository)
    except YAMLError as exc:
        raise ValueError("invalid repository inventory YAML") from exc
    # A mismatch across an inventory edit is not a definitive refusal.
    return False if current.binding == resolution.binding else None


def pr_remediation_dispatch_state(context: object, candidate_id: str, home: Path) -> RepoReviewState | None:
    from mimir.access_control import get_trusted_service_from_auth_context, _turn_has_untrusted_active_ingest
    from mimir.pollers import github_pr_review_issuer

    if (not github_pr_review_issuer(get_trusted_service_from_auth_context(context))
            or getattr(context, "trigger", None) != "poller"
            or _turn_has_untrusted_active_ingest(context, None)):
        return None
    registry = getattr(context, "repo_pr_scope_registry", None)
    if not isinstance(registry, RepoPRScopeRegistry):
        return None
    (target,) = _worklink_target("worklink_run", {}, context)
    for state in registry.review_states:
        binding, scope = state.dispatch_binding, state.action_scope
        if (binding is not None and binding.candidate_id == candidate_id and binding.delivery_id
                and binding.expires_at is not None and binding.expires_at > time.time()
                and scope.pinned_review and not state.pinned_checkout_refused and target
                and Path(binding.home).resolve() == home.resolve()
                and _matches_pr_remediation_checkout(
                    Path(target).resolve(strict=True), scope.canonical_repo,
                    (scope.canonical_root, scope.canonical_origin),
                )):
            return state
    return None


def _repo_pr_target(tool_name: str, arguments: dict, context: object) -> tuple[str | None, ...]:
    from mimir.plugins.core import selected_policy_registry

    tool = selected_policy_registry().tools.get(tool_name)
    retained = getattr(context, "retained_factory_scope", None)
    if (tool is not None and tool.owner == "cultivate"
            and "retained_repo_tools" in tool.memberships
            and isinstance(retained, RetainedFactoryScope)
            and getattr(context, "is_service", False)
            and arguments.get("repository") == retained.repository
            and arguments.get("pull_request") == retained.issue_id):
        return (f"{retained.repository}#issue/{retained.issue_id}@retained/{retained.scope_id}",)
    repository, number = arguments.get("repository"), arguments.get("pull_request")
    discovered = getattr(context, "server_discovered_pr_states", None)
    state = (discovered.resolve_for_tool(tool_name, repository, number)
             if discovered is not None and isinstance(repository, str) and isinstance(number, int)
             else None)
    if state is None:
        registry = getattr(context, "repo_pr_scope_registry", None)
        state = (registry.resolve(repository, number)
                 if registry is not None and hasattr(registry, "resolve") else None)
    if state is None:
        return (None,)
    scope = state.action_scope
    return (f"{scope.canonical_repo}#pull/{scope.pr_number}"
            f"@{scope.observed_head_sha}:{scope.scope_id}",)


def _tracker_target(_name: str, arguments: dict, context: object) -> tuple[str | None, ...]:
    external_ref = arguments.get("external_ref")
    for adapter, ref, _url in getattr(context, "tracker_issue_targets", frozenset()):
        if external_ref == f"{adapter}:{ref}":
            return (f"tracker:{external_ref}",)
    return (None,)


_D = ToolDescriptor
_E = ResultOriginKind.EXTERNAL
_R = ResultOriginKind.REPOSITORY
_N = ResultOriginKind.NON_INGESTING
_DESCRIPTORS = MappingProxyType({
    "ci_recent_runs": _D(result_origin=_E | _R),
    "ci_run": _D(result_origin=_E | _R),
    "ci_run_jobs": _D(result_origin=_E | _R),
    "issue_comment": _D(SinkCategory.FORGE, _generic_target, "configured_repository_issue", sink_payload_extractor=_argument_payload("body")),
    "pr_checks": _D(result_origin=_E | _R),
    # NON_INGESTING uses the bound-PR sink convention: bytes remain inside the
    # attester, and core validates the entire structural result before exemption.
    "package_compare": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_N, sink_payload_extractor=None),
    "pr_comment": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=_argument_payload("body")),
    "pr_comments": _D(result_origin=_E | _R),
    "pr_diff": _D(result_origin=_E | _R),
    "pr_edit_body": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=_argument_payload("body")),
    "pr_mark_ready": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "pr_file_content": _D(result_origin=_E | _R),
    "pr_files": _D(result_origin=_E | _R),
    "pr_inline_review_comment": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=_argument_payload("body")),
    "pr_job_log": _D(result_origin=_E | _R),
    "pr_list": _D(result_origin=_E | _R),
    "pr_metadata": _D(result_origin=_E | _R),
    "pr_rerequest_review": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "pr_review_requests": _D(result_origin=_E | _R),
    "pr_reviews": _D(result_origin=_E | _R),
    "pr_spec": _D(result_origin=_R),
    "pr_submit_review": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=_argument_payload("body")),
    "repo_checkout": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "repo_cleanup": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_N, sink_payload_extractor=None),
    "repo_commit": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=_argument_payload("message")),
    "repo_delete_paths": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_diff": _D(result_origin=_R, git_operation_result=True),
    "repo_file_at_revision": _D(result_origin=_R, git_operation_result=True),
    "repo_restore_file": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_N, sink_payload_extractor=None),
    "repo_fetch": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_merge": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_merge_abort": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_push": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_rebase": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_rebase_abort": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_revert": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_revert_abort": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, git_operation_result=True, sink_payload_extractor=None),
    "repo_stage": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_N, git_operation_result=True, sink_payload_extractor=None),
    "repo_status": _D(result_origin=_R, git_operation_result=True),
    "repo_test": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "repo_format": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "repo_exec": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_R, sink_payload_extractor=None),
    "repo_unmerged": _D(result_origin=_R, git_operation_result=True),
    # An executable sink, but never the controller-host shell: its destination
    # is fixed and its implementation enforces the credential-free boundary.
    "scratch_exec": _D(
        SinkCategory.SHELL_PROCESS, _fixed_target("worklink:turn-scratch"),
        "shell_process", result_origin=_E, sink_payload_extractor=None,
    ),
    "spawn_open_code": _D(SinkCategory.SPAWN, _spawn_target, "spawn_process", ifc_delegation=True),
    "tracker_comment": _D(SinkCategory.FORGE, _tracker_target, "bound_tracker_issue", result_origin=_N, sink_payload_extractor=_argument_payload("body")),
    "tracker_file_work": _D(SinkCategory.FORGE, _tracker_target, "bound_tracker_issue", result_origin=_N, sink_payload_extractor=_argument_payload("description")),
    "tracker_set_state": _D(SinkCategory.FORGE, _tracker_target, "bound_tracker_issue", result_origin=_N, sink_payload_extractor=_argument_payload("state")),
    "unsupported_operation": _D(SinkCategory.FORGE, _repo_pr_target, "bound_pull_request", result_origin=_N, sink_payload_extractor=None),
    "worklink_resume": _D(SinkCategory.SPAWN, _worklink_target, "worklink"),
    "worklink_run": _D(SinkCategory.SPAWN, _worklink_target, "worklink"),
})

_FLOW = MappingProxyType({
    "source": _names("""pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content pr_checks
        pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments pr_review_requests
        repo_status repo_diff repo_file_at_revision repo_unmerged"""),
    "both": _names("worklink_run worklink_resume spawn_open_code repo_checkout repo_fetch repo_test repo_format repo_exec scratch_exec"),
    "sink": _names("""pr_submit_review pr_inline_review_comment pr_comment pr_edit_body pr_mark_ready issue_comment
        pr_rerequest_review unsupported_operation repo_cleanup repo_restore_file repo_delete_paths repo_stage repo_commit repo_merge
        repo_merge_abort repo_rebase repo_rebase_abort repo_revert repo_revert_abort repo_push
        tracker_file_work tracker_comment tracker_set_state package_compare"""),
})
_TIER = MappingProxyType({
    "scope-contained": _names("""pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content
        pr_checks pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments
        pr_review_requests repo_status repo_diff repo_file_at_revision repo_unmerged"""),
    "code-execution": _names("worklink_run worklink_resume spawn_open_code repo_test repo_format repo_exec scratch_exec"),
    "scoped-with-provenance": _names("""pr_submit_review pr_inline_review_comment pr_comment
        pr_edit_body pr_mark_ready issue_comment pr_rerequest_review unsupported_operation repo_checkout repo_cleanup
        repo_fetch repo_restore_file repo_delete_paths repo_stage repo_commit repo_merge repo_merge_abort repo_rebase repo_rebase_abort
        repo_revert repo_revert_abort repo_push tracker_file_work tracker_comment tracker_set_state package_compare"""),
})
_RESULT_DOMAIN = MappingProxyType({
    "shell": frozenset({"scratch_exec"}),
    "worklink": frozenset(_BUILDS), "coding_worker": _names("spawn_open_code"),
    # Only the three bound, fixed-shape tracker status writers have this label.
    "tracker_status": TRACKER_TOOL_NAMES,
    "repository": _names("""pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content pr_checks
        pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments pr_review_requests
        pr_submit_review pr_inline_review_comment pr_comment pr_edit_body pr_mark_ready issue_comment pr_rerequest_review
        repo_checkout repo_fetch repo_status repo_test repo_format repo_exec repo_diff repo_file_at_revision repo_unmerged repo_delete_paths repo_commit
        repo_merge repo_merge_abort repo_rebase repo_rebase_abort repo_revert repo_revert_abort repo_push"""),
})
_READABLE_REPOSITORY = _names("""pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content
    pr_checks pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments
    pr_review_requests repo_checkout repo_fetch repo_status repo_test repo_exec repo_diff repo_file_at_revision repo_unmerged""")
_READ_BACKEND = _names("""pr_metadata pr_spec pr_list pr_files pr_diff pr_file_content pr_checks
    pr_job_log ci_run_jobs ci_run ci_recent_runs pr_reviews pr_comments pr_review_requests
    repo_checkout repo_fetch repo_status repo_test repo_exec repo_diff repo_file_at_revision repo_unmerged""")
_HEARTBEAT = _names("""worklink_run scratch_exec pr_list pr_metadata pr_spec pr_files pr_diff pr_file_content
    pr_checks pr_reviews pr_comments pr_review_requests pr_submit_review pr_inline_review_comment
    pr_comment pr_edit_body pr_mark_ready pr_rerequest_review unsupported_operation package_compare repo_checkout repo_cleanup
    repo_fetch repo_status repo_test repo_format repo_exec repo_diff repo_file_at_revision repo_restore_file repo_delete_paths repo_unmerged repo_stage repo_commit repo_merge
    repo_merge_abort repo_rebase repo_rebase_abort repo_revert repo_revert_abort repo_push""")
_WRITES = _names("""spawn_open_code scratch_exec worklink_run worklink_resume repo_checkout repo_cleanup
    repo_fetch repo_test repo_format repo_exec repo_restore_file repo_delete_paths repo_stage repo_commit repo_merge repo_merge_abort repo_rebase
    repo_rebase_abort repo_revert repo_revert_abort repo_push pr_submit_review
    pr_inline_review_comment pr_comment pr_edit_body pr_mark_ready issue_comment pr_rerequest_review
    tracker_file_work tracker_comment tracker_set_state""")
_MEMBERSHIPS = MappingProxyType({
    "write_resource_operations": frozenset(_BUILDS),
    "tainted_writes": _names("repo_restore_file repo_delete_paths repo_stage repo_commit repo_merge repo_rebase repo_revert repo_push repo_test repo_format repo_exec"),
    "standing_review": _names("""pr_metadata pr_spec pr_files pr_diff pr_file_content pr_checks
        pr_reviews pr_comments pr_review_requests pr_submit_review pr_inline_review_comment
        pr_comment pr_edit_body pr_mark_ready pr_rerequest_review repo_checkout repo_cleanup repo_fetch
        repo_status repo_test repo_exec repo_diff repo_file_at_revision repo_unmerged package_compare"""),
    "remediation_effect": _names("""repo_commit repo_push pr_comment pr_edit_body pr_mark_ready
        pr_inline_review_comment pr_rerequest_review worklink_resume"""),
    "typed_error_signal": _names("worklink_run"),
    "forge_actions": _FORGE - _names("pr_list ci_run_jobs ci_run ci_recent_runs issue_comment"),
    "repo_actions": _REPO,
})
_ACTIONS = MappingProxyType({
    **{name: RepoPRAction.INSPECT for name in _names("""pr_metadata pr_spec pr_files
        pr_diff pr_file_content pr_checks pr_job_log pr_reviews pr_comments pr_review_requests
        repo_status repo_diff repo_file_at_revision repo_unmerged unsupported_operation package_compare""")},
    **{name: RepoPRAction.CHECKOUT for name in _names("repo_checkout repo_cleanup repo_fetch")},
    # Disposable review execution needs no authority to mutate the reviewed lease.
    # The implementation additionally requires WRITE before live-lease execution.
    "repo_test": RepoPRAction.TEST,
    "repo_exec": RepoPRAction.TEST,
    **{name: RepoPRAction.WRITE for name in _names("repo_restore_file repo_stage repo_merge_abort repo_rebase_abort repo_revert_abort")},
    **{name: RepoPRAction.COMMIT for name in _names("repo_delete_paths repo_commit repo_format repo_merge repo_rebase repo_revert")},
    "repo_push": RepoPRAction.PUSH,
    "pr_submit_review": RepoPRAction.PR_REVIEW,
    "pr_inline_review_comment": RepoPRAction.PR_REVIEW,
    "pr_comment": RepoPRAction.PR_COMMENT,
    "pr_edit_body": RepoPRAction.PR_EDIT,
    "pr_mark_ready": RepoPRAction.PR_EDIT,
    "pr_rerequest_review": RepoPRAction.PR_REREQUEST,
})


@dataclass(frozen=True)
class _ToolDeclaration:
    descriptor: ToolDescriptor
    flow: str
    tier: str
    operation_class: str
    result_domain: str | None
    readable_domain: str | None
    profiles: frozenset[str]
    memberships: frozenset[str]
    read_backend: bool
    writes_code_or_state: bool
    typed_action: RepoPRAction | None


def _declaration(name: str, descriptor: ToolDescriptor) -> _ToolDeclaration:
    return _ToolDeclaration(
        descriptor=descriptor,
        flow=next(flow for flow, names in _FLOW.items() if name in names),
        tier=next(tier for tier, names in _TIER.items() if name in names),
        operation_class="admin_required" if name in {"pr_list", "issue_comment", "spawn_open_code"} else "resource_scoped",
        result_domain=next((domain for domain, names in _RESULT_DOMAIN.items() if name in names), None),
        readable_domain="repository" if name in _READABLE_REPOSITORY else None,
        profiles=frozenset(profile for profile, names in {
            "research": frozenset({"scratch_exec"}),
            "github": CULTIVATE_TOOL_NAMES - {"spawn_open_code"},
            "custom": (CODING_TOOLS - {"issue_comment"}) | {"scratch_exec"},
            "heartbeat": _HEARTBEAT,
        }.items() if name in names),
        memberships=frozenset(category for category, names in _MEMBERSHIPS.items() if name in names),
        read_backend=name in _READ_BACKEND,
        writes_code_or_state=name in _WRITES,
        typed_action=_ACTIONS.get(name),
    )


_TOOL_DECLARATIONS = MappingProxyType({
    name: _declaration(name, descriptor) for name, descriptor in _DESCRIPTORS.items()
})
if set(_TOOL_DECLARATIONS) != CULTIVATE_TOOL_NAMES or any(
    sum(name in group for group in table.values()) != 1
    for name in CULTIVATE_TOOL_NAMES for table in (_FLOW, _TIER)
):
    raise RuntimeError("incomplete Cultivate tool policy")


def _factory(module: str, name: str) -> Callable[[], object]:
    def materialize() -> object:
        from importlib import import_module

        source = import_module(module)
        if name == "scratch_exec":
            return source.scratch_exec
        if module.endswith("repository") and name == "repo_test":
            return source.build_repo_test_tool()
        if name in {"spawn_open_code", "spawn_claude_code"}:
            return getattr(source, name)
        if name in _BUILDS:
            return getattr(source, name)
        if module.endswith("package_compare"):
            collection = source.PACKAGE_TOOLS
        elif module.endswith("tracker.tools"):
            collection = source.TRACKER_TOOLS
        else:
            collection = source.FORGE_TOOLS if module.endswith("forge") else source.REPO_TOOLS
        return next(tool for tool in collection if tool.name == name)

    return materialize


def register_tools(registrar: PolicyRegistrar) -> None:
    """Install the moved tool implementations on the selected policy before freeze."""
    from mimir.plugins.registry import PolicyConsumerHooks
    from . import forge, opencode, repository, review_guard
    from .worklink.retained_scope import derive_retained_factory_scope
    claude_route = opencode.worklink_host() == "claude_code"

    def retained_checkout_root() -> Path:
        from .worklink.worker_client import worklink_checkout_root

        return worklink_checkout_root()

    def validate_repository_selection(home: Path, inventory: object) -> None:
        from .worklink.backends.registry import WorklinkConfig
        from .repository import dedicated_worklink_base

        worklink = WorklinkConfig.load(home / "worklink.yaml")
        target = inventory.repository(worklink.repository) if worklink.repository else None
        if worklink.repository is not None and target is None:
            raise RuntimeError(
                "worklink.yaml repository does not name a declared repository: "
                f"{worklink.repository}"
            )
        declared_target = str(target.root) if target is not None else None
        dedicated = dedicated_worklink_base(inventory, target) if target is not None else None
        for name in ("WORKLINK_REPO", "MIMIR_WORKLINK_REPO"):
            legacy_target = os.environ.get(name)
            if legacy_target and (
                declared_target is None
                or Path(legacy_target).resolve() not in (
                    {Path(declared_target), dedicated} if dedicated is not None else {Path(declared_target)}
                )
            ):
                raise RuntimeError(
                    f"{name} disagrees with worklink.yaml: "
                    f"legacy={legacy_target!r}, declared={declared_target!r}"
                )
        if declared_target is not None and not os.environ.get("WORKLINK_REPO"):
            os.environ["WORKLINK_REPO"] = declared_target

    registrar.register_turn_hook("startup_prerequisites", opencode.startup_prerequisites)
    registrar.register_capability("pr_review_others", tier="scoped-with-provenance")
    registrar.add_to_profile("github", "pr_review_others")
    registrar.add_to_profile("custom", "pr_review_others")

    registrar.register_policy_consumer_hooks(PolicyConsumerHooks(
        owner="cultivate", resolve_review=forge.resolve_review_state_for_context,
        revalidate_head=forge.revalidate_review_head_for_context,
        resolve_issue=forge.resolve_issue_comment_target,
        superseded_push=repository.was_superseded_by_own_push,
        verified_push=repository.was_verified_push,
        agent_push=repository.was_agent_push,
        tracked_file=repository.is_tracked_file_in_pr_checkout,
        derive_retained_scope=derive_retained_factory_scope,
        action_for=lambda name: RepoPRAction[name.upper()],
        retained_checkout_root=retained_checkout_root,
        active_checkout=repository.active_pr_checkout_lease_for_path,
        git_command=repository.hardened_git_command,
        protected_refs=repository._PROTECTED_BRANCH_REFS,
        lineage=repository._recorded_lineage,
        verified_base=repository._recorded_verified_base,
        git_binary=repository._DEFAULT_GIT, git_config=repository._BASE_CONFIG,
        git_env=repository._sanitized_git_env, lease_metadata=repository._METADATA,
        review_submission=review_guard.review_submission_from_request,
        claim_review=review_guard.claim_review_submission,
        repository_inventory=repository.RepositoryInventory.load,
        repository_selection=validate_repository_selection,
        shell_environment=review_guard.github_shell_environment,
    ))
    for name, declaration in sorted(_TOOL_DECLARATIONS.items()):
        # Keep the historical declaration; substitute only the current route.
        if name == "spawn_open_code" and claude_route:
            name = "spawn_claude_code"
        descriptor = declaration.descriptor
        module = (
            "mimir_cultivate.scratch" if name == "scratch_exec" else
            "mimir_cultivate.package_compare" if name == "package_compare" else
            "mimir_cultivate.forge" if name.startswith(("pr_", "ci_", "issue_"))
            or name == "unsupported_operation" else
            "mimir_cultivate.repository" if name.startswith("repo_") else
            "mimir_cultivate.tracker.tools" if name in TRACKER_TOOL_NAMES else
            "mimir_cultivate.registration" if name in _BUILDS else
            "mimir_cultivate.claude_code" if name == "spawn_claude_code" else
            "mimir_cultivate.opencode"
        )
        action = declaration.typed_action
        adapter = (
            "worklink_scratch" if name == "scratch_exec" else
            "worklink_repo" if name in _BUILDS else
            "spawn_workspace" if descriptor.sink_category == SinkCategory.SPAWN else
            None
        )
        registrar.register_tool(
            name=name, factory=_factory(module, name), flow=declaration.flow,
            tier=declaration.tier, operation_class=declaration.operation_class,
            resource_scope=(
                "worklink" if name in _BUILDS else
                "tracker_issue" if name in TRACKER_TOOL_NAMES else
                "ci_branch" if name == "ci_recent_runs" else
                "ci_run" if name in {"ci_run", "ci_run_jobs"} else
                "channel" if name == "unsupported_operation" else
                "repo_pr" if declaration.operation_class == "resource_scoped" and action is not None
                else "channel" if declaration.operation_class == "resource_scoped" else None
            ),
            typed_action=action, result_domain=declaration.result_domain,
            result_origin=descriptor.result_origin,
            sink_category=descriptor.sink_category,
            sink_destination=descriptor.sink_destination,
            sink_target_extractor=descriptor.sink_target_extractor,
            sink_payload_extractor=descriptor.sink_payload_extractor,
            fetch_authorization=descriptor.fetch_authorization,
            git_operation_result=descriptor.git_operation_result,
            ifc_delegation=descriptor.ifc_delegation,
            budget_exempt=descriptor.budget_exempt,
            writes_code_or_state=declaration.writes_code_or_state,
            profiles=declaration.profiles, read_backend=declaration.read_backend,
            readable_domain=declaration.readable_domain,
            memberships=declaration.memberships, service_sink_adapter=adapter,
        )
        registrar.register_capability(name)
        for profile in declaration.profiles:
            registrar.add_to_profile(profile, name)
