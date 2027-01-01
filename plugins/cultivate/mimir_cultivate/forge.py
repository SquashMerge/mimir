"""Cultivate-owned forge client, GitHub identity and scoped tools."""

from __future__ import annotations


from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from functools import cache, lru_cache
from typing import TYPE_CHECKING, Any, Iterator, Literal, NoReturn, Protocol, TypeVar

from mimir.pollers import (
    GITHUB_PR_FEEDBACK_TYPES, GithubCIFailureJob, GithubPRHandoff, GithubPRHead, GithubPRHeadSample,
    GithubPRReviewBinding,
)

from mimir.github_checks import asks_again, github_check, github_trust_unanswered, note_unanswered
from mimir.models import NormalizedPullRequestSnapshot
from .policy import RepoPRActionScope
from .review_checks import (
    ApprovalDecision, LocalVerifyAttestation, StarvedCIReview,
    approval_blocker, approval_decision, ci_pending_review_guidance, ci_pending_review_marker,
    local_verify_qualifier,
)
from .review_checks import _PASSING as _PASSING_CI

if TYPE_CHECKING:
    from .repository import StarvedCIException

if TYPE_CHECKING:
    from asyncio import AbstractEventLoop

    from .policy import RepoReviewState
    from .worklink.compute import (
        PRRemediationCI, PRRemediationCILimit, PRRemediationFailure, PRRemediationFeedback, PRRemediationOrder,
        PRRemediationReview,
    )
    from .worklink.pr_ownership import RepairReceiptProofs


class ForgeError(RuntimeError):
    """A normalized forge operation failure safe to expose to a tool caller."""


class _ContentFreeForgeError(ForgeError):
    """A controller diagnostic that does not incorporate forge response content."""


class ForgeReadUnavailable(_ContentFreeForgeError):
    """A fixed server diagnostic for a job that has not completed."""

    def __init__(self) -> None:
        super().__init__("job is still running; retry after it completes")


class PRRemediationDeferred(ForgeError):
    """An observation could not establish a remediation disposition."""


class RemediationCINotice(StrEnum):
    """CI observations that should not start a triage turn."""

    RESOLVED = "resolved"
    DEFERRED = "deferred"


@dataclass(frozen=True)
class ReplacedCINotice:
    """A notice that can be retired after the successor's delivery is acknowledged."""

    delivery_key: str
    fallback: tuple[GithubPRReviewBinding, str] | None


_Proof = TypeVar("_Proof")


def _remediation_proof(proof: _Proof | None, unavailable: str) -> _Proof:
    """Only independently verified observations may reach a verdict."""
    if proof is None:
        raise PRRemediationDeferred(unavailable)
    return proof


@dataclass(frozen=True)
class RemediationCIEvidence:
    """Bounded job reads and whether the snapshot left candidate jobs unsampled."""

    jobs: tuple[PRRemediationCI, ...]
    all_jobs_sampled: bool


@dataclass(frozen=True)
class _RemediationCIJob:
    check_id: int
    run_id: int
    job_id: int
    suite_id: int
    attempt: int
    app_id: int
    conclusion: str
    completed_at: str
    workflow_id: int
    run_number: int
    name: str
    event: str
    branch: str
    # The conclusion of this job's own run attempt. A run ID is reused by
    # every attempt, so the run's latest conclusion says nothing about an
    # earlier attempt's job.
    attempt_conclusion: str

    @property
    def slot(self) -> tuple[int, int, str, str, str]:
        return self.app_id, self.workflow_id, self.event, self.branch, self.name

    @property
    def version(self) -> GithubCIFailureJob:
        digest = hashlib.sha256(json.dumps((self.suite_id, self.conclusion, self.completed_at)).encode()).hexdigest()
        return GithubCIFailureJob(*self.slot, self.run_number, self.run_id, self.attempt, self.check_id, self.job_id, digest)


@dataclass(frozen=True)
class _RemediationCIGeneration:
    rows: list[dict]
    jobs: dict[int, _RemediationCIJob]
    runs: dict[int, dict]
    current_runs: dict[int, dict]
    current_jobs: tuple[_RemediationCIJob, ...]
    # Checks outside the Actions job inventory, each with a positive app
    # identity. They keep their review-status role and never bind a job.
    external: tuple[dict, ...]
    # The newest row per external (app, name), or None when that is unproven.
    external_current: tuple[dict, ...] | None

    @property
    def listed_failures(self) -> list[dict]:
        """Every failed Actions job whose own attempt was not cancelled."""
        return [row for row in self.rows if row["id"] in self.jobs and row["conclusion"] in _REMEDIATION_FAILURES
                and self.jobs[row["id"]].attempt_conclusion != "cancelled"]

    @property
    def effective_checks(self) -> list[dict]:
        """Current Actions slots plus current external checks, for review status only."""
        external = _remediation_proof(self.external_current, _CI_PROOF_UNAVAILABLE)
        ids = {job.check_id for job in self.current_jobs} | {row["id"] for row in external}
        return [row for row in self.rows if row["id"] in ids]

    @property
    def review_version(self) -> str:
        """Everything a review-status verdict reads, for a closing comparison."""
        return hashlib.sha256(json.dumps((
            self.proof,
            sorted((run["id"], run["run_attempt"], run["conclusion"]) for run in self.current_runs.values()),
            sorted((row["id"], row["status"], row.get("conclusion"), row.get("completed_at"))
                   for row in self.external),
        )).encode()).hexdigest()

    @property
    def failed(self) -> list[dict]:
        ids = {job.check_id for job in self.current_jobs}
        return [row for row in self.listed_failures if row["id"] in ids]

    @property
    def green(self) -> bool:
        job_conclusions = {job.conclusion for job in self.current_jobs}
        return (
            "success" in job_conclusions
            and job_conclusions <= _PASSING_CI
            and all(run["conclusion"] == "success" for run in self.current_runs.values())
        )

    @property
    def actions_conclusions(self) -> set[str]:
        return {job.conclusion for job in self.current_jobs} | {
            run["conclusion"] for run in self.current_runs.values()
        }

    @property
    def conclusions(self) -> set[str | None]:
        external = _remediation_proof(self.external_current, _CI_PROOF_UNAVAILABLE)
        return self.actions_conclusions | {row["conclusion"] for row in external}

    @property
    def proof(self) -> str:
        return hashlib.sha256(json.dumps([
            (asdict(job.version), self.current_runs[job.run_id]["conclusion"])
            for job in sorted(self.current_jobs, key=lambda job: job.check_id)
        ]).encode()).hexdigest()

    @property
    def failing_jobs(self) -> tuple[GithubCIFailureJob, ...]:
        return tuple(self.jobs[check].version for check in sorted(row["id"] for row in self.failed))


@dataclass(frozen=True)
class _RemediationSource:
    version: str
    reviews: tuple[dict, ...] = ()
    proof: str | None = None
    ci_jobs: tuple[GithubCIFailureJob, ...] = ()
    ci_listing_version: str | None = None
    reviewed_base: tuple[str, str] | None = None


class ForgeResponseTooLarge(ForgeError):
    """A forge response exceeded the closed tool's configured bound."""


class _ContentFreeResponseTooLarge(ForgeResponseTooLarge, _ContentFreeForgeError):
    """An adapter-enforced bound reported without returning the response."""


class _PinnedComparisonIncomplete(_ContentFreeForgeError):
    def __init__(self) -> None:
        super().__init__("pinned comparison unavailable or incomplete; use repo_diff mode=base on the verified checkout")


class ReviewVerdict(StrEnum):
    APPROVE = "approve"
    COMMENT = "comment"
    REQUEST_CHANGES = "request_changes"


@dataclass(frozen=True)
class PullRequestProjection:
    number: int
    title: str
    state: str
    author: str
    draft: bool
    base_ref: str
    head_ref: str
    head_sha: str
    mergeable: bool | None
    created_at: str
    updated_at: str
    body: str = ""
    merged_at: str | None = None


@dataclass(frozen=True)
class PullRequestSummary:
    number: int
    title: str
    state: str
    author: str
    head_ref: str
    base_ref: str
    head_sha: str
    updated_at: str
    merged_at: str | None
    url: str


@dataclass(frozen=True)
class FileProjection:
    path: str
    status: str
    additions: int
    deletions: int
    changes: int
    patch: str | None = None


@dataclass(frozen=True)
class CheckProjection:
    name: str
    status: str
    conclusion: str | None
    started_at: str | None
    completed_at: str | None
    details_url: str | None = None


@dataclass(frozen=True)
class ReviewProjection:
    id: str
    author: str
    state: str
    body: str
    submitted_at: str | None
    commit_sha: str | None


@dataclass(frozen=True)
class CommentProjection:
    id: str
    author: str
    body: str
    created_at: str
    updated_at: str
    path: str | None = None
    line: int | None = None


@dataclass(frozen=True)
class IssueTarget:
    canonical_repo: str
    issue_number: int

    @property
    def sink_destination(self) -> str:
        return f"{self.canonical_repo}#issue/{self.issue_number}"


@dataclass(frozen=True)
class ReviewRequestProjection:
    reviewer: str
    kind: str


@dataclass(frozen=True)
class CIJobLog:
    excerpt: str
    full_log: bytes | None = None


class ForgeClient(Protocol):
    """Narrow adapter contract; every target comes from an immutable scope."""


    def get_pull_request_snapshot(
        self, repository: str, number: int,
    ) -> NormalizedPullRequestSnapshot: ...

    def get_pull_request(self, scope: RepoPRActionScope) -> PullRequestProjection: ...

    def author_is_trusted(self, repository: str, author: str) -> bool | None: ...

    def is_pull_request_queued(
        self, repository: str, number: int, *, expected_head: str | None = None,
    ) -> bool: ...

    def list_pull_requests(
        self, repository: str, *, state: str, base: str | None,
        head: str | None, limit: int,
        author: str | None = None, merged_since: datetime | None = None,
    ) -> tuple[PullRequestSummary, ...]: ...

    def search_pull_requests(
        self, repository: str, *, query: str, state: str, base: str | None,
        head: str | None, author: str | None, merged_since: datetime | None,
        limit: int,
    ) -> tuple[PullRequestSummary, ...]: ...

    def list_files(self, scope: RepoPRActionScope) -> tuple[FileProjection, ...]: ...

    def get_diff(self, scope: RepoPRActionScope) -> str: ...

    def get_file_content(self, scope: RepoPRActionScope, path: str) -> str: ...

    def list_checks(self, scope: RepoPRActionScope) -> tuple[CheckProjection, ...]: ...

    def get_job_log(
        self, scope: RepoPRActionScope, job_id: int, run_id: int | None = None,
    ) -> CIJobLog | str: ...

    def list_run_jobs(self, repository: str, run_id: int) -> list[dict[str, Any]]: ...

    def get_run(self, repository: str, run_id: int) -> dict[str, Any]: ...

    def list_runs(
        self, repository: str, branch: str, workflow_id: int | None, limit: int,
    ) -> list[dict[str, Any]]: ...

    def list_reviews(self, scope: RepoPRActionScope) -> tuple[ReviewProjection, ...]: ...

    def list_comments(self, scope: RepoPRActionScope, *, require_complete: bool = False) -> tuple[CommentProjection, ...]: ...

    def list_review_requests(
        self, scope: RepoPRActionScope,
    ) -> tuple[ReviewRequestProjection, ...]: ...

    def submit_review(
        self, scope: RepoPRActionScope, verdict: ReviewVerdict, body: str,
    ) -> ReviewProjection: ...

    def add_inline_review_comment(
        self, scope: RepoPRActionScope, *, path: str, line: int, body: str,
    ) -> CommentProjection: ...

    def add_pull_request_comment(
        self, scope: RepoPRActionScope, body: str,
    ) -> CommentProjection: ...

    def edit_pull_request_body(self, scope: RepoPRActionScope, body: str) -> None: ...

    def mark_pull_request_ready(
        self, scope: RepoPRActionScope, *, rerequested_reviews: frozenset[str],
    ) -> None: ...

    def get_open_issue_target(self, repository: str, issue: int) -> IssueTarget: ...

    def add_issue_comment(
        self, repository: str, issue: int, body: str,
    ) -> CommentProjection: ...

    def rerequest_review(self, scope: RepoPRActionScope, reviewer: str) -> None: ...

import codecs
import hashlib
import json
import os
import re
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from urllib.parse import quote, urlencode

import requests

from mimir import github_etags
from mimir import github_identity as _core_identity
from mimir.github_identity import GitHubIdentityFailureKind
from mimir.github_identity import credential_fingerprint as _credential_fingerprint
from mimir.models import NormalizedPullRequestSnapshot
from .policy import RepoPRActionScope

_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_REVIEWER = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})")
_SHA = re.compile(r"[a-fA-F0-9]{40}")
_MAX_RESPONSE_BYTES = 1_048_576
_MAX_DIFF_BYTES = 524_288
_MAX_DIFF_FETCH_BYTES = 8_388_608
_FILE_TRUNCATION_MARKER = "\n[pr_file_content truncated: file exceeded size limit]\n"
_MAX_ITEMS = 500
_GITHUB_COMPARE_FILE_LIMIT = 300
_MAX_PAGES = 10
_MAX_BODY_BYTES = 65_536
# Identity bindings intentionally expire only with the process. Effects never
# refresh this cache, so a changed or missing credential fails closed. The
# cache is core's (mimir.github_identity), shared with core's credentialed gh.
GITHUB_IDENTITY_CACHE_TTL_SECONDS: None = None


def _diff_path(section: bytes) -> str:
    header = section.splitlines()[0] if section else b""
    marker = b" b/"
    if marker in header:
        path = header.rsplit(marker, 1)[1]
    elif b' "b/' in header:
        path = header.rsplit(b' "b/', 1)[1].removesuffix(b'"')
    else:
        path = b"(unknown)"
    text = path[:4_096].decode("utf-8", errors="replace")
    return "".join(character if ord(character) >= 32 else "?" for character in text)


def _diff_truncation_marker(
    *, original_bytes: int, omitted: list[tuple[str, str, int]], paths_shown: int | None = None,
) -> bytes:
    shown = omitted if paths_shown is None else omitted[:paths_shown]
    reasons = list(dict.fromkeys(reason for _path, reason, _size in omitted))
    lines = [
        "",
        "[pr_diff truncated]",
        f"truncation_reasons: {', '.join(reasons)}",
        f"original_bytes: {original_bytes}",
        f"max_bytes: {_MAX_DIFF_BYTES}",
        f"omitted_file_count: {len(omitted)}",
        "omitted_files:",
    ]
    lines.extend(
        f"- {json.dumps(path, ensure_ascii=True)} ({reason}, {size} bytes)"
        for path, reason, size in shown
    )
    if len(shown) < len(omitted):
        lines.append(f"- [{len(omitted) - len(shown)} additional paths not shown]")
    return ("\n".join(lines) + "\n").encode("utf-8")


def bound_diff(diff: str) -> str:
    """Return a UTF-8 bounded diff containing only complete file sections."""
    raw = diff.encode("utf-8")
    if len(raw) <= _MAX_DIFF_BYTES:
        return diff

    starts = [match.start() for match in re.finditer(br"(?m)^diff --git ", raw)]
    if not starts:
        sections = [raw]
    else:
        starts.append(len(raw))
        sections = [raw[starts[index]:starts[index + 1]] for index in range(len(starts) - 1)]
        if starts[0]:
            sections[0] = raw[:starts[0]] + sections[0]

    included = list(range(len(sections)))
    omitted: dict[int, tuple[str, str, int]] = {
        index: (_diff_path(section), "per_file_byte_limit", len(section))
        for index, section in enumerate(sections)
        if len(section) > _MAX_DIFF_BYTES
    }
    included = [index for index in included if index not in omitted]

    while True:
        ordered_omitted = [omitted[index] for index in sorted(omitted)]
        content_bytes = sum(len(sections[index]) for index in included)
        minimum_marker = _diff_truncation_marker(
            original_bytes=len(raw), omitted=ordered_omitted, paths_shown=0,
        )
        if content_bytes + len(minimum_marker) <= _MAX_DIFF_BYTES:
            break
        if not included:
            raise ForgeResponseTooLarge("forge diff truncation marker exceeded size limit")
        index = max(included, key=lambda item: (len(sections[item]), item))
        included.remove(index)
        section = sections[index]
        omitted[index] = (_diff_path(section), "whole_diff_byte_limit", len(section))

    paths_low = 0
    paths_high = len(ordered_omitted)
    while paths_low < paths_high:
        paths_shown = (paths_low + paths_high + 1) // 2
        candidate = _diff_truncation_marker(
            original_bytes=len(raw), omitted=ordered_omitted, paths_shown=paths_shown,
        )
        if content_bytes + len(candidate) <= _MAX_DIFF_BYTES:
            paths_low = paths_shown
        else:
            paths_high = paths_shown - 1
    marker = _diff_truncation_marker(
        original_bytes=len(raw), omitted=ordered_omitted, paths_shown=paths_low,
    )
    bounded = b"".join(sections[index] for index in sorted(included)) + marker
    return bounded.decode("utf-8")


class _GitHubRequestError(ForgeError):
    def __init__(self, message: str, *, retryable: bool, status_code: int | None = None) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.status_code = status_code


class _ContentFreeGitHubRequestError(_GitHubRequestError, _ContentFreeForgeError):
    """A request failure reported without returning the response body."""


# approval_blocker also returns detailed diagnostics containing CI-supplied text.
# Only these exact controller diagnostics may be attested as content-free.
_CONTENT_FREE_APPROVAL_BLOCKERS = frozenset({
    "CI checks could not be read",
    "CI status head does not match the authorized head",
    "CI checks could not be read completely",
    "no CI checks or commit statuses exist on this head",
    "CI check head does not match the authorized head",
    "CI check response is malformed",
    "CI status response is malformed",
})


class GitHubIdentityVerificationError(ForgeError, _core_identity.GitHubIdentityVerificationError):
    """Core's identity failure, also a ``ForgeError`` for provider callers."""


def _as_forge_identity_error(
    exc: _core_identity.GitHubIdentityVerificationError,
) -> GitHubIdentityVerificationError:
    if isinstance(exc, GitHubIdentityVerificationError):
        return exc
    return GitHubIdentityVerificationError(
        str(exc), declared_login=exc.declared_login,
        authenticated_login=exc.authenticated_login, failure_kind=exc.failure_kind,
    )


def confirm_github_identity(principal: str, token: str | None = None) -> str:
    """Confirm *principal* against core's process-cached authenticated identity."""
    try:
        return _core_identity.confirm_github_identity(principal, token)
    except _core_identity.GitHubIdentityVerificationError as exc:
        raise _as_forge_identity_error(exc) from exc


def _strip_validator_on_redirect(response: requests.Response, **_kwargs: Any) -> None:
    # Requests runs response hooks before copying the request for a redirect.
    if response.is_redirect:
        response.request.headers.pop("If-None-Match", None)


class GitHubForgeClient:
    """Construct and execute bounded GitHub requests inside the adapter."""

    def __init__(
        self,
        *,
        token: str | None = None,
        session: requests.Session | None = None,
        timeout: float = 20.0,
    ) -> None:
        self._token = token if token is not None else os.environ.get("GITHUB_TOKEN", "")
        self._session = session or requests.Session()
        self._timeout = timeout

    def _headers(self, accept: str = "application/vnd.github+json") -> dict[str, str]:
        token = self._token
        headers = {
            "Accept": accept,
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "mimir-forge",
        }
        if token.strip():
            headers["Authorization"] = f"Bearer {token.strip()}"
        return headers

    def verify_identity(self, declared_login: str) -> str:
        """Resolve and process-cache the token owner, refusing any mismatch."""
        expected = declared_login.strip()

        def fetch_login() -> str:
            try:
                data = self._request("GET", "/user")
            except _GitHubRequestError as exc:
                raise GitHubIdentityVerificationError(
                    str(exc),
                    declared_login=expected,
                    failure_kind=(
                        GitHubIdentityFailureKind.TRANSIENT
                        if exc.retryable
                        else GitHubIdentityFailureKind.PERMANENT
                    ),
                ) from exc
            return str(data.get("login", "")) if isinstance(data, Mapping) else ""

        try:
            return _core_identity.verify_github_identity(expected, self._token, fetch_login)
        except _core_identity.GitHubIdentityVerificationError as exc:
            raise _as_forge_identity_error(exc) from exc

    def _confirm_effect_identity(self, scope: RepoPRActionScope) -> None:
        confirm_github_identity(scope.principal, self._token)

    @staticmethod
    def _target(scope: RepoPRActionScope) -> tuple[str, int]:
        repository = scope.canonical_repo
        number = scope.pr_number
        if (
            _REPOSITORY.fullmatch(repository) is None
            or not isinstance(number, int)
            or isinstance(number, bool)
            or number < 1
        ):
            raise _ContentFreeForgeError("invalid immutable pull-request scope")
        return repository, number

    @asks_again
    def _request(
        self,
        method: str,
        endpoint: str,
        *,
        body: Mapping[str, Any] | None = None,
        accept: str = "application/vnd.github+json",
        max_bytes: int = _MAX_RESPONSE_BYTES,
        not_found: str = (
            "pull request not found; this may be an issue, not a PR; "
            "issues aren't handled on service turns yet"
        ),
        truncate_text: bool = False,
    ) -> Any:
        """Read a bounded response; oversized text is checked only through the cap.

        Invalid UTF-8 after the cap cannot be detected and a valid prefix is
        returned as truncated text instead.
        """
        url = f"https://api.github.com{endpoint}"
        if body is not None and len(
            json.dumps(dict(body), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ) > _MAX_BODY_BYTES:
            raise _ContentFreeForgeError("forge request body exceeded size limit")
        headers = self._headers(accept)
        is_get = method.upper() == "GET"
        authorization = headers.get("Authorization", "")
        conditional = None
        options = {}
        # Session auth and .netrc can override the explicit Authorization header.
        if (
            is_get and body is None and getattr(self._session, "auth", None) is None
            and (authorization or not getattr(self._session, "headers", {}).get("Authorization"))
            and not (getattr(self._session, "trust_env", False) and requests.utils.get_netrc_auth(url))
        ):
            conditional = github_etags.github_etag_cache.begin(url, accept, authorization)
            if conditional.etag is not None:
                headers["If-None-Match"] = conditional.etag
                hooks = getattr(self._session, "hooks", {}).get("response", ())
                options["hooks"] = {"response": [*hooks, _strip_validator_on_redirect]}
        response = None
        try:
            response = self._session.request(
                method,
                url,
                headers=headers,
                json=dict(body) if body is not None else None,
                timeout=self._timeout,
                stream=True,
                **options,
            )
            response_headers = getattr(response, "headers", None) or {}
            if conditional is not None:
                prepared = getattr(response, "request", None)
                if getattr(response, "history", ()) or (
                    prepared is not None and (
                        # A session can add query parameters while it prepares the request.
                        prepared.url != url
                        or prepared.headers.get("Authorization", "") != authorization
                        or prepared.headers.get("Accept") != accept
                        or prepared.headers.get("If-None-Match") != conditional.etag
                    )
                ):
                    conditional = None
            if is_get and response.status_code == 304:
                saved = conditional.revalidated(response_headers) if conditional is not None else None
                if saved is None:
                    note_unanswered(304, response_headers)
                    raise _ContentFreeGitHubRequestError(
                        "forge returned HTTP 304 without a matching saved response",
                        retryable=True, status_code=304,
                    )
                raw, content_type = saved.raw, saved.content_type
            else:
                # Error responses need only enough bytes to enforce small caps;
                # their payload is never returned or used to choose the reason.
                limit = min(max_bytes + 1, 65_536) if response.status_code >= 400 else max_bytes + 1
                collected = bytearray()
                for chunk in response.iter_content(chunk_size=65_536):
                    collected.extend(chunk[:limit - len(collected)])
                    if len(collected) >= limit:
                        break
                raw = bytes(collected)
                content_type = response_headers.get("Content-Type", "")
        except requests.RequestException as exc:
            warning = (
                "; the write may have been applied; check pr_reviews / pr_comments "
                "before retrying"
                if not is_get else ""
            )
            if not warning:  # A write is never sent twice.
                note_unanswered("timeout" if isinstance(exc, requests.Timeout) else "transport")
            raise _ContentFreeGitHubRequestError(
                f"forge transport failed: {type(exc).__name__}{warning}", retryable=True,
            ) from exc
        finally:
            if response is not None:
                response.close()
        if len(raw) > max_bytes:
            if not truncate_text or response.status_code >= 400:
                raise _ContentFreeResponseTooLarge("forge response exceeded size limit")
            try:
                codecs.getincrementaldecoder("utf-8")("strict").decode(raw, final=False)
            except UnicodeDecodeError as exc:
                raise ForgeError("forge returned invalid text (binary file refused)") from exc
            prefix = raw[:max_bytes - len(_FILE_TRUNCATION_MARKER.encode("utf-8"))]
            return prefix.decode("utf-8", errors="ignore") + _FILE_TRUNCATION_MARKER
        if response.status_code >= 400:
            if is_get:
                note_unanswered(response.status_code, response_headers)
            retryable = response.status_code == 429 or response.status_code >= 500
            retryability = "retryable" if retryable else "not retryable"
            reasons = {
                401: "authentication failed",
                403: "operation forbidden",
                404: not_found,
                406: (
                    "forge diff unavailable or too large (HTTP 406, not retryable); "
                    "use pr_files / pr_file_content"
                ),
                409: "operation conflicted",
                422: "operation rejected",
                429: "rate limited",
            }
            raise _ContentFreeGitHubRequestError(
                reasons.get(
                    response.status_code,
                    f"forge request failed (HTTP {response.status_code}, {retryability})",
                ),
                retryable=retryable,
                status_code=response.status_code,
            )
        raw_file = accept == "application/vnd.github.raw"
        if not raw:
            payload = "" if raw_file else None
        elif raw_file or "application/json" not in content_type:
            try:
                payload = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                if raw_file:
                    raise ForgeError("forge returned invalid text (binary file refused)") from exc
                raise _ContentFreeForgeError("forge returned invalid text") from exc
        else:
            try:
                payload = json.loads(raw)
            except ValueError as exc:
                raise _ContentFreeForgeError("forge returned invalid JSON") from exc
        github_etags.github_etag_cache.remember(conditional, response.status_code, response_headers, raw, payload)
        return payload

    def _paginate(
        self, endpoint: str, *, collection_key: str | None = None,
        limit: int | None = None, merged_only: bool = False,
        predicate: Callable[[Mapping[str, Any]], bool] | None = None,
        require_objects: bool = False,
    ) -> list[Mapping[str, Any]]:
        """Count matching rows toward limit; limited queries return partial at 10 pages.

        Unlimited collections still raise on overflow. collection_key supports
        object-wrapped collections such as Actions jobs without losing this bound.
        """
        items: list[Mapping[str, Any]] = []
        separator = "&" if "?" in endpoint else "?"
        offset = 0
        page_size = 50
        for _ in range(_MAX_PAGES):
            # Filtering may reject every row, so retain scan depth independently
            # of the output limit. Keep any size reduction across later pages.
            if limit is not None and not merged_only and predicate is None:
                page_size = min(page_size, max(limit - len(items), 1))
            while True:
                # GitHub's page number is relative to per_page. Recompute it
                # after each shrink and discard any overlap with prior pages.
                page = offset // page_size + 1
                try:
                    payload = self._request(
                        "GET", f"{endpoint}{separator}per_page={page_size}&page={page}",
                    )
                    break
                except ForgeResponseTooLarge:
                    if page_size == 1:
                        raise
                    page_size = max(page_size // 2, 1)
            if collection_key is not None:
                payload = payload.get(collection_key) if isinstance(payload, Mapping) else None
            if not isinstance(payload, list):
                raise _ContentFreeForgeError("forge returned an invalid collection")
            if require_objects and (len(payload) > page_size or any(not isinstance(row, Mapping) for row in payload)):
                raise PRRemediationDeferred("incomplete PR comment collection")
            page_rows = payload[offset % page_size:]
            offset += len(page_rows)
            page_items = [
                item for item in page_rows
                if isinstance(item, Mapping)
                and (not merged_only or item.get("merged_at") is not None)
                and (predicate is None or predicate(item))
            ]
            items.extend(page_items)
            if limit is not None and len(items) >= limit:
                return items[:limit]
            if len(items) > _MAX_ITEMS:
                raise _ContentFreeResponseTooLarge("forge collection exceeded item limit")
            if len(payload) < page_size:
                return items
        if limit is not None:
            return items
        raise _ContentFreeResponseTooLarge("forge collection exceeded page limit")

    @staticmethod
    def _text(value: Any, limit: int = 65_536) -> str:
        return str(value or "")[:limit]

    @staticmethod
    def _body(value: str) -> str:
        if (
            not isinstance(value, str)
            or not value.strip()
            or "\x00" in value
            or len(value.encode("utf-8")) > _MAX_BODY_BYTES
        ):
            raise _ContentFreeForgeError("invalid or oversized body")
        return value

    @staticmethod
    def _path(value: str) -> str:
        parts = value.split("/") if isinstance(value, str) else []
        if (
            not parts
            or value.startswith("/")
            or any(part in {"", ".", ".."} for part in parts)
            or any(ord(character) < 32 for character in value)
            or len(value.encode("utf-8")) > 4_096
        ):
            raise _ContentFreeForgeError("invalid repository path")
        return value

    @staticmethod
    def _user(payload: Mapping[str, Any]) -> str:
        user = payload.get("user")
        return str(user.get("login", "")) if isinstance(user, Mapping) else ""

    def get_pull_request_snapshot(
        self, repository: str, number: int,
    ) -> NormalizedPullRequestSnapshot:
        """Fetch and normalize all authority-bearing PR facts server-side."""
        if (
            _REPOSITORY.fullmatch(repository) is None
            or not isinstance(number, int)
            or isinstance(number, bool)
            or number < 1
        ):
            raise _ContentFreeForgeError("invalid pull-request selector")
        data = self._request("GET", f"/repos/{repository}/pulls/{number}")
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid pull-request metadata")
        observed_number = data.get("number")
        if (
            not isinstance(observed_number, int)
            or isinstance(observed_number, bool)
            or observed_number != number
        ):
            raise _ContentFreeForgeError("forge returned invalid pull-request metadata")
        base = data.get("base") if isinstance(data.get("base"), Mapping) else {}
        head = data.get("head") if isinstance(data.get("head"), Mapping) else {}
        base_repo = base.get("repo") if isinstance(base.get("repo"), Mapping) else {}
        normalized_repo = str(base_repo.get("full_name", ""))
        head_repo = head.get("repo") if isinstance(head.get("repo"), Mapping) else {}
        normalized_head_repo = str(head_repo.get("full_name", ""))
        if normalized_repo.casefold() == repository.casefold() and _SHA.fullmatch(str(head.get("sha", ""))):
            from mimir.ci_job_logs import observe_ci_job_log_head

            observe_ci_job_log_head(repository, number, head["sha"])
        return NormalizedPullRequestSnapshot(
            repo=normalized_repo,
            state=str(data.get("state", "")),
            number=observed_number,
            author=self._user(data),
            head_repo=normalized_head_repo,
            head_remote=(
                "origin" if normalized_head_repo.lower() == repository.lower() else "source"
            ),
            head_ref=str(head.get("ref", "")),
            head_sha=str(head.get("sha", "")),
            base_ref=str(base.get("ref", "")),
            base_sha=str(base.get("sha", "")),
        )

    def get_pull_request_identity(
        self, repository: str, number: int,
    ) -> NormalizedPullRequestSnapshot:
        """Read the PR's identity/ref snapshot without projecting PR text."""
        return self.get_pull_request_snapshot(repository, number)

    def is_pull_request_queued(
        self, repository: str, number: int, *, expected_head: str | None = None,
    ) -> bool:
        """Read queue membership, optionally bound to the observed immutable head."""
        if (
            _REPOSITORY.fullmatch(repository) is None
            or type(number) is not int
            or number < 1
            or (expected_head is not None and (
                not isinstance(expected_head, str) or _SHA.fullmatch(expected_head) is None
            ))
        ):
            raise ForgeError("invalid pull-request selector")
        owner, name = repository.split("/")
        response = self._request("POST", "/graphql", body={
            "query": (
                "query($owner: String!, $name: String!, $number: Int!) {"
                " repository(owner: $owner, name: $name) {"
                " pullRequest(number: $number) { number headRefOid mergeQueueEntry { id } } } }"
            ),
            "variables": {"owner": owner, "name": name, "number": number},
        })
        diagnostic = "forge returned unavailable merge-queue metadata"
        if not isinstance(response, Mapping) or response.get("errors"):
            raise ForgeError(diagnostic)
        data = response.get("data")
        repo = data.get("repository") if isinstance(data, Mapping) else None
        pr = repo.get("pullRequest") if isinstance(repo, Mapping) else None
        if (
            not isinstance(pr, Mapping)
            or type(pr.get("number")) is not int
            or pr["number"] != number
            or (expected_head is not None and pr.get("headRefOid") != expected_head)
            or "mergeQueueEntry" not in pr
        ):
            raise ForgeError(diagnostic)
        entry = pr["mergeQueueEntry"]
        if entry is None:
            return False
        if not isinstance(entry, Mapping) or not isinstance(entry.get("id"), str) or not entry["id"]:
            raise ForgeError(diagnostic)
        return True

    def requires_up_to_date_branch(self, repository: str, branch: str, *, expected_tip: str) -> bool:
        """Read effective strict checks; raise if neither required nor not required is known."""
        if _REPOSITORY.fullmatch(repository) is None:
            raise ForgeError("invalid repository selector")
        owner, name = repository.split("/")
        diagnostic = "forge returned unavailable branch protection metadata"
        after = None
        classic_known = True
        for _ in range(_MAX_PAGES):
            response = self._request("POST", "/graphql", body={
                "query": (
                    "query($owner: String!, $name: String!, $ref: String!, $after: String) {"
                    " repository(owner: $owner, name: $name) { ref(qualifiedName: $ref) {"
                    " name prefix target { oid }"
                    " branchProtectionRule { requiresStatusChecks requiresStrictStatusChecks }"
                    " rules(first: 100, after: $after) { pageInfo { hasNextPage endCursor }"
                    " nodes { type parameters { ... on RequiredStatusChecksParameters {"
                    " strictRequiredStatusChecksPolicy requiredStatusChecks { context }"
                    " } } } } } } }"
                ),
                "variables": {
                    "owner": owner, "name": name, "ref": f"refs/heads/{branch}", "after": after,
                },
            })
            if not isinstance(response, Mapping):
                raise ForgeError(diagnostic)
            errors = response.get("errors", [])
            # GitHub can deny access to classic protection and still return
            # valid ref and ruleset data. Do not ignore errors on other fields.
            if not isinstance(errors, list) or any(
                not isinstance(error, Mapping)
                or error.get("type") != "FORBIDDEN"
                or error.get("path") != ["repository", "ref", "branchProtectionRule"]
                for error in errors
            ):
                raise ForgeError(diagnostic)
            data = response.get("data")
            repo = data.get("repository") if isinstance(data, Mapping) else None
            ref = repo.get("ref") if isinstance(repo, Mapping) else None
            target = ref.get("target") if isinstance(ref, Mapping) else None
            if (
                not isinstance(target, Mapping) or target.get("oid") != expected_tip
                or ref.get("name") != branch or ref.get("prefix") != "refs/heads/"
                or "branchProtectionRule" not in ref
            ):
                raise ForgeError(diagnostic)
            classic = ref["branchProtectionRule"]
            if classic is None:
                # A non-admin token can receive null without an error, even
                # when the branch has a classic rule. Only explicit false
                # flags can prove classic strict checks are not required.
                classic_known = False
            elif errors:
                raise ForgeError(diagnostic)
            else:
                if not isinstance(classic, Mapping) or any(
                    type(classic.get(key)) is not bool
                    for key in ("requiresStatusChecks", "requiresStrictStatusChecks")
                ):
                    raise ForgeError(diagnostic)
                if classic["requiresStatusChecks"] and classic["requiresStrictStatusChecks"]:
                    return True
            rules = ref.get("rules")
            if not isinstance(rules, Mapping) or not isinstance(rules.get("nodes"), list):
                raise ForgeError(diagnostic)
            for rule in rules["nodes"]:
                if not isinstance(rule, Mapping) or not isinstance(rule.get("type"), str):
                    raise ForgeError(diagnostic)
                if rule["type"] != "REQUIRED_STATUS_CHECKS":
                    continue
                params = rule.get("parameters")
                if (
                    not isinstance(params, Mapping)
                    or type(params.get("strictRequiredStatusChecksPolicy")) is not bool
                    or not isinstance(params.get("requiredStatusChecks"), list)
                ):
                    raise ForgeError(diagnostic)
                checks = params["requiredStatusChecks"]
                if any(not isinstance(check, Mapping) or not isinstance(check.get("context"), str)
                       or not check["context"] for check in checks):
                    raise ForgeError(diagnostic)
                if params["strictRequiredStatusChecksPolicy"] and checks:
                    return True
            page = rules.get("pageInfo")
            if not isinstance(page, Mapping) or type(page.get("hasNextPage")) is not bool:
                raise ForgeError(diagnostic)
            if not page["hasNextPage"]:
                if not classic_known:
                    raise ForgeError(diagnostic)
                return False
            cursor = page.get("endCursor")
            if not isinstance(cursor, str) or not cursor or cursor == after:
                raise ForgeError(diagnostic)
            after = cursor
        raise ForgeError(diagnostic)

    def author_is_trusted(self, repository: str, author: str) -> bool | None:
        """Share poller collaborator/org attestation, not payload trust claims."""
        from mimir.pollers import _github_author_is_trusted

        return _github_author_is_trusted(
            repository, author, self._token, timeout=self._timeout,
        )

    def get_head_commit_identity(self, scope: RepoPRActionScope) -> tuple[bool, str | None] | None:
        """Return GitHub's verification and linked committer for the pinned head."""
        data = self._request(
            "GET", f"/repos/{scope.head_repo}/commits/{scope.observed_head_sha}",
        )
        if not isinstance(data, Mapping) or data.get("sha") != scope.observed_head_sha:
            return None
        commit = data.get("commit")
        verification = commit.get("verification") if isinstance(commit, Mapping) else None
        verified = verification.get("verified") if isinstance(verification, Mapping) else None
        if type(verified) is not bool:
            return None
        # GitHub links the author from freely chosen email text; only the
        # verified committer is bound to the signing identity.
        committer = data.get("committer")
        login = committer.get("login") if isinstance(committer, Mapping) else None
        return verified, login if isinstance(login, str) and login else None

    def get_pull_request(self, scope: RepoPRActionScope) -> PullRequestProjection:
        repository, number = self._target(scope)
        data = self._request("GET", f"/repos/{repository}/pulls/{number}")
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid pull-request metadata")
        base = data.get("base") if isinstance(data.get("base"), Mapping) else {}
        head = data.get("head") if isinstance(data.get("head"), Mapping) else {}
        return PullRequestProjection(
            number=int(data.get("number", number)),
            title=self._text(data.get("title"), 1_024),
            state=self._text(data.get("state"), 32),
            author=self._user(data),
            draft=bool(data.get("draft", False)),
            base_ref=self._text(base.get("ref"), 255),
            head_ref=self._text(head.get("ref"), 255),
            head_sha=self._text(head.get("sha"), 64),
            mergeable=data.get("mergeable") if isinstance(data.get("mergeable"), bool) else None,
            created_at=self._text(data.get("created_at"), 64),
            updated_at=self._text(data.get("updated_at"), 64),
            merged_at=self._text(data.get("merged_at"), 64) if isinstance(data.get("merged_at"), str) else None,
            body=self._text(
                data.get("body") if isinstance(data.get("body"), str) else "",
                _MAX_BODY_BYTES,
            ).encode("utf-8")[:_MAX_BODY_BYTES].decode("utf-8", errors="ignore"),
        )

    def list_pull_requests(
        self, repository: str, *, state: str, base: str | None = None,
        head: str | None = None, limit: int = 30,
        author: str | None = None, merged_since: datetime | None = None,
    ) -> tuple[PullRequestSummary, ...]:
        """List bounded, updated-descending PR summaries from the fixed GitHub host."""
        if _REPOSITORY.fullmatch(repository) is None:
            raise ForgeError("invalid repository selector")
        if state not in {"open", "closed", "merged", "all"} or type(limit) is not int or not 1 <= limit <= 100:
            raise ForgeError("invalid pull-request list selector")
        query = {"state": "closed" if state == "merged" else state,
                 "sort": "updated", "direction": "desc"}
        if base is not None:
            query["base"] = base
        head_branch = head.partition(":")[2] if head is not None and ":" in head else head
        if head is not None:
            query["head"] = head if ":" in head else f"{repository.split('/')[0]}:{head}"

        def matches(item: Mapping[str, Any]) -> bool:
            head_data = item.get("head")
            if head_branch is not None and (
                not isinstance(head_data, Mapping) or head_data.get("ref") != head_branch
            ):
                return False
            if author is not None and self._user(item).casefold() != author.casefold():
                return False
            if merged_since is not None:
                merged_at = item.get("merged_at")
                if not isinstance(merged_at, str):
                    return False
                try:
                    merged = datetime.fromisoformat(merged_at.replace("Z", "+00:00"))
                    merged = merged.replace(tzinfo=merged.tzinfo or timezone.utc)
                except ValueError as exc:
                    raise ForgeError("forge returned invalid merged timestamp") from exc
                if merged < merged_since:
                    return False
            return True

        rows = self._paginate(
            f"/repos/{repository}/pulls?{urlencode(query)}",
            limit=limit, merged_only=state == "merged",
            predicate=matches if any(value is not None for value in (head, author, merged_since)) else None,
        )
        return tuple(
            PullRequestSummary(
                number=int(item.get("number", 0)),
                title=self._text(item.get("title"), 1_024),
                state="merged" if item.get("merged_at") is not None else self._text(item.get("state"), 32),
                author=self._text(self._user(item), 256),
                head_ref=self._text(head_data.get("ref"), 255),
                base_ref=self._text(base_data.get("ref"), 255),
                head_sha=self._text(head_data.get("sha"), 64),
                updated_at=self._text(item.get("updated_at"), 64),
                merged_at=self._text(item.get("merged_at"), 64) or None,
                url=self._text(item.get("html_url"), 4_096),
            )
            for item in rows
            for head_data, base_data in [(
                item.get("head") if isinstance(item.get("head"), Mapping) else {},
                item.get("base") if isinstance(item.get("base"), Mapping) else {},
            )]
        )

    def search_pull_requests(
        self, repository: str, *, query: str, state: str, base: str | None = None,
        head: str | None = None, author: str | None = None,
        merged_since: datetime | None = None, limit: int = 30,
    ) -> tuple[PullRequestSummary, ...]:
        """Search PRs server-side on the fixed GitHub host, before applying the limit."""
        if _REPOSITORY.fullmatch(repository) is None:
            raise ForgeError("invalid repository selector")
        if state not in {"open", "closed", "merged", "all"} or type(limit) is not int or not 1 <= limit <= 100:
            raise ForgeError("invalid pull-request search selector")
        qualifiers = [query, "is:pr", f"repo:{repository}"]
        if state != "all":
            qualifiers.append(f"is:{state}")
        if author is not None:
            qualifiers.append(f"author:{author}")
        if base is not None:
            qualifiers.append(f"base:{base}")
        if head is not None:
            qualifiers.append(f"head:{head.partition(':')[2] if ':' in head else head}")
        if merged_since is not None:
            qualifiers.append(f"merged:>={merged_since.date().isoformat()}")
        search_query = " ".join(qualifiers)
        # Validate the final query too: direct callers can supply selectors as
        # well as query text, and advanced search can otherwise escape repo:.
        if any(char in search_query for char in '\"()') or any(
            token.casefold() in {"or", "and", "not"} for token in search_query.split()
        ):
            raise ForgeError("pull-request search cannot contain quotes, parentheses, or boolean operators")
        # GitHub ORs repeated repo: qualifiers; reject even a duplicate of our repo.
        if search_query.casefold().count("repo:") != 1 or f"repo:{repository}" not in search_query.split():
            raise ForgeError("pull-request search must target exactly the configured repository")
        rows = self._paginate(
            f"/search/issues?{urlencode({'q': search_query, 'sort': 'updated', 'order': 'desc'})}",
            collection_key="items", limit=limit,
        )
        return tuple(
            PullRequestSummary(
                number=int(item.get("number", 0)),
                title=self._text(item.get("title"), 1_024),
                state="merged" if merged_at is not None else self._text(item.get("state"), 32),
                author=self._text(self._user(item), 256),
                head_ref="", base_ref="", head_sha="",
                updated_at=self._text(item.get("updated_at"), 64),
                merged_at=self._text(merged_at, 64) or None,
                url=self._text(item.get("html_url"), 4_096),
            )
            for item in rows
            for pr_data in [item.get("pull_request") if isinstance(item.get("pull_request"), Mapping) else {}]
            for merged_at in [pr_data.get("merged_at")]
        )

    def list_files(self, scope: RepoPRActionScope) -> tuple[FileProjection, ...]:
        repository, number = self._target(scope)
        if scope.pinned_review:
            files = self._pinned_comparison_files(scope)
        else:
            files = self._paginate(f"/repos/{repository}/pulls/{number}/files")
        return tuple(
            FileProjection(
                path=self._text(item.get("filename"), 4_096),
                status=self._text(item.get("status"), 32),
                additions=int(item.get("additions", 0)),
                deletions=int(item.get("deletions", 0)),
                changes=int(item.get("changes", 0)),
                patch=self._text(item.get("patch")) if item.get("patch") is not None else None,
            )
            for item in files
        )

    @staticmethod
    def _pinned_comparison(scope: RepoPRActionScope) -> str:
        base, head = scope.observed_base_sha, scope.observed_head_sha
        if not _SHA.fullmatch(base) or not _SHA.fullmatch(head):
            raise ForgeError("invalid pinned comparison endpoints")
        # GitHub accepts commit IDs here, including the canonical repository's
        # fetched PR head from a fork. No mutable pull ref participates.
        return f"/repos/{scope.canonical_repo}/compare/{base}...{head}"

    def _pinned_comparison_files(self, scope: RepoPRActionScope) -> list[Mapping[str, Any]]:
        try:
            comparison = self._request("GET", self._pinned_comparison(scope))
        except (_GitHubRequestError, ForgeResponseTooLarge) as exc:
            raise _PinnedComparisonIncomplete() from exc
        files = comparison.get("files") if isinstance(comparison, Mapping) else None
        # GitHub only includes changed files on the first comparison page and
        # caps the list at 300, without distinguishing exactly 300 from more.
        if (not isinstance(files, list) or len(files) >= _GITHUB_COMPARE_FILE_LIMIT
                or not all(isinstance(item, Mapping) for item in files)):
            raise _PinnedComparisonIncomplete()
        return files

    def get_diff(self, scope: RepoPRActionScope) -> str:
        repository, number = self._target(scope)
        files = self._pinned_comparison_files(scope) if scope.pinned_review else None
        try:
            data = self._request(
                "GET",
                self._pinned_comparison(scope) if scope.pinned_review else f"/repos/{repository}/pulls/{number}",
                accept="application/vnd.github.diff",
                max_bytes=_MAX_DIFF_FETCH_BYTES,
            )
        except (_GitHubRequestError, ForgeResponseTooLarge) as exc:
            if scope.pinned_review:
                raise _PinnedComparisonIncomplete() from exc
            raise
        if not isinstance(data, str):
            if scope.pinned_review:
                raise _PinnedComparisonIncomplete()
            raise ForgeError("forge returned an invalid diff")
        if files is not None and len(re.findall(r"(?m)^diff --git ", data)) != len(files):
            raise _PinnedComparisonIncomplete()
        return bound_diff(data)

    def get_file_content(self, scope: RepoPRActionScope, path: str) -> str:
        repository, _number = self._target(scope)
        # Validate before requesting the pinned commit or walking its tree.
        parts = path.split("/") if isinstance(path, str) else []
        if (
            not parts or not path or path.startswith("/")
            or any(part in {".", ".."} for part in parts)
            or any(not part for part in parts[1:]) or "\\" in path
            or any(ord(character) < 32 for character in path)
            or len(path.encode("utf-8")) > 4_096
        ):
            raise ForgeError("invalid repository path")
        # The pinned commit's Git tree proves every component's actual mode;
        # unlike Contents, it never dereferences a symlink to a regular file.
        commit = self._request(
            "GET", f"/repos/{repository}/git/commits/{scope.observed_head_sha}",
        )
        tree = commit.get("tree") if isinstance(commit, Mapping) else None
        tree_sha = tree.get("sha") if isinstance(tree, Mapping) else None
        if (
            not isinstance(commit, Mapping)
            or commit.get("sha") != scope.observed_head_sha
            or not isinstance(tree_sha, str) or _SHA.fullmatch(tree_sha) is None
        ):
            raise ForgeError("file content refused: scoped commit tree is unavailable")
        for index, part in enumerate(parts):
            listing = self._request("GET", f"/repos/{repository}/git/trees/{tree_sha}")
            entries = listing.get("tree") if isinstance(listing, Mapping) else None
            if not isinstance(entries, list):
                raise ForgeError("file content refused: scoped tree is unavailable")
            matches = [entry for entry in entries if isinstance(entry, Mapping) and entry.get("path") == part]
            if not matches:
                missing = f" (missing component {part!r})" if index < len(parts) - 1 else ""
                raise ForgeError(
                    f"file content refused: path not found at scoped head "
                    f"{scope.observed_head_sha[:12]}{missing}; list the PR's changed paths "
                    "with pr_files, or check the path's spelling"
                )
            if len(matches) != 1:
                raise ForgeError("file content refused: scoped tree is unavailable")
            entry = matches[0]
            final = index == len(parts) - 1
            if final:
                if (
                    entry.get("type") != "blob" or entry.get("mode") not in {"100644", "100755"}
                ):
                    raise ForgeError("file content refused: path is not a regular file at scoped head")
            elif entry.get("type") != "tree" or entry.get("mode") != "040000":
                raise ForgeError("file content refused: path crosses a symlink or submodule")
            tree_sha = entry.get("sha")
            if not isinstance(tree_sha, str) or _SHA.fullmatch(tree_sha) is None:
                raise ForgeError("file content refused: invalid scoped tree entry")
        # Fetch the verified blob once: no base64 Contents metadata response
        # can exceed the smaller JSON cap before this bounded raw read.
        data = self._request(
            "GET", f"/repos/{repository}/git/blobs/{tree_sha}",
            accept="application/vnd.github.raw",
            max_bytes=_MAX_DIFF_FETCH_BYTES, not_found="file not found at scoped head",
            truncate_text=True,
        )
        if not isinstance(data, str):
            raise ForgeError("file content refused: directory, symlink or submodule response")
        return data

    def list_checks(self, scope: RepoPRActionScope) -> tuple[CheckProjection, ...]:
        repository, _number = self._target(scope)
        data = self._request(
            "GET", f"/repos/{repository}/commits/{scope.observed_head_sha}/check-runs?per_page=100",
        )
        rows = data.get("check_runs") if isinstance(data, Mapping) else None
        if not isinstance(rows, list) or len(rows) > _MAX_ITEMS:
            raise ForgeError("forge returned invalid checks")
        return tuple(
            CheckProjection(
                name=self._text(item.get("name"), 512),
                status=self._text(item.get("status"), 32),
                conclusion=self._text(item.get("conclusion"), 32) or None,
                started_at=self._text(item.get("started_at"), 64) or None,
                completed_at=self._text(item.get("completed_at"), 64) or None,
                details_url=(
                    self._text(item.get("details_url"), 4_096)
                    or self._text(item.get("html_url"), 4_096)
                    or None
                ),
            )
            for item in rows if isinstance(item, Mapping)
        )

    def get_job_log(
        self, scope: RepoPRActionScope, job_id: int, run_id: int | None = None,
    ) -> CIJobLog:
        """Read one failing job only after independently binding its run and head."""
        self._verify_failing_job(scope, job_id, run_id)
        repository, _number = self._target(scope)
        text, error = self._bounded_job_log(repository, job_id)
        if error:
            raise ForgeError(error)
        from .ci import capture_full_job_log

        # Optional evidence must never hide a successfully captured excerpt.
        full_log = None
        if os.environ.get("MIMIR_HOME"):
            try:
                full_log = capture_full_job_log(
                    repository, job_id, token=self._token, timeout=self._timeout,
                )
            except Exception:  # noqa: BLE001 - optional evidence fails closed, without raw diagnostics
                pass
        return CIJobLog(text.decode("utf-8"), full_log)

    def _bounded_job_log(self, repository: str, job_id: int) -> tuple[bytes, str]:
        from .ci import capture_job_log

        return capture_job_log(
            repository, job_id, token=self._token, limit=LOG_EXCERPT_BYTES, timeout=self._timeout,
        )

    def _verify_failing_job(
        self, scope: RepoPRActionScope, job_id: int, run_id: int | None, *, check_id: int | None = None,
    ) -> None:
        repository, _number = self._target(scope)
        for name, value in (("job_id", job_id), ("run_id", run_id)):
            if name == "run_id" and value is None:
                continue
            if type(value) is not int or value < 1:
                raise ForgeError(f"{name} must be a positive integer")
        job = self._request(
            "GET", f"/repos/{repository}/actions/jobs/{job_id}",
            not_found="job not found",
        )
        if not isinstance(job, Mapping):
            raise ForgeError("invalid job metadata")
        observed_run = job.get("run_id")
        if (
            type(job.get("id")) is not int or job["id"] != job_id
            or type(observed_run) is not int or observed_run < 1
            or (run_id is not None and observed_run != run_id)
            or job.get("head_sha") != scope.observed_head_sha
            or not isinstance(job.get("run_url"), str)
            or job["run_url"].casefold() != f"https://api.github.com/repos/{repository}/actions/runs/{observed_run}".casefold()
        ):
            raise ForgeError("job is outside the scoped repository/run/head")
        if check_id is not None and job.get("check_run_url") != (
            f"https://api.github.com/repos/{repository}/check-runs/{check_id}"
        ):
            raise ForgeError("job is outside the scoped check")
        run = self._request(
            "GET", f"/repos/{repository}/actions/runs/{observed_run}",
            not_found="run not found",
        )
        if not isinstance(run, Mapping):
            raise ForgeError("invalid run metadata")
        repo = run.get("repository")
        repo_name = repo.get("full_name") if isinstance(repo, Mapping) else None
        if (
            type(run.get("id")) is not int or run["id"] != observed_run
            or not isinstance(repo_name, str)
            or repo_name.casefold() != repository.casefold()
            or run.get("head_sha") != scope.observed_head_sha
        ):
            raise ForgeError("run is outside the scoped repository/run/head")
        if getattr(scope, "pr_handoff", None) is not None:
            actor = self._user({"user": run.get("actor")})
            if not _handoff_login(actor) or self.author_is_trusted(repository, actor) is not True:
                raise ForgeError("job log refused: the CI actor is not independently trusted")
        # A finished job's log is available even while sibling jobs are queued.
        if job.get("status") != "completed":
            raise ForgeReadUnavailable()
        if job.get("conclusion") not in _FAILED_JOB_CONCLUSIONS:
            raise ForgeError("job is not a completed failing job")
        if check_id is not None and (run.get("status") != "completed"
                                     or run.get("conclusion") not in _FAILED_JOB_CONCLUSIONS):
            raise ForgeError("run is not a completed failing run")

    def remediation_ci_evidence(
        self, scope: RepoPRActionScope, *, expected_proof: str | None = None, capture_logs: bool = True,
        expected_jobs: tuple[GithubCIFailureJob, ...] = (),
    ) -> RemediationCIEvidence:
        from .worklink.compute import PRRemediationCI

        repository, _number = self._target(scope)
        head = scope.observed_head_sha

        def observe() -> _RemediationCIGeneration:
            return observe_remediation_ci(repository, head, lambda path: self._request("GET", f"/{path}"))

        generation = observe()
        if expected_proof is not None:
            _require_current_ci(generation, expected_proof, expected_jobs)
        evidence = []
        rows = generation.failed
        for row in sorted(rows, key=lambda row: row["id"])[:4]:
            check_id = row["id"]
            job = generation.jobs[check_id]
            run_id, job_id = job.run_id, job.job_id
            identifiers = (repository, head, check_id, run_id, job_id)
            if scope.pr_handoff is not None:
                try:
                    self._verify_failing_job(scope, job_id, run_id, check_id=check_id)
                except ForgeError:
                    evidence.append(PRRemediationCI(*identifiers, availability="unavailable"))
                    continue
            text, error = self._bounded_job_log(repository, job_id) if capture_logs else (b"", "")
            log = text.decode("utf-8", errors="replace") if not error else ""
            failure = _remediation_test_failure(log) if expected_proof and log and not text.endswith(TRUNCATION_MARKER) else None
            excerpt, truncated = _bounded_remediation_excerpt(log)
            evidence.append(PRRemediationCI(
                *identifiers, availability="available" if excerpt else "reference_only",
                excerpt=excerpt, truncated=truncated or bool(log and text.endswith(TRUNCATION_MARKER)),
                failure_diagnostics=(failure,) if failure else (),
            ))
        if expected_proof is not None and capture_logs:
            # The old job can remain readable after a same-head rerun.
            _require_current_ci(observe(), expected_proof, expected_jobs)
        return RemediationCIEvidence(tuple(evidence), len(rows) <= 4)

    def list_run_jobs(self, repository: str, run_id: int) -> list[dict[str, Any]]:
        """Return only bounded job and failed-step metadata for a named run."""
        if _REPOSITORY.fullmatch(repository) is None or type(run_id) is not int or run_id < 1:
            raise ForgeError("invalid workflow run selector")
        jobs = self._paginate(
            f"/repos/{repository}/actions/runs/{run_id}/jobs",
            collection_key="jobs", limit=100,
        )
        return [
            {
                "id": job.get("id") if type(job.get("id")) is int else None,
                "name": self._text(job.get("name"), 200),
                "status": self._text(job.get("status"), 32),
                "conclusion": self._text(job.get("conclusion"), 32) or None,
                "started_at": self._text(job.get("started_at"), 64) or None,
                "completed_at": self._text(job.get("completed_at"), 64) or None,
                "failed_steps": [
                    {
                        "number": step.get("number") if type(step.get("number")) is int else None,
                        "name": self._text(step.get("name"), 200),
                        "conclusion": self._text(step.get("conclusion"), 32),
                    }
                    for step in (job.get("steps") if isinstance(job.get("steps"), list) else [])[:100]
                    if isinstance(step, Mapping) and step.get("conclusion") == "failure"
                ],
            }
            for job in jobs
        ]

    @classmethod
    def _run_projection(cls, run: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "id": run.get("id") if type(run.get("id")) is int else None,
            "name": cls._text(run.get("name"), 200),
            "display_title": cls._text(run.get("display_title"), 200),
            "status": cls._text(run.get("status"), 32),
            "conclusion": cls._text(run.get("conclusion"), 32) or None,
            "event": cls._text(run.get("event"), 100),
            "head_branch": cls._text(run.get("head_branch"), 200),
            "head_sha": cls._text(run.get("head_sha"), 64),
            "head_repository": cls._text(
                run.get("head_repository", {}).get("full_name")
                if isinstance(run.get("head_repository"), Mapping) else None, 200,
            ),
            "run_attempt": run.get("run_attempt") if type(run.get("run_attempt")) is int else None,
            "workflow_id": run.get("workflow_id") if type(run.get("workflow_id")) is int else None,
            "created_at": cls._text(run.get("created_at"), 64) or None,
            "updated_at": cls._text(run.get("updated_at"), 64) or None,
            "run_started_at": cls._text(run.get("run_started_at"), 64) or None,
        }

    def get_run(self, repository: str, run_id: int) -> dict[str, Any]:
        if _REPOSITORY.fullmatch(repository) is None or type(run_id) is not int or run_id < 1:
            raise ForgeError("invalid workflow run selector")
        run = self._request("GET", f"/repos/{repository}/actions/runs/{run_id}")
        if not isinstance(run, Mapping):
            raise ForgeError("invalid run metadata")
        return self._run_projection(run)

    def list_runs(
        self, repository: str, branch: str, workflow_id: int | None, limit: int,
    ) -> list[dict[str, Any]]:
        if (
            _REPOSITORY.fullmatch(repository) is None
            or not isinstance(branch, str) or not branch
            or (workflow_id is not None and (type(workflow_id) is not int or workflow_id < 1))
            or type(limit) is not int or not 1 <= limit <= 20
        ):
            raise ForgeError("invalid workflow runs selector")
        path = (
            f"/repos/{repository}/actions/workflows/{workflow_id}/runs"
            if workflow_id is not None else f"/repos/{repository}/actions/runs"
        )
        runs = self._paginate(
            f"{path}?branch={quote(branch, safe='')}",
            collection_key="workflow_runs", limit=limit,
        )
        return [self._run_projection(run) for run in runs]

    def list_reviews(self, scope: RepoPRActionScope) -> tuple[ReviewProjection, ...]:
        repository, number = self._target(scope)
        return tuple(self._review(item) for item in self._paginate(
            f"/repos/{repository}/pulls/{number}/reviews"
        ))

    def _review(self, item: Mapping[str, Any]) -> ReviewProjection:
        return ReviewProjection(
            id=self._text(item.get("id"), 64),
            author=self._user(item),
            state=self._text(item.get("state"), 32).lower(),
            body=self._text(item.get("body")),
            submitted_at=self._text(item.get("submitted_at"), 64) or None,
            commit_sha=self._text(item.get("commit_id"), 64) or None,
        )

    def list_comments(self, scope: RepoPRActionScope, *, require_complete: bool = False) -> tuple[CommentProjection, ...]:
        repository, number = self._target(scope)
        issue = self._paginate(f"/repos/{repository}/issues/{number}/comments", require_objects=require_complete)
        inline = self._paginate(f"/repos/{repository}/pulls/{number}/comments", require_objects=require_complete)
        if require_complete:
            for rows, collection, field in ((issue, "issues", "issue_url"), (inline, "pulls", "pull_request_url")):
                target = f"https://api.github.com/repos/{repository}/{collection}/{number}".casefold()
                if (any(not _positive_id(row.get("id")) or not isinstance(row.get("body"), str)
                        or len(row["body"]) > 65_536 or str(row.get(field)).casefold() != target for row in rows)
                        or len({row["id"] for row in rows}) != len(rows)):
                    raise PRRemediationDeferred("incomplete PR comment versions")
        return tuple(self._comment(item) for item in (*issue, *inline))

    def _comment(self, item: Mapping[str, Any]) -> CommentProjection:
        line = item.get("line") or item.get("original_line")
        return CommentProjection(
            id=self._text(item.get("id"), 64),
            author=self._user(item),
            body=self._text(item.get("body")),
            created_at=self._text(item.get("created_at"), 64),
            updated_at=self._text(item.get("updated_at"), 64),
            path=self._text(item.get("path"), 4_096) or None,
            line=int(line) if isinstance(line, int) and not isinstance(line, bool) else None,
        )

    def list_review_requests(
        self, scope: RepoPRActionScope,
    ) -> tuple[ReviewRequestProjection, ...]:
        repository, number = self._target(scope)
        data = self._request("GET", f"/repos/{repository}/pulls/{number}/requested_reviewers")
        if not isinstance(data, Mapping):
            raise ForgeError("forge returned invalid review requests")
        users = data.get("users") if isinstance(data.get("users"), list) else []
        teams = data.get("teams") if isinstance(data.get("teams"), list) else []
        if len(users) + len(teams) > _MAX_ITEMS:
            raise ForgeResponseTooLarge("review requests exceeded item limit")
        return tuple(
            [
                ReviewRequestProjection(self._text(item.get("login"), 256), "user")
                for item in users if isinstance(item, Mapping)
            ]
            + [
                ReviewRequestProjection(self._text(item.get("slug"), 256), "team")
                for item in teams if isinstance(item, Mapping)
            ]
        )

    @staticmethod
    def _starved_ci_policy(repository: str) -> StarvedCIException | None:
        from pathlib import Path

        from yaml import YAMLError
        from .repository import RepositoryInventory

        home = os.environ.get("MIMIR_HOME", "").strip()
        if not home:
            return None
        try:
            config = RepositoryInventory.load(Path(home) / "repositories.yaml").repository(repository)
        except (OSError, ValueError, YAMLError) as exc:
            raise _ContentFreeForgeError(
                "approval refused: repository review policy could not be read; next ordinary review event retries",
            ) from exc
        return config.starved_ci_exception if config is not None else None

    def _queued_review_job_blocker(
        self, repository: str, head: str, check: Mapping, *, min_queued_minutes: int,
    ) -> str | None:
        from .worklink.ci_gate import queued_runner_starvation_blocker

        details_url = check.get("details_url")
        match = re.fullmatch(
            rf"https://github\.com/{re.escape(repository)}/actions/runs/([1-9][0-9]{{0,19}})/job/([1-9][0-9]{{0,19}})",
            details_url, re.I,
        ) if isinstance(details_url, str) else None
        check_id = check.get("id")
        if match is None or type(check_id) is not int or check_id < 1:
            return "CI queued check is not bound to a repository Actions job"
        run_id, job_id = map(int, match.groups())
        try:
            job = self._request("GET", f"/repos/{repository}/actions/jobs/{job_id}")
        except (ForgeError, requests.RequestException):
            return "CI queued Actions job could not be read"
        check_url = job.get("check_run_url") if isinstance(job, Mapping) else None
        if (
            not isinstance(job, Mapping) or job.get("id") != job_id or job.get("run_id") != run_id
            or job.get("head_sha") != head or not isinstance(check_url, str)
            or check_url.casefold() != f"https://api.github.com/repos/{repository}/check-runs/{check_id}".casefold()
        ):
            return "CI queued Actions job is not bound to the repository check and authorized head"
        return queued_runner_starvation_blocker(
            job, min_queued_minutes=min_queued_minutes, now=datetime.now(timezone.utc),
        )

    def _attestor_is_admin(self, repository: str, login: str, user_id: int) -> bool:
        try:
            permission = self._request("GET", f"/repos/{repository}/collaborators/{login}/permission")
            user = permission.get("user") if isinstance(permission, Mapping) else None
            return (
                isinstance(user, Mapping) and user.get("id") == user_id
                and isinstance(user.get("login"), str) and user["login"].casefold() == login.casefold()
                and permission.get("permission") == "admin"
                and self.author_is_trusted(repository, login) is True
            )
        except (ForgeError, requests.RequestException):
            return False

    def _qualifier_contains_head(self, repository: str, head: str, qualifier: str) -> bool:
        try:
            # The ancestry fields are on every page; file patches are only on
            # page one and can exceed the adapter's response bound.
            comparison = self._request(
                "GET", f"/repos/{repository}/compare/{head}...{qualifier}?per_page=1&page=2",
            )
        except (ForgeError, requests.RequestException):
            return False
        merge_base = comparison.get("merge_base_commit") if isinstance(comparison, Mapping) else None
        return (
            isinstance(merge_base, Mapping) and merge_base.get("sha") == head
            and comparison.get("status") == ("identical" if head == qualifier else "ahead")
        )

    def _local_verify_attestation(self, repository: str, number: int, head: str) -> LocalVerifyAttestation | str:
        try:
            comments = self._paginate(f"/repos/{repository}/issues/{number}/comments")
        except (ForgeError, requests.RequestException):
            return "CI local verify attestations could not be read"
        blocker = "CI exception requires a passing local verify attestation"
        admin_required = "CI local verify attestation requires a trusted repository admin"
        ancestry_required = "CI attestation qualifier ancestry does not prove the authorized head"
        is_admin = cache(self._attestor_is_admin)
        for comment in reversed(comments):
            comment_id = comment.get("id")
            qualifier = local_verify_qualifier(comment.get("body"))
            if qualifier is None or type(comment_id) is not int or comment_id < 1:
                continue
            user = comment.get("user")
            login = user.get("login") if isinstance(user, Mapping) else None
            user_id = user.get("id") if isinstance(user, Mapping) else None
            if (
                not isinstance(login, str) or not _REVIEWER.fullmatch(login)
                or type(user_id) is not int or user_id < 1
                or not is_admin(repository, login, user_id)
            ):
                if blocker != ancestry_required:
                    blocker = admin_required
                continue
            if self._qualifier_contains_head(repository, head, qualifier):
                return LocalVerifyAttestation(qualifier, comment_id)
            blocker = ancestry_required
        return blocker

    def _review_ci(self, repository: str, head: str, *, all_check_runs: bool = False) -> tuple[object, object]:
        check_runs = f"/repos/{repository}/commits/{head}/check-runs?per_page=100"
        if all_check_runs:
            # A queued rerun must not hide a completed failure on this head.
            check_runs += "&filter=all"
        try:
            return (
                self._request("GET", check_runs),
                self._request("GET", f"/repos/{repository}/commits/{head}/status"),
            )
        except (ForgeError, requests.RequestException) as exc:
            raise _ContentFreeForgeError(
                "approval refused: CI checks could not be read; next ordinary review event retries live CI",
            ) from exc

    def _starved_approval(
        self, repository: str, number: int, head: str, policy: StarvedCIException,
    ) -> ApprovalDecision:
        @cache
        def attest() -> LocalVerifyAttestation | str:
            return self._local_verify_attestation(repository, number, head)

        evidence = StarvedCIReview(
            policy.required_passing_checks,
            lambda check: self._queued_review_job_blocker(
                repository, head, check, min_queued_minutes=policy.min_queued_minutes,
            ),
            attest,
        )
        checks, statuses = self._review_ci(repository, head, all_check_runs=True)
        decision = approval_decision(checks, statuses, expected_head=head, starved_ci=evidence)
        if decision.attestation is not None:
            # Comment, permission and Compare reads can take time. Recheck CI
            # after them so a job that started or failed meanwhile still blocks.
            checks, statuses = self._review_ci(repository, head, all_check_runs=True)
            decision = approval_decision(checks, statuses, expected_head=head, starved_ci=evidence)
        return decision

    def submit_review(
        self, scope: RepoPRActionScope, verdict: ReviewVerdict, body: str,
    ) -> ReviewProjection:
        repository, number = self._target(scope)
        body = self._body(body)
        events = {
            ReviewVerdict.APPROVE: "APPROVE",
            ReviewVerdict.COMMENT: "COMMENT",
            ReviewVerdict.REQUEST_CHANGES: "REQUEST_CHANGES",
        }
        self._confirm_effect_identity(scope)
        if verdict == ReviewVerdict.APPROVE:
            try:
                live = self._request("GET", f"/repos/{repository}/pulls/{number}")
            except ForgeError as exc:
                raise _ContentFreeForgeError("approval refused: reviewed PR head could not be read; next ordinary review event retries") from exc
            if not isinstance(live, Mapping) or not isinstance(live.get("head"), Mapping) or live["head"].get("sha") != scope.observed_head_sha:
                raise _ContentFreeForgeError("approval refused: reviewed PR head is no longer current; operator action required: review the current head")
            checks, statuses = self._review_ci(repository, scope.observed_head_sha)
            blocker = approval_blocker(checks, statuses, expected_head=scope.observed_head_sha)
            if blocker and (policy := self._starved_ci_policy(repository)) is not None:
                decision = self._starved_approval(repository, number, scope.observed_head_sha, policy)
                if decision.blocker:
                    raise _ContentFreeForgeError(
                        f"approval refused: {decision.blocker}; next ordinary review event retries live CI",
                    )
                if decision.attestation is not None:
                    body = f"{body}\n\n{decision.attestation.review_note()}"
                blocker = None
            if blocker:
                message = f"approval refused: {blocker}; next ordinary review event retries live CI"
                if blocker in _CONTENT_FREE_APPROVAL_BLOCKERS:
                    raise _ContentFreeForgeError(message)
                raise ForgeError(message)
            try:
                live = self._request("GET", f"/repos/{repository}/pulls/{number}")
            except (ForgeError, requests.RequestException) as exc:
                raise _ContentFreeForgeError("approval refused: reviewed PR head could not be read; next ordinary review event retries") from exc
            if not isinstance(live, Mapping) or not isinstance(live.get("head"), Mapping) or live["head"].get("sha") != scope.observed_head_sha:
                raise _ContentFreeForgeError("approval refused: reviewed PR head is no longer current; operator action required: review the current head")
        data = self._request(
            "POST",
            f"/repos/{repository}/pulls/{number}/reviews",
            body={"commit_id": scope.observed_head_sha, "event": events[verdict], "body": body},
        )
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid review result")
        return self._review(data)

    def add_inline_review_comment(
        self, scope: RepoPRActionScope, *, path: str, line: int, body: str,
    ) -> CommentProjection:
        repository, number = self._target(scope)
        path = self._path(path)
        body = self._body(body)
        if isinstance(line, bool) or not isinstance(line, int) or not 1 <= line <= 10_000_000:
            raise _ContentFreeForgeError("invalid line")
        self._confirm_effect_identity(scope)
        data = self._request(
            "POST",
            f"/repos/{repository}/pulls/{number}/comments",
            body={
                "body": body,
                "commit_id": scope.observed_head_sha,
                "path": path,
                "line": line,
                "side": "RIGHT",
            },
        )
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid comment result")
        return self._comment(data)

    def add_pull_request_comment(
        self, scope: RepoPRActionScope, body: str,
    ) -> CommentProjection:
        repository, number = self._target(scope)
        body = self._body(body)
        self._confirm_effect_identity(scope)
        data = self._request(
            "POST", f"/repos/{repository}/issues/{number}/comments", body={"body": body},
        )
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid comment result")
        return self._comment(data)

    def edit_pull_request_body(self, scope: RepoPRActionScope, body: str) -> None:
        """Update only the description, never other pull-request metadata."""
        repository, number = self._target(scope)
        body = self._body(body)
        self._confirm_effect_identity(scope)
        self._request(
            "PATCH", f"/repos/{repository}/pulls/{number}", body={"body": body},
        )

    def mark_pull_request_ready(
        self, scope: RepoPRActionScope, *, rerequested_reviews: frozenset[str] = frozenset(),
    ) -> None:
        """Promote only an attested own PR with complete green hosted evidence."""
        _require_own_pr_edit(scope)
        repository, number = self._target(scope)
        self._confirm_effect_identity(scope)
        endpoint = f"/repos/{repository}/pulls/{number}"

        def live_pr() -> Mapping[str, Any]:
            live = self._request("GET", endpoint)
            if not isinstance(live, Mapping) or self._user(live) != scope.principal:
                raise _ContentFreeForgeError("pr_mark_ready refused: other_pr_author")
            if live.get("state") != "open":
                raise _ContentFreeForgeError("pr_mark_ready refused: pr_not_open")
            head = live.get("head")
            if not isinstance(head, Mapping) or head.get("sha") != scope.observed_head_sha:
                raise _ContentFreeForgeError("pr_mark_ready refused: head_moved")
            return live

        def live_ci() -> None:
            try:
                checks = self._request(
                    "GET", f"/repos/{repository}/commits/{scope.observed_head_sha}/check-runs?per_page=100",
                )
                statuses = self._request(
                    "GET", f"/repos/{repository}/commits/{scope.observed_head_sha}/status?per_page=100",
                )
            except (ForgeError, requests.RequestException) as exc:
                raise _ContentFreeForgeError("pr_mark_ready refused: ci_unavailable; next ordinary PR event retries live CI") from exc
            blocker = approval_blocker(checks, statuses, expected_head=scope.observed_head_sha)
            if (blocker or not isinstance(statuses, Mapping)
                    or type(statuses.get("total_count")) is not int
                    or statuses["total_count"] != len(statuses["statuses"])):
                raise _ContentFreeForgeError("pr_mark_ready refused: ci_not_green_at_head; next ordinary PR event retries live CI")

        live_pr()
        live_ci()

        blocking = _changes_requests(self.list_reviews(scope))
        if blocking:
            commit = self._request("GET", f"/repos/{repository}/commits/{scope.observed_head_sha}")
            try:
                if commit["sha"] != scope.observed_head_sha:
                    raise ValueError("commit mismatch")
                committed_at = _forge_timestamp(commit["commit"]["committer"]["date"])
            except (KeyError, TypeError, ValueError) as exc:
                raise _ContentFreeForgeError("pr_mark_ready refused: review_head_unverified") from exc
            for review in blocking:
                try:
                    newer = (review.commit_sha == scope.observed_head_sha
                             or _forge_timestamp(review.submitted_at) >= committed_at)
                except ValueError as exc:
                    raise _ContentFreeForgeError("pr_mark_ready refused: review_head_unverified") from exc
                if newer and review.id not in rerequested_reviews:
                    raise _ContentFreeForgeError("pr_mark_ready refused: changes_requested_after_head")

        # Re-read after CI/reviews, immediately before the mutation. GitHub's
        # ready mutation has no expectedHeadOid argument.
        live_ci()
        live = live_pr()
        node_id = live.get("node_id")
        if not isinstance(node_id, str) or not node_id:
            raise _ContentFreeForgeError("pr_mark_ready refused: pr_identity_unavailable")
        result = self._request("POST", "/graphql", body={
            "query": (
                "mutation($id: ID!) { markPullRequestReadyForReview(input: {pullRequestId: $id})"
                " { pullRequest { id isDraft } } }"
            ),
            "variables": {"id": node_id},
        })
        try:
            pr = result["data"]["markPullRequestReadyForReview"]["pullRequest"]
            valid = not result.get("errors") and pr["id"] == node_id and pr["isDraft"] is False
        except (KeyError, TypeError):
            valid = False
        if not valid:
            raise _ContentFreeForgeError("pr_mark_ready refused: ready_not_confirmed")

    def get_open_issue_target(self, repository: str, issue: int) -> IssueTarget:
        """Resolve an exact open issue from server-returned identity fields."""
        if (
            _REPOSITORY.fullmatch(repository) is None
            or not isinstance(issue, int)
            or isinstance(issue, bool)
            or issue < 1
        ):
            raise _ContentFreeForgeError("invalid issue selector")
        target = self._request(
            "GET", f"/repos/{repository}/issues/{issue}", not_found="issue not found",
        )
        if not isinstance(target, Mapping):
            raise _ContentFreeForgeError("forge returned invalid issue result")
        if target.get("pull_request") is not None:
            raise _ContentFreeForgeError("target is a pull request; use the pull-request comment path")
        if target.get("state") != "open":
            raise _ContentFreeForgeError("issue is not open")
        observed_number = target.get("number")
        repository_url = target.get("repository_url")
        prefix = "https://api.github.com/repos/"
        observed_repo = (
            repository_url.removeprefix(prefix)
            if isinstance(repository_url, str) and repository_url.startswith(prefix)
            else ""
        )
        if (
            not isinstance(observed_number, int)
            or isinstance(observed_number, bool)
            or observed_number != issue
            or _REPOSITORY.fullmatch(observed_repo) is None
            or observed_repo.casefold() != repository.casefold()
        ):
            raise _ContentFreeForgeError("forge returned mismatched issue identity")
        return IssueTarget(observed_repo, observed_number)

    def add_issue_comment(
        self, repository: str, issue: int, body: str,
    ) -> CommentProjection:
        """Comment on a server-resolved open issue, never a pull request."""
        body = self._body(body)
        target = self.get_open_issue_target(repository, issue)
        data = self._request(
            "POST",
            f"/repos/{target.canonical_repo}/issues/{target.issue_number}/comments",
            body={"body": body},
        )
        if not isinstance(data, Mapping):
            raise _ContentFreeForgeError("forge returned invalid comment result")
        return self._comment(data)

    def rerequest_review(self, scope: RepoPRActionScope, reviewer: str) -> None:
        repository, number = self._target(scope)
        if _REVIEWER.fullmatch(reviewer) is None:
            raise _ContentFreeForgeError("invalid reviewer")
        self._confirm_effect_identity(scope)
        self._request(
            "POST",
            f"/repos/{repository}/pulls/{number}/requested_reviewers",
            body={"reviewers": [reviewer]},
        )

from .github_trust import WithheldItem, placeholder, sanitize_login, sanitize_url
from .tracker.record import strip_external_record
from .ci import LOG_EXCERPT_BYTES, TRUNCATION_MARKER, clean_log_tail

import asyncio
import hashlib
import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time as _clock
import unicodedata
from dataclasses import asdict
from uuid import uuid4
from datetime import date, datetime, time, timezone
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from langchain.tools import ToolRuntime
from langchain_core.tools import StructuredTool, ToolException, tool
from langchain_core.tools.base import create_schema_from_function
from pydantic import StrictInt

from mimir.redaction import redact_text
from mimir.models import AuthContext
from .policy import (
    RepoPRActionScope, RepoPRScopeRegistry, RepoReviewState,
    ServerDiscoveredPRScopeStore, ServerDiscoveredPRStates,
)
from mimir.tools.refusals import ToolPolicyRefusal

log = logging.getLogger(__name__)

_BODY_MAX_BYTES = 65_536
_PATH_MAX_BYTES = 4_096
_REPOSITORY = re.compile(r"[A-Za-z0-9._-]{1,100}/[A-Za-z0-9._-]{1,100}")
_REVIEWER = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})")
_BOT_LOGIN = re.compile(r"[A-Za-z0-9-]{1,39}\[bot\]", re.I)
_DIAGNOSTIC_LOGIN = re.compile(r"(?:[A-Za-z0-9_.-]{1,100}|[A-Za-z0-9-]{1,39}\[bot\])", re.I)
_CHECK_NAME = re.compile(r"[A-Za-z0-9 _./()\[\],-]{1,128}")
_CHECK_STATUSES = frozenset({"queued", "in_progress", "completed", "waiting", "pending", "requested"})
_CHECK_CONCLUSIONS = frozenset({
    "success", "failure", "neutral", "cancelled", "skipped", "timed_out",
    "action_required", "startup_failure", "stale",
})
_ESCALATION_DESCRIPTION_MAX_BYTES = 4_096
_ESCALATION_ATTEMPT_MAX_BYTES = 512
_ESCALATION_MAX_ATTEMPTS = 16
_SCOPE_REFUSAL_TARGET_LIMIT = 5
_clients: dict[str, ForgeClient] = {}
_default_client: ForgeClient | None = None
_escalation_lock = threading.Lock()
_github_identity_degraded = False
_github_identity_degraded_error: ForgeError | None = None
_github_identity_degraded_lock = threading.Lock()
_github_identity_degraded_callback: Any | None = None


def set_github_identity_degraded_callback(
    callback: Any | None, *, notify_current: bool = False,
) -> None:
    """Install the process callback that emits the degraded event and alert."""
    global _github_identity_degraded_callback
    _github_identity_degraded_callback = callback
    if notify_current and callback is not None:
        with _github_identity_degraded_lock:
            current = _github_identity_degraded_error
        if current is not None:
            callback(current)


def github_identity_is_degraded() -> bool:
    """Return whether GitHub identity verification latched coding off."""
    with _github_identity_degraded_lock:
        return _github_identity_degraded


def github_identity_recovery_pending() -> bool:
    """Return whether coding is disabled by an unverified transient failure."""
    with _github_identity_degraded_lock:
        current = _github_identity_degraded_error
    return (
        current is not None
        and getattr(current, "failure_kind", None) == GitHubIdentityFailureKind.TRANSIENT
    )


def _latch_github_identity_degraded(exc: ForgeError) -> None:
    global _github_identity_degraded, _github_identity_degraded_error
    with _github_identity_degraded_lock:
        if (
            _github_identity_degraded
            and getattr(_github_identity_degraded_error, "failure_kind", None)
            != GitHubIdentityFailureKind.TRANSIENT
        ):
            return
        _github_identity_degraded = True
        _github_identity_degraded_error = exc
    callback = _github_identity_degraded_callback
    if callback is not None:
        callback(exc)


def register_forge_client(client: ForgeClient, *, repositories: tuple[str, ...]) -> None:
    """Register an adapter for exact repositories without changing the tools."""
    for repository in repositories:
        normalized = repository.strip().lower()
        if not normalized or "/" not in normalized:
            raise ValueError("invalid repository registration")
        _clients[normalized] = client


def set_forge_client(client: ForgeClient | None) -> None:
    """Set the fallback adapter used when no repository registration exists."""
    global _default_client
    _default_client = client


def initialize_github_forge_identity() -> bool:
    """Bind the declared GitHub identity, degrading coding on any mismatch."""
    global _github_identity_degraded, _github_identity_degraded_error
    if github_identity_is_degraded() and not github_identity_recovery_pending():
        return False
    declared_login = os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()
    if not declared_login:
        _latch_github_identity_degraded(
            GitHubIdentityVerificationError("github declared identity is empty")
        )
        return False
    client = GitHubForgeClient()
    try:
        client.verify_identity(declared_login)
    except ForgeError as exc:
        _latch_github_identity_degraded(exc)
        return False
    set_forge_client(client)
    with _github_identity_degraded_lock:
        _github_identity_degraded = False
        _github_identity_degraded_error = None
    return True


def confirm_github_tool_identity(principal: str, token: str | None = None) -> str:
    """Refuse safely and latch coding off when the process binding no longer holds."""
    if github_identity_is_degraded():
        raise ToolPolicyRefusal(
            "coding capability is disabled until restart after GitHub identity verification failed"
        )
    try:
        return confirm_github_identity(principal, token)
    except ForgeError as exc:
        _latch_github_identity_degraded(exc)
        raise ToolPolicyRefusal(
            f"coding capability disabled: GitHub identity verification failed: {exc}"
        ) from exc


def _scope(
    runtime: ToolRuntime[AuthContext] | None,
    repository: str,
    pull_request: int,
) -> RepoPRActionScope:
    # PR action policy is enforced by access_control.authorize_repo_pr_tool.
    # This layer only resolves the server-issued scope used for safe execution.
    return resolve_review_state(runtime, repository, pull_request).action_scope


def resolve_review_state(
    runtime: ToolRuntime[AuthContext] | None,
    repository: str,
    pull_request: int,
) -> Any:
    """Resolve existing narrow authority or derive standing live review authority."""
    context = getattr(runtime, "context", None)
    return resolve_review_state_for_context(context, repository, pull_request)


def _scope_miss_refusal(
    cache: Any,
    registry: Any,
    repository: str,
    pull_request: int,
) -> str | None:
    states: tuple[RepoReviewState, ...] = ()
    if isinstance(cache, ServerDiscoveredPRStates):
        states = cache.review_states
    if isinstance(registry, RepoPRScopeRegistry):
        states += registry.review_states

    targets = tuple(dict.fromkeys(
        (state.repo.lower(), state.pr_number) for state in states
    ))
    if not targets:
        return None

    shown = targets[:_SCOPE_REFUSAL_TARGET_LIMIT]
    rendered = "; ".join(
        f"repository={json.dumps(repo)}, pull_request={number}"
        for repo, number in shown
    )
    if len(targets) > len(shown):
        rendered += (
            f"; [{len(shown)} of {len(targets)} shown; "
            f"{len(targets) - len(shown)} more]"
        )
    return (
        "pull-request operation rejected: requested "
        f"repository={json.dumps(repository)}, pull_request={pull_request} is outside "
        f"this turn's scope; in-scope targets: {rendered}"
    )


def resolve_review_state_for_context(
    context: AuthContext | None,
    repository: str,
    pull_request: int,
) -> RepoReviewState:
    """Context-level variant used by authorization before tool invocation."""
    from mimir.access_control import (
        get_trusted_service_from_auth_context, heartbeat_git_authority_enabled,
    )
    from mimir.pollers import github_pr_review_issuer

    service = get_trusted_service_from_auth_context(context)
    pinned_review = github_pr_review_issuer(service)
    if heartbeat_git_authority_enabled(service) or heartbeat_git_authority_enabled(
        getattr(context, "service_authority", None),
    ):
        return _resolve_heartbeat_git_state(context, repository, pull_request)
    cache = getattr(context, "server_discovered_pr_states", None)
    state = cache.resolve(repository, pull_request) if (
        isinstance(cache, ServerDiscoveredPRStates)
        and isinstance(repository, str)
        and isinstance(pull_request, int)
    ) else None
    registry = getattr(context, "repo_pr_scope_registry", None)
    if state is None:
        state = registry.resolve(repository, pull_request) if isinstance(
            registry, RepoPRScopeRegistry,
        ) else None
    if state is not None:
        return state
    if (
        not isinstance(repository, str)
        or not isinstance(pull_request, int)
        or isinstance(pull_request, bool)
        or pull_request < 1
    ):
        raise _publish_content_free_error(
            "pull-request operation rejected: repository must be text and pull_request "
            "must be a positive integer; for example, repository='owner/repo', pull_request=17",
            ToolPolicyRefusal,
        )
    from mimir.access_control import (
        can_resolve_forge_review_scope,
        create_server_discovered_review_scope,
        is_configured_github_repo,
        resolve_server_discovered_review_scope,
    )

    if not is_configured_github_repo(repository):
        raise _publish_content_free_error(
            "pull-request operation rejected: repository is not configured in GITHUB_REPOS",
            ToolPolicyRefusal,
        )
    refusal = cache.refusal(repository, pull_request) if isinstance(
        cache, ServerDiscoveredPRStates,
    ) else None
    if refusal is not None:
        raise ToolPolicyRefusal(refusal)
    store = getattr(context, "server_discovered_pr_scope_store", None)
    stored_scope = store.resolve(repository, pull_request) if (
        isinstance(store, ServerDiscoveredPRScopeStore)
        and not pinned_review
        and context is not None
        and can_resolve_forge_review_scope(context, stage="stored")
    ) else None
    snapshot = None
    if stored_scope is not None:
        client = _client_for_repository(repository)
        snapshot = _call(
            lambda: client.get_pull_request_snapshot(stored_scope.canonical_repo, stored_scope.pr_number),
            error_prefix="pull-request operation rejected: ",
        )
        if (
            snapshot.state == "open"
            and isinstance(snapshot.repo, str)
            and snapshot.repo.lower() == stored_scope.canonical_repo
            and snapshot.number == stored_scope.pr_number
            and snapshot.head_sha.lower() == stored_scope.observed_head_sha
        ):
            reused = RepoReviewState(stored_scope)
            reused = cache.remember(reused) if isinstance(
                cache, ServerDiscoveredPRStates,
            ) else reused
            from mimir.access_control import register_server_discovered_review_grant

            register_server_discovered_review_grant(context, reused)
            return reused
        store.discard(
            repository, pull_request, expected_scope=stored_scope,
        )
        if isinstance(cache, ServerDiscoveredPRStates):
            cache.remember_escalation_scope(stored_scope)
        cause = None
        if snapshot.state != "open":
            cause = "the pull request is closed"
        elif (
            not isinstance(snapshot.repo, str)
            or snapshot.repo.lower() != stored_scope.canonical_repo
            or snapshot.number != stored_scope.pr_number
        ):
            cause = "the provider repository or pull request number does not match"
        if cause is not None:
            stale_refusal = (
                "pull-request operation rejected: stored server-discovered scope for "
                f"repository={json.dumps(repository)}, pull_request={pull_request} is stale; "
                f"{cause}"
            )
            if isinstance(cache, ServerDiscoveredPRStates):
                cache.remember_refusal(repository, pull_request, stale_refusal)
            raise ToolException(stale_refusal)
    if (
        not can_resolve_forge_review_scope(context, stage="fetch")
    ):
        scope_refusal = _scope_miss_refusal(
            cache, registry, repository, pull_request,
        )
        if scope_refusal is not None:
            if stored_scope is not None:
                scope_refusal += "; head advanced; discovery not permitted for this turn"
            if isinstance(cache, ServerDiscoveredPRStates):
                cache.remember_refusal(
                    repository, pull_request, scope_refusal,
                )
            raise ToolPolicyRefusal(scope_refusal)
        scope_refusal = (
            "pull-request operation rejected: requested "
            f"repository={json.dumps(repository)}, pull_request={pull_request}; "
            "live scope discovery requires an authenticated operator user turn"
        )
        if stored_scope is not None:
            scope_refusal += "; head advanced; discovery not permitted for this turn"
        if isinstance(cache, ServerDiscoveredPRStates):
            cache.remember_refusal(repository, pull_request, scope_refusal)
        raise ToolPolicyRefusal(scope_refusal)
    cached = cache.resolve(repository, pull_request) if cache is not None else None
    if cached is not None:
        return cached
    if snapshot is None:
        client = _client_for_repository(repository)
        snapshot = _call(
            lambda: client.get_pull_request_snapshot(repository.lower(), pull_request),
            error_prefix="pull-request operation rejected: ",
        )
    self_login = os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()
    if (
        not can_resolve_forge_review_scope(
            context,
            stage="accept",
            pr_author=snapshot.author,
            self_login=self_login,
        )
    ):
        scope_refusal = (
            "pull-request operation rejected: requested "
            f"repository={json.dumps(repository)}, pull_request={pull_request}; "
            "live scope discovery requires an authenticated operator user turn or a "
            "trusted poller with pr_metadata and a configured MIMIR_GITHUB_SELF_LOGIN; "
            "reviewing another author's pull request also requires an explicit "
            "pr_review_others capability grant"
        )
        if stored_scope is not None:
            scope_refusal += "; head advanced; discovery not permitted for this turn"
        if isinstance(cache, ServerDiscoveredPRStates):
            cache.remember_refusal(repository, pull_request, scope_refusal)
        raise ToolPolicyRefusal(scope_refusal)
    review_state = None
    if not pinned_review and snapshot.state == "open" and snapshot.author == self_login:
        discovery_scope = create_server_discovered_review_scope(repository, snapshot)
        if discovery_scope is not None:
            reviews = _call(
                lambda: client.list_reviews(discovery_scope),
                error_prefix="pull-request operation rejected: ",
            )
            latest: dict[str, str] = {}
            for review in reviews:
                state = review.state.upper()
                if state in {"APPROVED", "CHANGES_REQUESTED"}:
                    latest[review.author] = state
            if "CHANGES_REQUESTED" in latest.values():
                review_state = "CHANGES_REQUESTED"
    verdict = (
        True if snapshot.author == self_login else
        _author_verdict(context, snapshot.repo, snapshot.author, client)
        if isinstance(snapshot.author, str) and snapshot.author else None
    )
    resolution = resolve_server_discovered_review_scope(
        snapshot.repo, snapshot, review_state=review_state,
        pr_author_is_trusted=verdict,
        pinned_review=pinned_review,
    )
    scope = resolution.scope
    if (
        scope is None
        or scope.canonical_repo != repository.lower()
        or scope.pr_number != pull_request
    ):
        if resolution.refusal_reason:
            raise ToolException(resolution.refusal_reason)
        raise _publish_content_free_error(
            "pull-request operation rejected: live pull request is closed or invalid"
        )
    state = RepoReviewState(scope)
    if snapshot.author != self_login:
        from mimir.access_control import get_trusted_service_from_auth_context
        from mimir.event_logger import log_event_sync

        service = get_trusted_service_from_auth_context(context)
        if service is not None and service.has_capability("pr_review_others"):
            log_event_sync(
                "forge_review_others_scope_resolved",
                repository=scope.canonical_repo,
                pull_request=scope.pr_number,
                capability="pr_review_others",
                author=snapshot.author,
            )
    store = getattr(context, "server_discovered_pr_scope_store", None)
    if isinstance(store, ServerDiscoveredPRScopeStore) and not scope.pinned_review:
        store.remember_server_discovery(scope)
    state = cache.remember(state) if cache is not None else state
    from mimir.access_control import register_server_discovered_review_grant

    register_server_discovered_review_grant(context, state)
    return state


def _resolve_heartbeat_git_state(
    context: AuthContext,
    repository: str,
    pull_request: int,
) -> RepoReviewState:
    """Live own-PR authority; the operator's cross-turn store is not a grant."""
    from mimir.access_control import (
        can_resolve_forge_review_scope,
        create_server_discovered_heartbeat_scope,
        heartbeat_cached_scope_refusal,
        is_configured_github_repo,
    )

    if not is_configured_github_repo(repository):
        raise _publish_content_free_error(
            "heartbeat_repository_denied: repository is not configured; "
            "operator action required: configure the repository", ToolPolicyRefusal,
        )
    if type(pull_request) is not int or pull_request < 1:
        raise _publish_content_free_error(
            "heartbeat_pr_invalid: pull_request must be a positive integer; "
            "operator action required: select a valid pull request", ToolPolicyRefusal,
        )
    login = os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()
    if not login:
        raise _publish_content_free_error(
            "heartbeat_identity_missing: MIMIR_GITHUB_SELF_LOGIN is empty; "
            "operator action required: configure the verified GitHub identity", ToolPolicyRefusal,
        )
    if not can_resolve_forge_review_scope(context, stage="fetch"):
        raise _publish_content_free_error(
            "heartbeat_authority_denied: trusted pr_metadata capability required; "
            "operator action required: configure trusted heartbeat authority", ToolPolicyRefusal,
        )
    cache = context.server_discovered_pr_states
    registry = context.repo_pr_scope_registry
    existing = cache.resolve(repository, pull_request) if cache is not None else None
    if existing is None and registry is not None:
        existing = registry.resolve(repository, pull_request)
    if existing is not None and (
        existing.action_scope.pull_request_author != login
        or existing.action_scope.principal != login
    ):
        raise _publish_content_free_error(
            "heartbeat_other_author: cached scope is not authored by the configured identity; "
            "operator action required: select the configured identity's own PR", ToolPolicyRefusal,
        )
    snapshot = _call(
        lambda: _client_for_repository(repository).get_pull_request_snapshot(
            repository.lower(), pull_request,
        ),
        error_prefix="heartbeat_pr_unverified: ",
        error_suffix="; retry on the next heartbeat with a live provider snapshot",
    )
    from mimir.models import NormalizedPullRequestSnapshot

    if (
        not isinstance(snapshot, NormalizedPullRequestSnapshot)
        or not isinstance(snapshot.repo, str)
        or snapshot.repo.lower() != repository.lower()
        or type(snapshot.number) is not int
        or snapshot.number != pull_request
        or snapshot.state != "open"
    ):
        raise _publish_content_free_error(
            "heartbeat_pr_invalid: provider must report the requested open PR; "
            "operator action required: select a valid open pull request", ToolPolicyRefusal,
        )
    if snapshot.author != login:
        raise _publish_content_free_error(
            "heartbeat_other_author: PR is not authored by the configured identity; "
            "operator action required: select the configured identity's own PR", ToolPolicyRefusal,
        )
    scope = create_server_discovered_heartbeat_scope(
        repository, snapshot, event_type="heartbeat_pr_maintenance",
    )
    if scope is None:
        raise _publish_content_free_error(
            "heartbeat_pr_invalid: provider refs or configured repository binding are invalid; "
            "operator action required: repair the repository binding or select valid PR refs",
            ToolPolicyRefusal,
        )
    if existing is not None:
        # Never re-pin a live checkout after the provider advances. Git publication
        # also checks the remote ref, closing the race after this API observation.
        refusal = heartbeat_cached_scope_refusal(existing.action_scope, scope)
        if refusal is not None:
            raise ToolPolicyRefusal(refusal)
        # A live checkout keeps its turn-start base and all lease/evidence pins.
        # Effect-time base verification will refuse a race; a later heartbeat
        # gets a new state, never a re-pinned lease. Before checkout it is safe
        # to consume the freshly issued base without carrying old state forward.
        if existing.checked_out or existing.action_scope.observed_base_sha == scope.observed_base_sha:
            return existing
        if isinstance(cache, ServerDiscoveredPRStates):
            return cache.refresh_heartbeat_base(existing, scope)
    state = RepoReviewState(scope)
    return cache.remember(state) if cache is not None else state


def revalidate_review_head_for_context(
    context: AuthContext | None,
    repository: str,
    pull_request: int,
) -> None:
    """Refuse a typed review effect if the forge no longer reports its scoped head."""
    state = resolve_review_state_for_context(context, repository, pull_request)
    scope = state.action_scope
    client = _client_for_repository(scope.canonical_repo)
    if scope.pinned_review:
        if pr_trust_verdict(context, scope, client, wait=True) is not True:
            raise ToolPolicyRefusal(_FRESH_HANDOFF)
        return
    snapshot = _call(
        github_check(context, scope.canonical_repo, scope.pr_number, wait=True)(
            lambda: client.get_pull_request_snapshot(scope.canonical_repo, scope.pr_number)),
        error_prefix="pull-request operation rejected: ",
    )
    if (
        not isinstance(snapshot.repo, str)
        or snapshot.repo.lower() != scope.canonical_repo
        or snapshot.number != scope.pr_number
        or snapshot.state != "open"
        or snapshot.head_sha.lower() != scope.observed_head_sha
    ):
        raise _publish_content_free_error(
            "pull-request operation rejected: pull request head advanced after scope issuance"
        )


_HEAD_SAMPLES = "head-samples-v1.json"
_VERIFIED_HANDOFFS = "verified-handoffs-v1.json"
_REMEDIATION_DELIVERIES = "triage-deliveries-v1.json"
_REMEDIATION_SOURCES = "triage-sources-v1.json"
_HANDOFF_LIFETIME = 24 * 60 * 60
_TRIAGE_RETRY_INTERVAL = 5 * 60
_TRIAGE_ATTEMPTS = 3
_TRIAGE_LOST_OFFERS = 3
_TRIAGE_BASE_REFUSALS = 3
_TRIAGE_RECORD_LIMIT = 1024
_HANDOFF_KINDS = frozenset({"assigned", "issue_comment", "pr_review_comment"})
_MERGEABILITY_KINDS = frozenset({"pr_mergeability_rebase", "pr_mergeability_conflicting"})
_FRESH_HANDOFF = "exact PR review refused; fresh feedback or collaborator handoff required"
_FAILED_JOB_CONCLUSIONS = frozenset({"failure", "timed_out", "startup_failure", "action_required", "cancelled"})
_REMEDIATION_FAILURES = _FAILED_JOB_CONCLUSIONS - {"cancelled"}


def _bounded_remediation_excerpt(text: str) -> tuple[str, bool]:
    data = redact_text(text).replace("\x00", "").encode("utf-8", errors="replace")
    return data[:4096].decode("utf-8", errors="ignore"), len(data) > 4096


def remediation_feedback_version(raw: dict) -> str:
    """Fingerprint a discovery hint; the server separately proves optional fields."""
    fields = [_handoff_login(_pr_object(raw.get("user")).get("login")), *(
        raw.get(key) for key in (
            "id", "body", "created_at", "updated_at", "submitted_at", "state", "commit_id", "path", "line", "side",
            "pull_request_review_id", "in_reply_to_id",
        )
    )]
    return hashlib.sha256(json.dumps(fields, ensure_ascii=False).encode()).hexdigest()


def _remediation_settlement_version(kind: str, raw: dict) -> str:
    if kind == "pr_review_comment":
        # GitHub can relocate an inline comment without editing its text.
        raw = {**raw, "commit_id": None, "line": None}
    return remediation_feedback_version(raw)


def remediation_check_version(rows: list[dict]) -> str:
    failures = sorted({
        (row["id"], row["conclusion"], row.get("completed_at") or "", row.get("details_url") or "")
        for row in rows
        if isinstance(row, dict) and type(row.get("id")) is int and row["id"] > 0
        and row.get("status") == "completed" and row.get("conclusion") in _REMEDIATION_FAILURES
    })
    return hashlib.sha256(json.dumps(failures).encode()).hexdigest()


def remediation_ci_delivery_key(repo: str, number: int, head_sha: str, failures: list[dict]) -> str:
    failure_set = sorted(f"{check.get('name', '')}\0{check.get('conclusion', '')}" for check in failures)
    digest = hashlib.sha256(json.dumps(failure_set).encode()).hexdigest()
    return f"github-pr-ci:{repo.lower()}:{number}:{head_sha.lower()}:{digest}"


def remediation_cancelled_runs(runs: list[dict], head: str) -> list[dict]:
    return [run for run in runs if run.get("head_sha") == head and run.get("status") == "completed"
            and run.get("conclusion") == "cancelled"]


def remediation_check_in_runs(repository: str, check: dict, runs: list[dict]) -> bool:
    # Select potential log evidence only; the log reader verifies the binding.
    locator = _remediation_job_locator(repository, check)
    return locator is not None and any(run.get("id") == locator[0] for run in runs)


def remediation_blocking_reviews(reviews: list[dict], recipient: str) -> list[dict]:
    latest = {}
    for row in reviews:
        login = _handoff_login(_pr_object(row.get("user")).get("login"))
        at = _pr_timestamp(row.get("submitted_at"))
        if not login or login == recipient.casefold() or at is None:
            continue
        if row.get("state") not in {"APPROVED", "CHANGES_REQUESTED", "DISMISSED"}:
            continue
        identifier = row.get("id")
        order = (at, identifier if type(identifier) is int else 0)
        if login not in latest or latest[login][0] < order:
            latest[login] = order, row
    return [row for _, row in sorted(latest.values(), key=lambda value: value[0], reverse=True)
            if row["state"] == "CHANGES_REQUESTED"]


def remediation_review_version(blocking: list[dict]) -> str:
    return hashlib.sha256(json.dumps(sorted(map(remediation_feedback_version, blocking))).encode()).hexdigest()


def _remediation_pr_diff(
    base: str, head: str, compare: Callable[[str, str], dict | None],
    tree_at: Callable[[str], dict[str, tuple[str, str]] | None],
) -> dict[str, tuple] | None:
    comparison = compare(base, head)
    if comparison is None or _pr_object(comparison.get("base_commit")).get("sha") != base:
        return None
    merge_base = _pr_object(comparison.get("merge_base_commit")).get("sha")
    if not isinstance(merge_base, str) or not _SHA.fullmatch(merge_base):
        return None
    before, after = tree_at(merge_base), tree_at(head)
    if before is None or after is None:
        return None
    # Full Git identities cover removals, renames, binary files, mode changes,
    # and patches omitted by Compare. Ignore changes already in the PR base.
    return {path: (before.get(path), after.get(path)) for path in before.keys() | after.keys()
            if before.get(path) != after.get(path)}


def _remediation_commit_tree(repo: str, commit: str, token: str) -> dict[str, tuple[str, str]] | None:
    result = _api_pr_read(f"repos/{repo}/git/commits/{commit}", token)
    row = _pr_object(result[1]) if result and result[0] == 200 else {}
    tree = _pr_object(row.get("tree")).get("sha")
    if row.get("sha") != commit or not isinstance(tree, str) or not _SHA.fullmatch(tree):
        return None
    result = _api_pr_read(f"repos/{repo}/git/trees/{tree}?recursive=1", token)
    row = _pr_object(result[1]) if result and result[0] == 200 else {}
    entries = row.get("tree")
    if row.get("sha") != tree or row.get("truncated") is not False or not isinstance(entries, list):
        return None
    modes = {"040000": "tree", "100644": "blob", "100755": "blob", "120000": "blob", "160000": "commit"}
    paths = {}
    for entry in entries:
        entry = _pr_object(entry)
        path, mode, oid = entry.get("path"), entry.get("mode"), entry.get("sha")
        if (not isinstance(path, str) or any(part in {"", ".", ".."} for part in path.split("/"))
                or path in paths or not isinstance(mode, str) or mode not in modes or modes[mode] != entry.get("type")
                or not isinstance(oid, str) or not _SHA.fullmatch(oid)):
            return None
        paths[path] = mode, oid
    return {path: item for path, item in paths.items() if item[0] != "040000"}


def remediation_mergeability_version(mergeable: bool, behind: int, update: str) -> str:
    return hashlib.sha256(json.dumps((mergeable, behind, update)).encode()).hexdigest()


def _triage_source(binding: GithubPRReviewBinding) -> str:
    # Actor comments without a commit ID may not move with a writable cursor.
    # A new version or provider ID is a new source; retries never replace one.
    head = binding.head
    return _source_key(
        head, binding.event_type, binding.feedback_id,
        binding.feedback_version or (head.head_sha, binding.base_sha, binding.derived_version, binding.source_proof),
    )


def _source_key(head: GithubPRHead, kind: str, provider_id: int | None, version: str | tuple) -> str:
    return hashlib.sha256(json.dumps((head.repo, head.number, kind, provider_id, version)).encode()).hexdigest()


def _offer_hints(binding: GithubPRReviewBinding) -> dict:
    """Locators of an offer; whoever uses them attests the PR and its feedback again."""
    head = binding.head
    return dict(
        repo=head.repo, number=head.number, event_type=binding.event_type,
        url=binding.feedback_url or f"https://github.com/{head.repo}/pull/{head.number}",
        head_sha=head.head_sha, head_ref=head.head_ref, head_repo=head.head_repo,
        head_remote="origin" if head.head_repo == head.repo else "source",
        author=head.pr_author, base_ref=binding.base_ref, base_sha=binding.base_sha,
        source_version=binding.feedback_version or binding.derived_version,
    )


def claim_remediation_delivery(
    binding: GithubPRReviewBinding, retry_source: str | None, transport: str, process: str,
) -> tuple[int, tuple[str, str] | None] | None:
    """Persist exact re-attestation hints before emitting a dispatch candidate."""
    from .policy import pr_remediation_repo_target
    from .worklink.pr_ownership import PRControlError, locked_pr_ledger, protected_pr_lock

    if pr_remediation_repo_target(binding.head.repo) is not True:
        return None
    now = int(_clock.time())
    expiry = binding.expires_at
    if expiry is None or expiry <= now or binding.delivery_id is None:
        return None
    source = _triage_source(binding)
    head, item = binding.head, _offer_hints(binding)
    proof = binding.handoff.version_digest if binding.handoff else None
    ci_jobs = [asdict(job) for job in binding.ci_jobs]
    with protected_pr_lock(Path(binding.home)) as files:
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        with locked_pr_ledger(files) as ledger:
            if binding.delivery_id in ledger["deliveries"]:
                return (expiry, None) if retry_source is None else None
            records = {key: record for key, record in records.items() if record["delivery"] not in ledger["deliveries"]}
        previous = records.get(retry_source if retry_source is not None else source)
        if retry_source is None and previous is None and binding.feedback_version is None:
            # A producer can discover the new base while the older offer is
            # still live. That offer can repair the new base itself.
            previous = next((record for record in records.values()
                             if _same_remediation_at_new_base(record, item, binding.source_proof, ci_jobs)), None)
        if previous is not None:
            if retry_source is None:
                return previous["expires"], None
            same_offer = previous["item"] == item and previous["delivery"] == binding.delivery_id
            refreshed = _same_remediation_at_new_base(previous, item, binding.source_proof, ci_jobs)
            if ((not same_offer and not refreshed)
                    or (source != retry_source and source in records)
                    or previous["proof"] != proof or previous.get("source_proof") != binding.source_proof
                    or previous.get("ci_jobs", []) != ci_jobs
                    or previous.get("actor") != binding.actor or previous.get("recipient") != binding.recipient
                    or previous["expires"] <= now or previous["attempts"] >= _TRIAGE_ATTEMPTS
                    or previous.get("lost", 0) >= _TRIAGE_LOST_OFFERS
                    or previous.get("base_refusals", 0) >= _TRIAGE_BASE_REFUSALS
                    or previous["transport"] is not None
                    or previous["last_offer"] + _TRIAGE_RETRY_INTERVAL > now):
                return None
        elif retry_source is not None:
            return None
        elif len(records) >= _TRIAGE_RECORD_LIMIT:
            raise PRControlError("protected PR triage queue is full")
        fixed_expiry = min(expiry, previous["expires"] if previous else now + _HANDOFF_LIFETIME)
        if binding.feedback_version is not None:
            sources = _control_records(files, _REMEDIATION_SOURCES)
            retained = sources.get(source)
            if retained is not None and retained["expires"] > now:
                if retained["head"] != asdict(head):
                    return None
            else:
                sources = {key: value for key, value in sources.items() if value["expires"] > now}
                source_expiry = (binding.feedback_at or now) + _HANDOFF_LIFETIME
                sources[source] = {"head": asdict(head), "expires": source_expiry}
                files.replace_json(_REMEDIATION_SOURCES, {"version": 1, "records": sources})
        if retry_source is not None:
            del records[retry_source]
        records[source] = {
            "item": item, "delivery": binding.delivery_id, "last_offer": now,
            "last_read": now,
            "expires": fixed_expiry, "proof": proof,
            "source_proof": binding.source_proof,
            "reviewed_base": binding.reviewed_base,
            "ci_jobs": ci_jobs,
            "actor": binding.actor, "recipient": binding.recipient,
            "attempts": previous["attempts"] if previous else 0, "transport": transport,
            "offer_process": process, "started": False,
            "lost": previous.get("lost", 0) if previous else 0,
            "base_refusals": previous.get("base_refusals", 0) if previous else 0,
            "indeterminate": previous.get("indeterminate", 0) if previous else 0,
            "noticed": False,
        }
        if previous and previous.get("checkout_deferral"):
            records[source]["checkout_deferral"] = previous["checkout_deferral"]
        if previous and previous.get("pressure_feedback_at"):
            records[source]["pressure_feedback_at"] = previous["pressure_feedback_at"]
        files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})
    return fixed_expiry, (source, transport)


def _same_remediation_at_new_base(record: dict, item: dict, source_proof: str | None, ci_jobs: list) -> bool:
    old = record["item"]
    if (old["base_sha"] == item["base_sha"] or record.get("source_proof") != source_proof
            or record.get("ci_jobs", []) != ci_jobs):
        return False
    if item["event_type"] in GITHUB_PR_FEEDBACK_TYPES:
        return False  # A retry keeps the original ancestry anchor.
    old = {**old, "base_sha": item["base_sha"]}
    if item["event_type"] in _MERGEABILITY_KINDS:
        # The live comparison is part of the source version for these two kinds.
        old["source_version"] = item["source_version"]
    return old == item


def reject_remediation_delivery(home: Path, receipt: tuple[str, str]) -> None:
    """Return an offer that no turn started. It is neither an attempt nor a lost offer."""
    from .worklink.pr_ownership import protected_pr_lock

    source, transport = receipt
    with protected_pr_lock(home, create=False) as files:
        if files is None:
            return
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = records.get(source)
        if record is not None and record["transport"] == transport and not record["started"]:
            record.update(transport=None, last_offer=int(_clock.time()))
            files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})


def return_remediation_offer(binding: GithubPRReviewBinding) -> None:
    """Return a queued offer whose event was dropped, or follows its PR to another head."""
    reject_remediation_delivery(Path(binding.home), (_triage_source(binding), binding.delivery_transport))


def _current_remediation_offer(records: dict, binding: GithubPRReviewBinding) -> dict | None:
    record = records.get(_triage_source(binding))
    if (record is not None and record["delivery"] == binding.delivery_id
            and binding.delivery_transport is not None and record["transport"] == binding.delivery_transport
            and record["expires"] > _clock.time()):
        return record
    return None


def _remediation_was_parked(binding: GithubPRReviewBinding) -> bool:
    """Whether pressure ever parked this delivery, also earlier in this turn."""
    from .worklink.pr_ownership import protected_pr_lock

    with protected_pr_lock(Path(binding.home), create=False) as files:
        records = _control_records(files, _REMEDIATION_DELIVERIES) if files else {}
    return bool(records.get(_triage_source(binding), {}).get("pressure_feedback_at"))


def start_remediation_delivery(binding: GithubPRReviewBinding, process: str) -> bool:
    """Commit one charge at dequeue, before granting the turn dispatch authority.

    The base can have moved while the offer was queued. That never stops the
    turn: dispatch verifies the live base and repairs against it.
    """
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    with protected_pr_lock(Path(binding.home), create=False) as files:
        if files is None:
            return False
        with locked_pr_ledger(files) as ledger:
            if binding.delivery_id in ledger["deliveries"]:
                return False
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = _current_remediation_offer(records, binding)
        if record is None or record.get("started") or record.get("offer_process") != process:
            return False
        record.update(started=True, attempts=record["attempts"] + 1, last_offer=int(_clock.time()))
        files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})
    return True


def _refund_remediation_offer(records: dict, binding: GithubPRReviewBinding) -> dict | None:
    record = _current_remediation_offer(records, binding)
    if record is None or not record.get("started") or record.get("refunded"):
        return None
    # Retain the transport until the turn leaves the dispatcher: no other
    # turn gets this delivery while this one can still settle it.
    record.update(attempts=record["attempts"] - 1, refunded=True)
    return record


def refund_remediation_base_attempt(binding: GithubPRReviewBinding) -> None:
    """Refund the exact offer whose live base could not be verified, and count the refusal."""
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    if binding.delivery_transport is None:
        return
    with protected_pr_lock(Path(binding.home), create=False) as files:
        if files is None:
            return
        with locked_pr_ledger(files) as ledger:
            if binding.delivery_id in ledger["deliveries"]:
                return
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = _refund_remediation_offer(records, binding)
        if record is not None:
            record["base_refusals"] = record.get("base_refusals", 0) + 1
            files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})


def defer_remediation_pressure(binding: GithubPRReviewBinding, priority: str) -> bool:
    """Park the unsettled delivery of this turn until pressure allows it, uncharged.

    Like a turn that could not verify the base, this one keeps the delivery
    until it ends, and gets its attempt back only once.
    """
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    with protected_pr_lock(Path(binding.home), create=False) as files:
        if files is None:
            return False
        with locked_pr_ledger(files) as ledger:
            if binding.delivery_id in ledger["deliveries"]:
                return False
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = _current_remediation_offer(records, binding)
        if record is None or not record.get("started"):
            return False
        _refund_remediation_offer(records, binding)  # Nothing is left to return after an unverified base.
        if (record.get("pressure_deferral") or {}).get("since") is None:
            # The next poll can offer it immediately once pressure allows.
            now = int(_clock.time())
            due = now - _TRIAGE_RETRY_INTERVAL
            record.update(
                last_offer=due, last_read=due, pressure_feedback_at=binding.feedback_at,
                pressure_deferral={"priority": priority, "since": now},
            )
        files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})
    return True


def defer_remediation_review(binding: GithubPRReviewBinding, *, job_id: str | None) -> bool:
    """Return this checkout-busy offer to the protected delivery queue, uncharged."""
    from mimir.repo_test_jobs import get_registry
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    if (binding.event_type != "pr_review" or binding.feedback_state != "CHANGES_REQUESTED"
            or binding.feedback_id is None or binding.delivery_transport is None):
        return False
    with protected_pr_lock(Path(binding.home), create=False) as files:
        if files is None:
            return False
        with locked_pr_ledger(files) as ledger:
            if binding.delivery_id in ledger["deliveries"]:
                return False
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = _refund_remediation_offer(records, binding)
        if record is None:
            return False
        # The next poll can offer it immediately once there is no lease holder.
        due = int(_clock.time()) - _TRIAGE_RETRY_INTERVAL
        record.update(
            last_offer=due, last_read=due, deferred=True,
            checkout_deferral={"job_id": job_id, "review_id": binding.feedback_id},
        )
        files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})
    test_jobs = get_registry()
    job = test_jobs.jobs.get(job_id) if job_id and test_jobs is not None else None
    if job is not None:
        job.deferred_reviews = True
    return True


def pending_remediation_deliveries(
    home: Path, process: str, offer_is_live: Callable[[str], bool],
    priority: str, event_loop: AbstractEventLoop | None = None,
) -> tuple[list[tuple[str, dict]], list[tuple[str, dict]]]:
    """Return only due hints; the caller must attest each as a new ingress."""
    from mimir.repo_test_jobs import get_registry
    from mimir.tools import registry as core_tools
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    @cache
    def pressure_refuses() -> bool:
        """Whether a turn that this poller starts now would be shed again."""
        arbiter = core_tools._STATE.get("arbiter")
        if arbiter is None:
            return False
        try:
            return not arbiter.should_fire(priority=priority, event_loop=event_loop).fire
        except Exception as exc:  # As in that turn, a failed check refuses nothing.
            log.warning("pending PR remediation arbiter check failed: %s", exc)
            return False

    due, notices = [], []
    now = int(_clock.time())
    test_jobs = get_registry()
    with protected_pr_lock(home, create=False) as files:
        if files is None:
            return due, notices
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        changed = False
        with locked_pr_ledger(files) as ledger:
            for source, record in tuple(records.items()):
                item = record["item"]
                if record["delivery"] in ledger["deliveries"]:
                    del records[source]
                    changed = True
                    continue
                if (pressure := record.get("pressure_deferral")) is not None:
                    # The delivery clock stands still while pressure refuses, until
                    # a claim replaces the record. A delegated handoff has its own
                    # authority deadline, which we cannot renew.
                    since = pressure["since"]
                    if pressure_refuses():
                        if since is None:
                            pressure["since"] = now
                            changed = True
                        continue
                    if since is not None:
                        if record["proof"] is None:
                            record["expires"] += max(0, now - since)
                        pressure["since"] = None
                        changed = True
                expired = record["expires"] <= now
                due_at = max(record["last_offer"], record["last_read"]) + _TRIAGE_RETRY_INTERVAL
                if (transport := record["transport"]) is not None:
                    owner = record.get("offer_process")
                    if not expired and (due_at > now or (owner == process and offer_is_live(transport))):
                        continue
                    if owner is None:
                        # Pre-upgrade offers had no durable start marker: keep
                        # the old conservative charge, exactly once.
                        record["attempts"] += 1
                        record["indeterminate"] = record.get("indeterminate", 0) + 1
                    elif record.get("started"):
                        if owner != process and not record.get("refunded"):
                            record["indeterminate"] = record.get("indeterminate", 0) + 1
                        # The durable start already charged this transport.
                    elif not expired:
                        record["lost"] += 1
                    record["transport"] = None
                    changed = True
                limit = next((reason for reason, count, most in (
                    ("attempt_limit", record["attempts"], _TRIAGE_ATTEMPTS),
                    ("lost_offer_limit", record.get("lost", 0), _TRIAGE_LOST_OFFERS),
                    ("base_refusal_limit", record.get("base_refusals", 0), _TRIAGE_BASE_REFUSALS),
                ) if count >= most), None)
                if expired and record["noticed"]:
                    del records[source]
                    changed = True
                elif not record["noticed"] and (expired or (limit is not None and due_at <= now)):
                    notices.append((source, dict(repo=item["repo"], number=item["number"],
                                                 source_type=item["event_type"], delivery=record["delivery"],
                                                 reason=limit or "expired",
                                                 attempts=record["attempts"],
                                                 lost=record.get("lost", 0),
                                                 base_refusals=record.get("base_refusals", 0),
                                                 indeterminate=record.get("indeterminate", 0))))
                elif not record["noticed"] and due_at <= now and len(due) < 8:
                    deferral = record.get("checkout_deferral")
                    if deferral and test_jobs is not None:
                        job = test_jobs.pending_for_scope(item["repo"], item["number"], include_completions=True)
                        if job is not None:
                            job.deferred_reviews = True
                            continue
                    due.append((source, {
                        **item, "checkout_deferred_review": deferral["review_id"],
                    } if deferral else item))
                    record["last_read"] = now
                    changed = True
        if changed:
            files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})
    return due, notices


def acknowledge_remediation_notice(home: Path, source: str, delivery: str) -> None:
    from .worklink.pr_ownership import protected_pr_lock, retire_pending_pr_delivery

    with protected_pr_lock(home, create=False) as files:
        if files is None:
            return
        records = _control_records(files, _REMEDIATION_DELIVERIES)
        record = records.get(source)
        if record is not None and record["delivery"] == delivery:
            item = record["item"]
            retire_pending_pr_delivery(
                files, item["repo"], item["number"], delivery_id=delivery, head_repo=item["head_repo"],
                head_ref=f"refs/heads/{item['head_ref']}", expires=record["expires"], disposition="unsettled",
            )
            del records[source]
            files.replace_json(_REMEDIATION_DELIVERIES, {"version": 1, "records": records})


def settle_stale_remediation_retry(home: Path, source: str, token: str) -> None:
    """Only live, conclusive evidence may retire a previously bound pending key."""
    from .worklink.pr_ownership import protected_pr_lock, retire_pending_pr_delivery

    with protected_pr_lock(home, create=False) as files:
        record = _control_records(files, _REMEDIATION_DELIVERIES).get(source) if files is not None else None
    if (record is None or record["transport"] is not None
            or record["expires"] <= _clock.time() or not record.get("recipient")):
        return
    item = record["item"]
    head = GithubPRHead(item["repo"], item["number"], item["author"], item["head_repo"], item["head_ref"], item["head_sha"])
    kind, base_ref, base_sha = item["event_type"], item["base_ref"], item["base_sha"]
    feedback = kind in GITHUB_PR_FEEDBACK_TYPES
    owned = _triage_owner(head, record["recipient"], kind) is not None
    try:
        actual, live_ref, oid, pr = (
            _read_dispatch_target(head, token) if feedback
            else _observed_dispatch_target(head, token, read_base_tip=owned)
        )
        mergeable = _dispatch_mergeability(kind, pr)
        deferral = record.get("checkout_deferral")
        stale = pr["state"] == "closed" or actual != head or live_ref != base_ref
        generation = None
        if not stale:
            try:
                if feedback:
                    retained_at = record.get("pressure_feedback_at")
                    raw = _dispatch_feedback(
                        head, item, record["actor"], item.get("source_version"), token, retained_at=retained_at,
                    )
                    if deferral or retained_at and raw.get("state") == "CHANGES_REQUESTED":
                        stale = not _deferred_review_is_current(head, raw["id"], record["recipient"], token)
                elif kind == "pr_ci_failure" and owned:
                    generation = _observe_ci_generation(head, base_ref, token)
                    expected, jobs = record.get("source_proof"), _retained_ci_jobs(record)
                    if generation.conclusions <= _PASSING_CI | _REMEDIATION_FAILURES:
                        if generation.actions_conclusions <= _PASSING_CI:
                            successors = _ci_job_successors(generation, jobs)
                            stale = bool(expected and successors and all(job.conclusion == "success" for job in successors))
                        elif generation.failed:
                            _require_current_ci(generation, expected, jobs)
                elif owned:
                    version = _remediation_proof(item.get("source_version"), "the original source version is unavailable")
                    if kind == "pr_changes_requested_stale":
                        _remediation_proof(record.get("source_proof"), "the original reviewed diff proof is unavailable")
                    current = _derived_remediation_source(
                        home, kind, head, base_ref, oid, record["recipient"], pr, token, _client_for_repository(head.repo),
                        reviewed_base=record.get("reviewed_base"),
                    )
                    stale = not _same_derived_source(
                        kind, current, version, record.get("source_proof"), base_moved=oid != base_sha,
                    )
            except _StaleRemediationSource:
                stale = True
            if record["proof"]:
                with protected_pr_lock(home, create=False) as files:
                    proofs = _retained_handoffs(_control_records(files, _VERIFIED_HANDOFFS), head) if files else {}
                matches = [row for row in proofs.values() if row["proof"]["version_digest"] == record["proof"]]
                retained = _remediation_proof(matches[0] if len(matches) == 1 else None, "handoff record unavailable")
                verdict = False if retained["revoked"] else _remediation_proof(
                    _verified_handoff_current(
                        proof := _handoff_from_json(retained["proof"]), _current_handoff_event(proof, pr, token), token,
                    ), "current handoff unavailable",
                )
                stale = stale or not verdict
        if stale:
            if generation is not None:
                _require_unchanged_ci_checks(head, generation, token)
            latest, latest_ref, latest_oid, closing_pr = (
                _read_dispatch_target(head, token) if feedback
                else _observed_dispatch_target(head, token, read_base_tip=owned)
            )
            if ((latest, latest_ref, closing_pr["state"]) != (actual, live_ref, pr["state"])
                    or not feedback and latest_oid != oid
                    or _dispatch_mergeability(kind, closing_pr) != mergeable):
                return
        elif feedback:
            _, _, descends = _observed_feedback_target(head, base_ref, base_sha, token)
            if descends is not False:
                return  # Unavailable proof cannot retire a pending review.
        else:
            return
    except ForgeError:
        return
    with protected_pr_lock(home, create=False) as files:
        if files is not None and _control_records(files, _REMEDIATION_DELIVERIES).get(source) == record:
            retire_pending_pr_delivery(
                files, head.repo, head.number, delivery_id=record["delivery"], head_repo=head.head_repo,
                head_ref=f"refs/heads/{head.head_ref}", expires=record["expires"], disposition="refused_stale",
            )


def _activity_prose(body: str, *, code_placeholder: str = "") -> str:
    """Keep the prose outside fenced and inline Markdown code."""
    fence = None
    prose = []
    for line in body.splitlines(keepends=True):
        marker = re.match(r"^[ \t]{0,3}(`{3,}|~{3,})", line)
        if fence:
            if (marker and marker.group(1)[0] == fence[0]
                    and len(marker.group(1)) >= len(fence)
                    and not line[marker.end():].strip()):
                fence = None
            continue
        if marker:
            fence = marker.group(1)
            continue
        if not line.startswith(("    ", "\t")):
            prose.append(line)
    text = "".join(prose)
    visible = []
    pos = 0
    while match := re.search(r"`+", text[pos:]):
        start = pos + match.start()
        visible.extend((text[pos:start], code_placeholder))
        ticks = match.group()
        end = re.search(r"(?<!`)" + re.escape(ticks) + r"(?!`)", text[start + len(ticks):])
        if end is None:
            return "".join(visible)
        pos = start + len(ticks) + end.end()
    visible.append(text[pos:])
    return "".join(visible)


_CHANGE_REQUEST = (
    r"(?:(?:could|can|would|will) you\s+)?(?:please\s+)?"
    r"(?:"
    r"(?:fix|change|update|implement|resolve|address|apply|patch|repair|handle|"
    r"take (?:over|ownership of|on)|push (?:a|the|your) fix)[ \t]+"
    r"(?!(?:your |the )?(?:review|comment)(?:[.?! \t]|$))\S|"
    r"take (?:this(?: (?:PR|change|work))?|it|the (?:change|PR))"
    r"(?:[ \t]+(?:on|over))?[ \t]*(?=[.?!]|$)|"
    r"make (?:this|the|these|those|a) (?:requested )?changes?\b"
    r")"
)
_REQUEST_GREETING = r"(?:(?:hi|hey|hello|please)[ \t]+)?"


def _handoff_prose(body: str) -> str:
    body = re.sub(r"<!--.*?(?:-->|$)", "", body, flags=re.DOTALL)
    prose = []
    quoted = False
    for line in _activity_prose(body, code_placeholder="\0").splitlines():
        # A lazy continuation of a Markdown quote need not repeat `>`.
        quoted = bool(line.strip()) and (quoted or bool(re.match(r"^\s*(?:>|&gt;)", line)))
        if not quoted:
            prose.append(line)
    return "\n".join(prose)


def _direct_handoff(body: str, recipient: str) -> bool:
    return bool(re.search(
        rf"^[ \t]*{_REQUEST_GREETING}@{re.escape(recipient)}"
        rf"(?:[,:][ \t]*|[ \t]+){_CHANGE_REQUEST}",
        _handoff_prose(body), re.IGNORECASE | re.MULTILINE,
    ))


def _looks_like_change_request(prose: str) -> bool:
    return bool(re.search(
        rf"^[ \t]*(?:{_REQUEST_GREETING}@[\w-]+(?:\[bot\])?(?:[,:][ \t]*|[ \t]+))?{_CHANGE_REQUEST}",
        prose, re.IGNORECASE | re.MULTILINE,
    ))


def _api_pr_read(endpoint: str, token: str) -> tuple[int, Any] | None:
    from mimir.pollers import _github_api_attestation

    return _github_api_attestation(endpoint, token)


def _pr_object(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _handoff_login(value: Any) -> str:
    return (value.casefold() if isinstance(value, str)
            and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}(?:\[bot\])?", value) else "")


def _triage_owner(head: GithubPRHead, recipient: str, kind: str) -> str | None:
    """The ownership basis of a same-repository PR that needs no handoff, if any.

    The bot's own PR qualifies for every framework kind. A PR the configured
    factory publishing identity opened qualifies only for mergeability triage
    (owner ruling 7, #2379), so Worklink can keep it current.
    """
    from mimir.github_identity import publisher_triage_author

    if head.head_repo != head.repo:
        return None
    if head.pr_author.casefold() == recipient.casefold():
        return "bot_author"
    return "publisher_author" if publisher_triage_author(head.pr_author, recipient, kind) else None


def _pr_timestamp(value: Any) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.timestamp() if parsed.tzinfo is not None else None
    except (ValueError, OverflowError, OSError):
        return None


def _remediation_repos(value: str) -> set[str]:
    return {
        repo.lower() for entry in value.split(",") if (repo := entry.strip())
        and _REPOSITORY.fullmatch(repo) and not {".", ".."}.intersection(repo.split("/"))
    }


def _provider_head(repo: str, record: dict, *, allow_closed: bool = False) -> GithubPRHead | None:
    from mimir.access_control import _valid_git_branch


    base = _pr_object(record.get("base"))
    head = _pr_object(record.get("head"))
    base_repo = _pr_object(base.get("repo")).get("full_name")
    head_repo = _pr_object(head.get("repo")).get("full_name")
    author = _pr_object(record.get("user")).get("login")
    number, ref, sha = record.get("number"), head.get("ref"), head.get("sha")
    if (
        (record.get("state") == "open" and record.get("merged") is not True and not record.get("merged_at")
         or allow_closed and record.get("state") == "closed")
        and isinstance(base_repo, str) and base_repo.lower() == repo
        and type(number) is int and number > 0 and _handoff_login(author)
        and isinstance(head_repo, str) and _REPOSITORY.fullmatch(head_repo)
        and _valid_git_branch(ref) and isinstance(sha, str) and _SHA.fullmatch(sha)
    ):
        return GithubPRHead(repo, number, author, head_repo.lower(), ref, sha.lower())
    return None


def _control_records(files: Any, name: str) -> dict:
    from .worklink.pr_ownership import PRControlError

    try:
        data = files.read_json(name)
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict) or data.get("version") != 1 or not isinstance(data.get("records"), dict):
        raise PRControlError("invalid PR handoff store")
    return data["records"]


def _sample_from_json(raw: dict) -> GithubPRHeadSample:
    sample = GithubPRHeadSample(raw["started_at"], raw["finished_at"], GithubPRHead(**raw["head"]))
    if not 0 < sample.started_at <= sample.finished_at or asdict(sample) != raw:
        raise ValueError("invalid PR head sample")
    return sample


def _head_history_sample(raw: dict) -> GithubPRHeadSample:
    if not isinstance(raw, dict):
        raise ValueError("invalid PR head sample")
    return _sample_from_json({key: value for key, value in raw.items() if key != "review_base"})


def _remediation_base_tip(repo: str, ref: str, token: str) -> str | None:
    result = _api_pr_read(f"repos/{repo}/git/ref/heads/{quote(ref, safe='')}", token)
    value = _pr_object(result[1]) if result and result[0] == 200 else {}
    obj = _pr_object(value.get("object"))
    oid = obj.get("sha")
    if (value.get("ref") == f"refs/heads/{ref}" and obj.get("type") == "commit"
            and isinstance(oid, str) and _SHA.fullmatch(oid)):
        return oid
    return None


def sample_remediation_pr_heads(home: Path, repos: str, token: str) -> None:
    """Keep a bounded authenticated history, independent of subprocess output."""
    from mimir.access_control import _valid_git_branch
    from .worklink.pr_ownership import PRControlError, protected_pr_lock

    if not token:
        return
    for repo in sorted(_remediation_repos(repos)):
        started = _clock.time()
        result = _api_pr_read(f"repos/{repo}/pulls?state=open&sort=created&direction=desc&per_page=100", token)
        finished = _clock.time()
        if result is None or result[0] != 200 or not isinstance(result[1], list) or started > finished:
            continue
        samples = []
        tips: dict[str, tuple[str | None, float]] = {}
        for raw in map(_pr_object, result[1]):
            head = _provider_head(repo, raw)
            if head is None:
                continue
            sample = asdict(GithubPRHeadSample(started, finished, head))
            base = _pr_object(raw.get("base"))
            ref = base.get("ref")
            if head.head_repo == repo and _valid_git_branch(ref):
                if ref not in tips and len(tips) < 4:
                    tip = _remediation_base_tip(repo, ref, token)
                    tips[ref] = tip, _clock.time()
                tip, checked_at = tips.get(ref, (None, finished))
                # The pulls API's base.sha can lag the separately observed live ref.
                if tip is not None and checked_at >= finished:
                    sample["review_base"] = {"ref": ref, "sha": tip, "checked_at": checked_at}
            samples.append((head.number, sample))
        try:
            with protected_pr_lock(home) as files:
                records = _control_records(files, _HEAD_SAMPLES)
                history = {
                    key: [raw for raw in values if _head_history_sample(raw).finished_at > finished - _HANDOFF_LIFETIME]
                    for key, values in records.items()
                }
                for number, sample in samples:
                    history.setdefault(f"{repo}#{number}", []).append(sample)
                files.replace_json(_HEAD_SAMPLES, {
                    "version": 1,
                    "records": {
                        key: sorted(samples, key=lambda s: (s["finished_at"], s["started_at"]))[-16:]
                        for key, samples in history.items() if samples
                    },
                })
        except (PRControlError, OSError, ValueError, TypeError, KeyError):
            log.warning("Could not record authenticated PR head samples for %s", repo)


@dataclass(frozen=True)
class _HandoffEvent:
    kind: str
    provider_event_id: int
    effective_at: float
    version_digest: str
    actor: str
    recipient: str


def _handoff_event(kind: str, event_id: Any, at: float, actor: str, recipient: str,
                   version: str) -> _HandoffEvent | None:
    if type(event_id) is not int or event_id <= 0 or not actor or actor == recipient:
        return None
    digest = hashlib.sha256(json.dumps(
        (kind, event_id, at, actor, recipient, version), ensure_ascii=False,
    ).encode()).hexdigest()
    return _HandoffEvent(kind, event_id, at, digest, actor, recipient)


def _comment_endpoint(repo: str, kind: str, event_id: int) -> str:
    return f"repos/{repo}/{'issues' if kind == 'issue_comment' else 'pulls'}/comments/{event_id}"


def _feedback_endpoint(head: GithubPRHead, item: dict) -> tuple[str, int] | None:
    kind = item["event_type"]
    url = item.get("url")
    if not isinstance(url, str):
        return None
    fragment = url.rsplit("#", 1)[-1]
    prefix = {"issue_comment": "issuecomment-", "pr_review_comment": "discussion_r",
              "pr_review": "pullrequestreview-"}[kind]
    if not fragment.startswith(prefix) or not re.fullmatch(r"[1-9][0-9]{0,19}", fragment[len(prefix):]):
        return None
    event_id = int(fragment[len(prefix):])
    return (f"repos/{head.repo}/pulls/{head.number}/reviews/{event_id}"
            if kind == "pr_review" else _comment_endpoint(head.repo, kind, event_id)), event_id


def _feedback_record(
    head: GithubPRHead, item: dict, actor: str, token: str,
    *, retained_at: float | None = None,
) -> tuple[dict, float] | None:
    from mimir.github_identity import same_github_url

    locator = _feedback_endpoint(head, item)
    if locator is None:
        return None
    endpoint, event_id = locator
    kind = item["event_type"]
    result = _api_pr_read(endpoint, token)
    raw = _pr_object(result[1]) if result is not None and result[0] == 200 else {}
    if (type(raw.get("id")) is not int or raw["id"] != event_id
            or _handoff_login(_pr_object(raw.get("user")).get("login")) != actor):
        return None
    if not same_github_url(raw.get("html_url"), item["url"]):
        return None
    if kind != "pr_review" and not _comment_belongs(head, kind, raw):
        return None
    if kind == "pr_review" and raw.get("state") not in ("COMMENTED", "CHANGES_REQUESTED", "APPROVED", "DISMISSED"):
        return None
    at = _pr_timestamp(raw.get("submitted_at" if kind == "pr_review" else "created_at"))
    now = _clock.time()
    if at is None or at > now or (at <= now - _HANDOFF_LIFETIME and at != retained_at):
        return None
    return raw, at


def _is_top_level_review_comment(raw: dict, token: str) -> bool:
    from mimir.github_identity import same_github_url
    from mimir.pollers import _github_api_attestation

    node_id = raw.get("node_id")
    if not isinstance(node_id, str) or not 0 < len(node_id) <= 256:
        return False
    # REST may omit in_reply_to_id. Only GraphQL's explicit replyTo null
    # for this exact comment distinguishes a root from an incomplete reply.
    response = _github_api_attestation("graphql", token, body={
        "query": """query($id: ID!) {
            node(id: $id) {
                __typename
                ... on PullRequestReviewComment { id url replyTo { id } }
            }
        }""",
        "variables": {"id": node_id},
    })
    data = _pr_object(response[1]) if response and response[0] == 200 else {}
    node = _pr_object(_pr_object(data.get("data")).get("node"))
    return (not data.get("errors") and node.get("__typename") == "PullRequestReviewComment"
            and node.get("id") == node_id and same_github_url(node.get("url"), raw["html_url"])
            and "replyTo" in node and node["replyTo"] is None)


def _feedback_version_proof(kind: str, raw: dict, *, token: str = "") -> str | None:
    body, commit = raw.get("body"), raw.get("commit_id")
    if ("body" not in raw or body is not None and not isinstance(body, str)
            or commit is not None and (not isinstance(commit, str) or not _SHA.fullmatch(commit))):
        return None
    if kind == "pr_review":
        if "commit_id" not in raw or _pr_timestamp(raw.get("submitted_at")) is None:
            return None
    else:
        created, updated = _pr_timestamp(raw.get("created_at")), _pr_timestamp(raw.get("updated_at"))
        if body is None or created is None or updated is None or updated < created:
            return None
    if kind == "pr_review_comment":
        line = raw.get("line")
        reply = raw.get("in_reply_to_id")
        if (commit is None or not isinstance(raw.get("path"), str) or not raw["path"]
                or "line" not in raw or line is not None and not _positive_id(line)
                or raw.get("side") not in ("LEFT", "RIGHT")
                or not _positive_id(raw.get("pull_request_review_id"))
                or reply is not None and not _positive_id(reply)):
            return None
        if "in_reply_to_id" not in raw and not _is_top_level_review_comment(raw, token):
            return None
    return remediation_feedback_version(raw)


def _has_remediation_status(row: dict) -> bool:
    status, conclusion = row.get("status"), row.get("conclusion")
    if status == "completed":
        return isinstance(conclusion, str) and (
            conclusion in _FAILED_JOB_CONCLUSIONS or conclusion in _PASSING_CI or conclusion == "stale"
        )
    return (status in ("queued", "in_progress", "requested", "waiting", "pending")
            and "conclusion" in row and conclusion is None)


def _remediation_job_locator(repository: str, row: dict) -> tuple[int, int] | None:
    url = row.get("details_url")
    locator = re.fullmatch(
        rf"https://github\.com/{re.escape(repository)}/actions/runs/([1-9][0-9]{{0,18}})/job/([1-9][0-9]{{0,18}})",
        url, re.IGNORECASE,
    ) if isinstance(url, str) else None
    return (int(locator[1]), int(locator[2])) if locator else None


def _complete_check_rows(payload: object, head_oid: str) -> list[dict]:
    data = _pr_object(payload)
    rows = data.get("check_runs")
    count = data.get("total_count")
    if (not isinstance(rows, list) or type(count) is not int or count != len(rows) or count > 100
            or any(not isinstance(row, dict) or row.get("head_sha") != head_oid
                   or type(row.get("id")) is not int or row["id"] < 1
                   or not _has_remediation_status(row)
                   or not all(row.get(key) is None or isinstance(row[key], str)
                              for key in ("completed_at", "details_url"))
                   for row in rows)
            or len({row["id"] for row in rows}) != count):
        raise ForgeError("incomplete remediation checks")
    return rows


_CI_PROOF_UNAVAILABLE = "current CI checks, workflow runs or jobs could not be verified"


def _read_remediation_checks(repository: str, head: str, read: Callable[[str], Any]) -> list[dict]:
    try:
        return _complete_check_rows(read(f"repos/{repository}/commits/{head}/check-runs?filter=all&per_page=100"), head)
    except ForgeError as exc:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE) from exc


def _positive_id(value: Any) -> bool:
    return type(value) is int and value > 0


def _remediation_action_check(repository: str, check: dict) -> tuple[int, int, int, int]:
    run_id, job_id = _remediation_proof(_remediation_job_locator(repository, check), _CI_PROOF_UNAVAILABLE)
    suite, app = _pr_object(check.get("check_suite")).get("id"), _pr_object(check.get("app"))
    name = check.get("name")
    if (app.get("slug") != "github-actions" or not _positive_id(app.get("id")) or not _positive_id(suite)
            or not isinstance(name, str) or not name
            or (check["status"] == "completed" and _pr_timestamp(check.get("completed_at")) is None)):
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return run_id, job_id, suite, app["id"]


def _external_check(repository: str, check: dict) -> dict:
    """Admit a check outside the job inventory only with a positive app identity."""
    app, name = _pr_object(check.get("app")), check.get("name")
    # A job locator on a row no listed attempt contains contradicts the
    # inventory; it is not an independently identified non-job check.
    if (not _positive_id(app.get("id")) or not isinstance(app.get("slug"), str) or not app["slug"]
            or not isinstance(name, str) or not name or _remediation_job_locator(repository, check) is not None
            or (check["status"] == "completed" and _pr_timestamp(check.get("completed_at")) is None)):
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return check


def _current_external_checks(rows: list[dict]) -> tuple[dict, ...] | None:
    """Select GitHub's latest completion per external (app, name), when proven."""
    groups: dict[tuple[int, str], list[dict]] = {}
    for row in rows:
        groups.setdefault((row["app"]["id"], row["name"]), []).append(row)
    current = []
    for group in groups.values():
        if len(group) == 1:
            current.append(group[0])
            continue
        # A re-requested check is replaced only by a strictly later completion.
        stamps = [_pr_timestamp(row.get("completed_at")) if row["status"] == "completed" else None for row in group]
        if None in stamps or stamps.count(max(stamps)) != 1:
            return None
        current.append(group[stamps.index(max(stamps))])
    return tuple(current)


def _remediation_job_matches(repository: str, check: dict, run: dict, job: dict, job_id: int) -> bool:
    run_id = run["id"]
    prefix = f"https://api.github.com/repos/{repository}".casefold()
    return (
        _positive_id(job.get("run_attempt")) and job["run_attempt"] <= run["run_attempt"]
        and all(type(job.get(key)) is type(value) and job[key] == value for key, value in (
            ("id", job_id), ("run_id", run_id), ("name", check["name"]), ("head_sha", check["head_sha"]),
            ("status", check["status"]), ("conclusion", check["conclusion"]), ("completed_at", check["completed_at"]),
        ))
        and str(job.get("run_url")).casefold() == f"{prefix}/actions/runs/{run_id}"
        and str(job.get("check_run_url")).casefold() == f"{prefix}/check-runs/{check['id']}"
    )


def _job_check_run(repository: str, job: dict) -> int | None:
    url = job.get("check_run_url")
    match = re.fullmatch(
        rf"https://api\.github\.com/repos/{re.escape(repository)}/check-runs/([1-9][0-9]{{0,18}})",
        url, re.IGNORECASE,
    ) if isinstance(url, str) else None
    return int(match[1]) if match else None


def remediation_discovery_failures(
    repository: str, head: str, checks_data: dict, runs: list[dict], read: Callable[[str], Any],
    *, owned: bool,
) -> tuple[list[dict] | None, tuple[dict, ...]]:
    """Select hints through the same CI observation the server binds against.

    Owned PRs return the observation's all-attempts failure inventory, so a
    hint is exactly what the server can later verify, or None when job
    discovery must defer. Verified jobless failures can still be reported.
    Notifications for other authors drop only a failure proven to belong to
    a cancelled run attempt.
    """
    failures = [
        check for check in checks_data["check_runs"] if isinstance(check, dict)
        and check.get("status") == "completed" and isinstance(check.get("conclusion"), str)
        and check["conclusion"] in _REMEDIATION_FAILURES
    ]
    if not owned and (not failures or not remediation_cancelled_runs(runs, head)):
        return failures, ()
    if owned:
        try:
            _complete_check_rows(checks_data, head)
        except ForgeError as exc:
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE) from exc
        if any(not isinstance(run, dict) or run.get("head_sha") != head or not _has_remediation_status(run)
               for run in runs):
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        # A running or successful rerun can still have a failed earlier attempt.
        if not failures and all(
            type(run.get("run_attempt")) is int and run["run_attempt"] == 1
            and run["conclusion"] not in _REMEDIATION_FAILURES for run in runs
        ):
            return [], ()
        # Share run and attempt reads, including failures, but always refresh listings.
        run_prefix = f"repos/{repository}/actions/runs/"
        answers: dict[str, Any] = {}

        def read_once(path: str) -> Any:
            if not path.startswith(run_prefix):
                return read(path)
            if path not in answers:
                try:
                    answers[path] = read(path)
                except ForgeError as exc:
                    answers[path] = exc
            answer = answers[path]
            if isinstance(answer, ForgeError):
                raise answer
            return answer

        jobless = _jobless_ci_failures(repository, head, read_once)
        try:
            return observe_remediation_ci(repository, head, read_once).listed_failures, jobless
        except PRRemediationDeferred:
            return None, jobless
    generation = observe_remediation_ci(repository, head, read)
    observed = {row["id"]: row for row in generation.rows}
    notices = []
    for check in failures:
        if observed.get(check.get("id")) is None:
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        job = generation.jobs.get(check["id"])
        if job is None or job.attempt_conclusion != "cancelled":
            notices.append(check)
    return notices, ()


_REMEDIATION_RUN_FIELDS = ("id", "workflow_id", "run_number", "run_attempt", "check_suite_id",
                           "head_sha", "head_branch", "event", "status", "conclusion")


def _read_remediation_actions(repository: str, path: str, read: Callable[[str], Any]) -> dict:
    try:
        return _pr_object(read(f"repos/{repository}/actions/{path}"))
    except ForgeError as exc:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE) from exc


def _list_remediation_runs(repository: str, head: str, read: Callable[[str], Any]) -> dict[int, dict]:
    data = _read_remediation_actions(repository, f"runs?head_sha={head}&per_page=100", read)
    runs, count = data.get("workflow_runs"), data.get("total_count")
    if (not isinstance(runs, list) or type(count) is not int or count != len(runs) or count > 100
            or any(not isinstance(run, dict) or run.get("head_sha") != head
                   or any(not _positive_id(run.get(key)) for key in _REMEDIATION_RUN_FIELDS[:5])
                   or any(not isinstance(run.get(key), str) or not run[key] for key in ("head_branch", "event"))
                   or str(_pr_object(run.get("repository")).get("full_name")).casefold() != repository.casefold()
                   or not _has_remediation_status(run) for run in runs)
            or len({run["id"] for run in runs}) != count
            or len({(run["workflow_id"], run["run_number"]) for run in runs}) != count
            or sum(run["run_attempt"] for run in runs) > 100):
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return {run["id"]: {key: run[key] for key in _REMEDIATION_RUN_FIELDS} for run in runs}


def _read_remediation_run(repository: str, run: dict, read: Callable[[str], Any]) -> dict:
    details = _read_remediation_actions(repository, f"runs/{run['id']}", read)
    if (any(key not in details or type(details[key]) is not type(value) or details[key] != value
            for key, value in run.items())
            or str(_pr_object(details.get("repository")).get("full_name")).casefold() != repository.casefold()):
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return details


def _read_remediation_attempt(
    repository: str, run: dict, attempt: int, read: Callable[[str], Any],
) -> tuple[dict, list]:
    """Read one completed run attempt and its own job collection."""
    path = f"runs/{run['id']}/attempts/{attempt}"
    record = _read_remediation_actions(repository, path, read)
    if (any(type(record.get(key)) is not type(run[key]) or record[key] != run[key]
            for key in ("id", "workflow_id", "run_number", "head_sha", "head_branch", "event"))
            or type(record.get("run_attempt")) is not int or record["run_attempt"] != attempt
            or record.get("status") != "completed" or not _has_remediation_status(record)
            or str(_pr_object(record.get("repository")).get("full_name")).casefold() != repository.casefold()
            or attempt == run["run_attempt"] and any(
                record.get(key) != run[key] for key in ("check_suite_id", "status", "conclusion"))):
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    data = _read_remediation_actions(repository, f"{path}/jobs?per_page=100", read)
    batch, total = data.get("jobs"), data.get("total_count")
    # An attempt may run no job, for example a startup failure.
    if not isinstance(batch, list) or type(total) is not int or total != len(batch) or not 0 <= total <= 100:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return record, batch


def _jobless_ci_failures(repository: str, head: str, read: Callable[[str], Any]) -> tuple[dict, ...]:
    """Report only what each failed attempt and its empty job list prove."""
    failures = []
    for run in _list_remediation_runs(repository, head, read).values():
        try:
            details = _read_remediation_run(repository, run, read)
        except PRRemediationDeferred:
            continue
        for attempt in range(1, run["run_attempt"] + 1):
            try:
                record, batch = _read_remediation_attempt(repository, run, attempt, read)
            except PRRemediationDeferred:
                continue
            if not batch and record["conclusion"] in _REMEDIATION_FAILURES:
                failures.append(dict(record, name=record.get("name") or details.get("name")))
    return tuple(failures)


def observe_remediation_ci(
    repository: str, head: str, read: Callable[[str], Any],
) -> _RemediationCIGeneration:
    """The single CI proof gate: anything not positively established defers.

    Actions jobs are identified by every listed run attempt's own job
    inventory, not by a row's URL. Each job's cancellation is read from its
    own attempt. Rows outside the inventory need a positive app identity and
    keep only their review-status role.
    """
    def list_runs() -> dict[int, dict]:
        runs = _list_remediation_runs(repository, head, read)
        if any(run["status"] != "completed" for run in runs.values()):
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        return runs

    rows = _read_remediation_checks(repository, head, read)
    listed = list_runs()
    newest = {(run["workflow_id"], run["event"], run["head_branch"]): run
              for run in sorted(listed.values(), key=lambda run: run["run_number"])}
    current = {run["id"]: run for run in newest.values()}

    # The check-runs count is not a job inventory. Read every listed run
    # attempt and its own job collection; each attempt carries its own
    # status, conclusion and check suite.
    inventory, attempts, by_check = {}, {}, {}
    for run_id, run in listed.items():
        _read_remediation_run(repository, run, read)
        for attempt in range(1, run["run_attempt"] + 1):
            record, batch = _read_remediation_attempt(repository, run, attempt, read)
            attempts[run_id, attempt] = record
            if len(inventory) + len(batch) > len(rows):
                raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
            for job in batch:
                job = _pr_object(job)
                job_id, check_id = job.get("id"), _job_check_run(repository, job)
                if (not _positive_id(job_id) or job_id in inventory or check_id is None or check_id in by_check
                        or not _positive_id(job.get("run_id")) or job["run_id"] != run_id
                        or not _positive_id(job.get("run_attempt")) or job["run_attempt"] != attempt):
                    raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
                inventory[job_id] = job
                by_check[check_id] = job
    listed_rows = {row["id"] for row in rows}
    if not by_check.keys() <= listed_rows:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)

    jobs, external = {}, []
    for row in rows:
        job_row = by_check.get(row["id"])
        if job_row is None:
            external.append(_external_check(repository, row))
            continue
        run_id, job_id, suite, app_id = _remediation_action_check(repository, row)
        run, attempt = listed.get(run_id), job_row["run_attempt"]
        if row["status"] != "completed" or run is None:
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        job = _read_remediation_actions(repository, f"jobs/{job_id}", read)
        # Both the inventory entry and the job read must name this row's
        # locator, its run and the attempt whose suite the row belongs to.
        if (attempts.get((run_id, attempt), {}).get("check_suite_id") != suite or any(
                not _remediation_job_matches(repository, row, run, record, job_id) or record["run_attempt"] != attempt
                for record in (job_row, job)
        )):
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        jobs[row["id"]] = _RemediationCIJob(
            row["id"], run_id, job_id, suite, attempt, app_id, row["conclusion"], row["completed_at"],
            run["workflow_id"], run["run_number"], row["name"], run["event"], run["head_branch"],
            attempts[run_id, attempt]["conclusion"],
        )
    # A rerun can execute only selected jobs. A slot remains effective until
    # that slot, not merely its workflow, has an independently linked successor.
    by_run: dict[int, dict[str, _RemediationCIJob]] = {}
    run_apps: dict[int, int] = {}
    seen_slots = set()
    for job in sorted(jobs.values(), key=lambda job: job.attempt):
        key = (job.run_id, job.attempt, job.name)
        if key in seen_slots or run_apps.setdefault(job.run_id, job.app_id) != job.app_id:
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        seen_slots.add(key)
        by_run.setdefault(job.run_id, {})[job.name] = job
    effective = []
    for run_id, slots in by_run.items():
        run = listed[run_id]
        latest = newest[run["workflow_id"], run["event"], run["head_branch"]]
        if run_id != latest["id"]:
            successor = latest["id"]
            if (successor not in by_run or run_apps[run_id] != run_apps[successor]
                    or not slots.keys() <= by_run[successor].keys()):
                raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
            continue
        conclusions = {job.conclusion for job in slots.values()}
        if (not conclusions
                or run["conclusion"] not in _FAILED_JOB_CONCLUSIONS and conclusions & _FAILED_JOB_CONCLUSIONS
                or run["conclusion"] in _REMEDIATION_FAILURES and not conclusions & _REMEDIATION_FAILURES):
            raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
        effective.extend(slots.values())
    if list_runs() != listed:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)
    return _RemediationCIGeneration(
        rows, jobs, listed, current, tuple(effective), tuple(external), _current_external_checks(external),
    )


def _read_remediation_ci(path: str, token: str) -> Any:
    result = _api_pr_read(path, token)
    return result[1] if result and result[0] == 200 else None


def _live_remediation_ci(head: GithubPRHead, token: str) -> _RemediationCIGeneration:
    return observe_remediation_ci(head.repo, head.head_sha, lambda path: _read_remediation_ci(path, token))


def _require_unchanged_ci_checks(head: GithubPRHead, generation: _RemediationCIGeneration, token: str) -> None:
    closing = _read_remediation_checks(head.repo, head.head_sha, lambda path: _read_remediation_ci(path, token))
    if {row["id"]: row for row in closing} != {row["id"]: row for row in generation.rows}:
        raise PRRemediationDeferred(_CI_PROOF_UNAVAILABLE)


def _retained_ci_jobs(record: dict) -> tuple[GithubCIFailureJob, ...]:
    try:
        return tuple(GithubCIFailureJob(**job) for job in record.get("ci_jobs", ()))
    except TypeError:
        # Earlier records retained slots, not independently ordered jobs.
        raise PRRemediationDeferred("the original CI job ordering could not be verified") from None


def _require_current_ci(
    generation: _RemediationCIGeneration, expected: str | None,
    expected_jobs: tuple[GithubCIFailureJob, ...], *, green: bool = False,
) -> None:
    if expected and expected_jobs and generation.proof == expected and generation.failing_jobs == expected_jobs and not green:
        return
    successors = _ci_job_successors(generation, expected_jobs)
    _remediation_proof(True if expected and successors else None,
                       "the previously failing CI generation has no verified successor")
    # A skipped replacement says nothing about the job that failed.
    if generation.green and all(job.conclusion == "success" for job in successors):
        if green:
            return
        raise _StaleRemediationSource("the scoped CI has passed")
    failed_checks = {row["id"] for row in generation.failed}
    if not green and any(job.check_id in failed_checks for job in successors):
        raise _StaleRemediationSource("the scoped failing check generation changed")
    raise PRRemediationDeferred("no conclusive failing or green CI replacement on the reviewed head")


def _ci_job_successors(
    generation: _RemediationCIGeneration, originals: tuple[GithubCIFailureJob, ...], *, distinct: bool = True,
) -> tuple[_RemediationCIJob, ...]:
    successors = []
    for original in originals:
        if any(job.version != original for job in generation.jobs.values()
               if job.check_id == original.check_id or job.job_id == original.job_id):
            return ()
        candidates = [job for job in generation.current_jobs
                      if job.slot == (original.app_id, original.workflow_id, original.event, original.branch, original.name)]
        if len(candidates) != 1:
            return ()
        job = candidates[0]
        if (job.check_id == original.check_id or job.job_id == original.job_id or not (
            job.run_id == original.run_id and job.run_number == original.run_number and job.attempt > original.attempt
            or job.run_id != original.run_id and job.run_number > original.run_number
        )):
            return ()
        successors.append(job)
    if distinct and len(successors) != len({job.check_id for job in successors}):
        return ()
    return tuple(successors)


def _comment_belongs(head: GithubPRHead, kind: str, raw: dict) -> bool:
    key, path = ("issue_url", "issues") if kind == "issue_comment" else ("pull_request_url", "pulls")
    value = raw.get(key)
    return isinstance(value, str) and value.casefold() == f"https://api.github.com/repos/{head.repo}/{path}/{head.number}"


def _tag_event(head: GithubPRHead, kind: str, raw: dict, recipient: str) -> _HandoffEvent | None:
    if kind not in {"issue_comment", "pr_review_comment"} or not _comment_belongs(head, kind, raw):
        return None
    at = _pr_timestamp(raw.get("created_at"))
    updated = _pr_timestamp(raw.get("updated_at"))
    body = raw.get("body")
    if at is None or updated != at or not isinstance(body, str) or not _direct_handoff(body, recipient):
        return None
    return _handoff_event(
        kind, raw.get("id"), at, _handoff_login(_pr_object(raw.get("user")).get("login")),
        recipient, body,
    )


def _assignment_event(head: GithubPRHead, pr: dict, recipient: str,
                      token: str) -> tuple[bool, _HandoffEvent | None]:
    assignees = pr.get("assignees")
    if not isinstance(assignees, list) or any(
        not _handoff_login(_pr_object(user).get("login")) for user in assignees
    ):
        return False, None
    if not any(_handoff_login(_pr_object(user).get("login")) == recipient for user in assignees):
        return True, None
    candidates = []
    ids: set[int] = set()
    for page in range(1, 4):
        suffix = "" if page == 1 else f"&page={page}"
        result = _api_pr_read(f"repos/{head.repo}/issues/{head.number}/timeline?per_page=100{suffix}", token)
        if result is None or result[0] != 200 or not isinstance(result[1], list):
            return False, None
        for raw in map(_pr_object, result[1]):
            if not isinstance(raw.get("event"), str):
                return False, None
            if raw["event"] in ("assigned", "unassigned"):
                assignee = _handoff_login(_pr_object(raw.get("assignee")).get("login"))
                if not assignee:
                    return False, None
                if assignee != recipient:
                    continue
                at = _pr_timestamp(raw.get("created_at"))
                event_id = raw.get("id")
                if at is None or type(event_id) is not int or event_id < 1 or event_id in ids:
                    return False, None
                ids.add(event_id)
                candidates.append((at, raw))
        if len(result[1]) < 100:
            break
    else:
        return False, None
    candidates.sort(key=lambda item: item[0], reverse=True)
    if not candidates or (len(candidates) > 1 and candidates[0][0] == candidates[1][0]):
        return False, None
    at, raw = candidates[0]
    if raw["event"] == "unassigned":
        return True, None
    event = _handoff_event(
        "assigned", raw.get("id"), at, _handoff_login(_pr_object(raw.get("actor")).get("login")),
        recipient, "assigned",
    )
    return event is not None, event


def _handoff_key(event: _HandoffEvent | GithubPRHandoff) -> str:
    return f"{event.kind}:{event.provider_event_id}"


def _handoff_from_json(raw: dict) -> GithubPRHandoff:
    fields = {**raw, "before": _sample_from_json(raw["before"]), "after": _sample_from_json(raw["after"])}
    proof = GithubPRHandoff(**fields)
    if not (
        proof.kind in _HANDOFF_KINDS and type(proof.provider_event_id) is int and proof.provider_event_id > 0
        and re.fullmatch(r"[a-f0-9]{64}", proof.version_digest)
        and proof.actor and proof.recipient and proof.actor != proof.recipient
        and proof.before.head == proof.after.head
        and proof.before.finished_at < proof.effective_at < proof.after.started_at
        and proof.expires_at == proof.effective_at + _HANDOFF_LIFETIME
    ):
        raise ValueError("invalid retained PR handoff")
    return proof


def _handoff_actor_trusted(repo: str, event: _HandoffEvent, token: str) -> bool | None:
    result = _api_pr_read(f"repos/{repo}/collaborators/{quote(event.actor, safe='')}", token)
    if result is not None and result[0] in {204, 404}:
        return result[0] == 204
    return None


def _current_handoff_event(proof: GithubPRHandoff, pr: dict, token: str) -> tuple[bool, _HandoffEvent | None]:
    if proof.kind == "assigned":
        return _assignment_event(proof.head, pr, proof.recipient, token)
    result = _api_pr_read(_comment_endpoint(proof.head.repo, proof.kind, proof.provider_event_id), token)
    if result is not None and result[0] == 404:
        return True, None
    if result is None or result[0] != 200 or not isinstance(result[1], dict):
        return False, None
    raw = result[1]
    created, updated = _pr_timestamp(raw.get("created_at")), _pr_timestamp(raw.get("updated_at"))
    if (
        not _positive_id(raw.get("id")) or raw["id"] != proof.provider_event_id
        or not _comment_belongs(proof.head, proof.kind, raw)
        or not isinstance(raw.get("body"), str)
        or not _handoff_login(_pr_object(raw.get("user")).get("login"))
        or created is None or updated is None or updated < created
    ):
        return False, None
    return True, _tag_event(proof.head, proof.kind, raw, proof.recipient)


def _verified_handoff_current(
    proof: GithubPRHandoff, current: tuple[bool, _HandoffEvent | None], token: str,
) -> bool | None:
    known, event = current
    if not known:
        return None
    if event is None or event.version_digest != proof.version_digest:
        return False
    return _handoff_actor_trusted(proof.head.repo, event, token)


def _retained_handoffs(records: dict, head: GithubPRHead) -> dict:
    target = f"{head.repo}#{head.number}"
    values = records.get(target, {})
    if not isinstance(values, dict) or len(values) > 16:
        raise ValueError("invalid retained PR handoff records")
    for key, record in values.items():
        proof = _handoff_from_json(record["proof"])
        if (key != _handoff_key(proof) or type(record["revoked"]) is not bool
                or (proof.head.repo, proof.head.number) != (head.repo, head.number)):
            raise ValueError("invalid retained PR handoff identity")
    return values


def _read_live_remediation_pr(repo: str, number: int, token: str) -> tuple[GithubPRHeadSample, dict] | None:
    started = _clock.time()
    result = _api_pr_read(f"repos/{repo}/pulls/{number}", token)
    finished = _clock.time()
    pr = _pr_object(result[1]) if result is not None and result[0] == 200 else {}
    head = _provider_head(repo, pr)
    if head is None or head.number != number or started > finished:
        return None
    return GithubPRHeadSample(started, finished, head), pr


def _remediation_pr_base(pr: dict, repository: str) -> tuple[str, str] | None:
    from mimir.access_control import _valid_git_branch

    base = _pr_object(pr.get("base"))
    ref, sha = base.get("ref"), base.get("sha")
    repo = _pr_object(base.get("repo")).get("full_name")
    if (isinstance(repo, str) and repo.casefold() == repository.casefold()
            and _valid_git_branch(ref) and isinstance(sha, str) and _SHA.fullmatch(sha)):
        return ref, sha.lower()
    return None


def _read_dispatch_target(head: GithubPRHead, token: str) -> tuple[GithubPRHead, str, str, dict]:
    result = _api_pr_read(f"repos/{head.repo}/pulls/{head.number}", token)
    pr = _pr_object(result[1]) if result and result[0] == 200 else {}
    observed = _provider_head(head.repo, pr, allow_closed=True)
    observed = _remediation_proof(
        observed if observed is not None and observed.number == head.number else None,
        "the current PR could not be verified",
    )
    ref, sha = _remediation_proof(
        _remediation_pr_base(pr, head.repo), "the current PR base could not be verified",
    )
    return observed, ref, sha, pr


def _observed_dispatch_target(
    head: GithubPRHead, token: str, *, read_base_tip: bool,
) -> tuple[GithubPRHead, str, str, dict]:
    observed, ref, pr_base_sha, pr = _read_dispatch_target(head, token)
    sha = pr_base_sha
    if read_base_tip and pr["state"] == "open":
        sha = _remediation_proof(
            _remediation_base_tip(head.repo, ref, token), "the current PR base tip could not be verified",
        )
        closing_head, closing_ref, closing_sha, closing_pr = _read_dispatch_target(head, token)
        if (closing_head, closing_ref, closing_sha, closing_pr["state"]) != (observed, ref, pr_base_sha, pr["state"]):
            raise PRRemediationDeferred("the PR target changed while observing its base")
        pr = closing_pr
    return observed, ref, sha, pr


def _find_verified_handoff(
    home: Path, live: GithubPRHeadSample, pr: dict, kind: str, feedback: dict,
    feedback_at: float, recipient: str, token: str,
) -> GithubPRHandoff | None:
    from .worklink.pr_ownership import protected_pr_lock

    head = live.head
    target = f"{head.repo}#{head.number}"
    # Do not hold the common owner lock across provider calls. At commit,
    # compare the target's complete original record before accepting reads.
    with protected_pr_lock(home) as files:
        original = _retained_handoffs(_control_records(files, _VERIFIED_HANDOFFS), head)
    assignment = _assignment_event(head, pr, recipient, token)
    direct_tag = _tag_event(head, kind, feedback, recipient)
    possible = {key: value for key, value in original.items()
                if value["proof"]["expires_at"] > _clock.time()}
    matches = []
    uncertain = False
    for key, record in possible.items():
        if record["revoked"]:
            continue
        proof = _handoff_from_json(record["proof"])
        if proof.recipient != recipient:
            continue
        current = assignment if proof.kind == "assigned" else _current_handoff_event(proof, pr, token)
        verdict = _verified_handoff_current(proof, current, token)
        if verdict is False:
            possible[key] = {**record, "revoked": True}
        if proof.head == head and proof.effective_at <= feedback_at:
            if verdict is True:
                matches.append(proof)
            elif verdict is None:
                uncertain = True
    events = [
        event for event in (assignment[1], direct_tag) if event is not None
        and _handoff_key(event) not in original and event.effective_at <= feedback_at
        and event.effective_at + _HANDOFF_LIFETIME > _clock.time()
    ]
    fresh = [event for event in events if _handoff_actor_trusted(head.repo, event, token) is True]
    with protected_pr_lock(home) as files:
        records = _control_records(files, _VERIFIED_HANDOFFS)
        if _retained_handoffs(records, head) != original:
            return None
        # A retained proof can never be rebracketed, even by correct samples.
        if fresh and not matches and not uncertain and len(fresh) == 1 and len(possible) < 16:
            event = fresh[0]
            history = _control_records(files, _HEAD_SAMPLES).get(target, [])
            proof = _bracket_handoff(event, live, [_head_history_sample(raw) for raw in history])
            if proof is not None:
                possible[_handoff_key(proof)] = {"proof": asdict(proof), "revoked": False}
                matches.append(proof)
        if possible != original:
            if possible:
                records[target] = possible
            else:
                records.pop(target, None)
            files.replace_json(_VERIFIED_HANDOFFS, {"version": 1, "records": records})
    return matches[0] if len(matches) == 1 and not uncertain and (
        not fresh or matches[0].version_digest == fresh[0].version_digest
    ) else None


def _bracket_handoff(event: _HandoffEvent, after: GithubPRHeadSample,
                     history: list[GithubPRHeadSample]) -> GithubPRHandoff | None:
    at = event.effective_at
    if not at < after.started_at:
        return None
    previous = [sample for sample in history
                if after.started_at - _HANDOFF_LIFETIME < sample.finished_at < at]
    if not previous:
        return None
    before = max(previous, key=lambda sample: sample.finished_at)
    if before.head != after.head or any(sample.head != after.head and (
        before.started_at <= sample.finished_at and sample.started_at <= after.finished_at
    ) or sample.started_at <= at <= sample.finished_at for sample in history):
        return None
    return GithubPRHandoff(**asdict(event), before=before, after=after, expires_at=at + _HANDOFF_LIFETIME)


class _StaleRemediationSource(ForgeError):
    """A live provider observation conclusively invalidated this source."""


class _ChangedReviewedDiff(_StaleRemediationSource):
    """Both published diffs were verified and they differ."""


class _ClearedBlockingReviews(_StaleRemediationSource):
    """A complete review listing has no current trusted blocker."""


class _UnverifiedRemediationBase(PRRemediationDeferred):
    """The live tip could not be proven to descend from the offered base."""


def _remediation_base_descends(repo: str, offered: str, tip: str, token: str) -> bool | None:
    if not isinstance(offered, str) or not _SHA.fullmatch(offered):
        return None
    if offered == tip:
        return True
    # Compare immutable commits. Skip page one, which can contain large file patches.
    result = _api_pr_read(f"repos/{repo}/compare/{offered}...{tip}?per_page=1&page=2", token)
    comparison = _pr_object(result[1]) if result and result[0] == 200 else {}
    status, behind = comparison.get("status"), comparison.get("behind_by")
    merge_base = _pr_object(comparison.get("merge_base_commit")).get("sha")
    if type(behind) is not int or not isinstance(merge_base, str) or not _SHA.fullmatch(merge_base):
        return None
    if status == "ahead" and behind == 0 and merge_base == offered:
        return True
    if status == "behind" and behind > 0 and merge_base == tip:
        return False
    if status == "diverged" and behind > 0 and merge_base not in (offered, tip):
        return False
    return None


def _observed_feedback_target(
    head: GithubPRHead, base_ref: str, offered: str, token: str,
) -> tuple[dict, str, bool | None]:
    observed, ref, _, pr = _read_dispatch_target(head, token)
    if (observed, ref, pr["state"]) != (head, base_ref, "open"):
        raise _StaleRemediationSource(_FRESH_HANDOFF)
    tip = _remediation_base_tip(head.repo, ref, token)
    for _ in range(3):
        if tip is None:
            raise _UnverifiedRemediationBase("the current PR base tip could not be verified")
        descends = _remediation_base_descends(head.repo, offered, tip, token)
        closing_head, closing_ref, _, closing_pr = _read_dispatch_target(head, token)
        if (closing_head, closing_ref, closing_pr["state"]) != (head, base_ref, "open"):
            raise PRRemediationDeferred("the PR target changed while observing its base")
        # PR base.sha is a projection and can lag a branch move. Verify the
        # live ref again before using either a positive or a negative comparison.
        current = _remediation_base_tip(head.repo, ref, token)
        if current == tip:
            return closing_pr, tip, descends
        tip = current
    raise _UnverifiedRemediationBase("the PR base tip kept moving during verification")


def _remediation_pr_rows(head: GithubPRHead, collection: str, token: str, *, issue: bool = False) -> list[dict]:
    rows = []
    ids = set()
    route = "issues" if issue else "pulls"
    for page in range(1, 4):
        response = _api_pr_read(
            f"repos/{head.repo}/{route}/{head.number}/{collection}?per_page=100&page={page}", token,
        )
        batch = response[1] if response and response[0] == 200 else None
        if not isinstance(batch, list) or len(batch) > 100:
            break
        for row in batch:
            identifier = _pr_object(row).get("id")
            if type(identifier) is not int or identifier < 1 or identifier in ids:
                raise PRRemediationDeferred("invalid PR review evidence")
            ids.add(identifier)
            rows.append(row)
        if len(batch) < 100:
            return rows
    raise PRRemediationDeferred("incomplete PR review evidence")


def _review_only_delivery_state(binding: GithubPRReviewBinding) -> tuple[list, list]:
    from .worklink.pr_ownership import locked_pr_ledger, protected_pr_lock

    head = binding.head
    with protected_pr_lock(Path(binding.home), create=False) as files:
        if files is None:
            return [], []
        with locked_pr_ledger(files) as ledger:
            settled = sorted(
                (key, row["status"]) for key, row in ledger["deliveries"].items()
                if row["key"] == f"{head.repo}#{head.number}"
            )
        now = _clock.time()
        pending = sorted(
            (key, row["delivery"], row["attempts"], row["transport"], row["expires"] <= now,
             row.get("checkout_deferral"))
            for key, row in _control_records(files, _REMEDIATION_DELIVERIES).items()
            if (row["item"]["repo"], row["item"]["number"]) == (head.repo, head.number)
        )
    # Time spent rereading unmodified hints is not a delivery state change.
    return pending, settled


def review_only_presentation_version(binding: GithubPRReviewBinding, token: str) -> str | None:
    """Observe metadata for deduplication, with no effect on the live binding."""
    from .worklink.pr_ownership import PRControlError

    if binding.event_type in GITHUB_PR_FEEDBACK_TYPES and binding.feedback_version is None:
        return None
    if binding.event_type == "pr_ci_failure" and binding.derived_version is None:
        # An unmatched notice is review-only; its repeat is defined by the
        # verified CI state, independently of other discussion or deliveries.
        return binding.ci_review_version
    head = binding.head
    try:
        reviews = _remediation_pr_rows(head, "reviews", token)
        comments = _remediation_pr_rows(head, "comments", token, issue=True)
        inline = _remediation_pr_rows(head, "comments", token)
        deliveries = _review_only_delivery_state(binding)
        base_tip = (
            binding.base_sha if _triage_owner(head, binding.recipient, binding.event_type) is not None
            else _remediation_base_tip(head.repo, binding.base_ref, token)
        )
        if base_tip is None:
            return None
        return hashlib.sha256(json.dumps((
            base_tip,
            remediation_review_version(remediation_blocking_reviews(reviews, binding.recipient)),
            sorted((row["id"], remediation_feedback_version(row)) for row in reviews),
            sorted((row["id"], row.get("updated_at")) for row in comments),
            sorted((row["id"], row.get("updated_at")) for row in inline),
            # A retained hint can name an older review generation. The live review
            # listing, not whether that hint matched, defines this presentation.
            binding.feedback_version,
            binding.derived_version if binding.event_type != "pr_changes_requested_stale" else None,
            binding.cleared_blocking_reviews,
            binding.handoff.version_digest if binding.handoff else None,
            deliveries,
        ), sort_keys=True).encode()).hexdigest()
    except (ForgeError, PRControlError, OSError, ValueError, TypeError, KeyError):
        return None  # Incomplete evidence cannot prove a repeat.


def _deferred_review_is_current(head: GithubPRHead, review_id: int, recipient: str, token: str) -> bool:
    """Whether a request for changes that waited is still its author's last word.

    A later approval does not change the row of the request itself.
    """
    reviews = _remediation_pr_rows(head, "reviews", token)
    return any(
        row["id"] == review_id and row.get("commit_id") == head.head_sha
        for row in remediation_blocking_reviews(reviews, recipient)
    )


def _reviewed_pr_base(home: Path, head: GithubPRHead, reviewed: str, review: dict) -> tuple[str, str] | None:
    """Use protected provider observations bracketing the submitted review."""
    from mimir.access_control import _valid_git_branch
    from .worklink.pr_ownership import PRControlError, protected_pr_lock

    at = _pr_timestamp(review.get("submitted_at"))
    if at is None:
        return None
    observations = []
    try:
        with protected_pr_lock(home, create=False) as files:
            history = _control_records(files, _HEAD_SAMPLES).get(f"{head.repo}#{head.number}", []) if files else []
        for raw in history:
            sample = _head_history_sample(raw)
            base = _pr_object(raw.get("review_base"))
            checked_at = base.get("checked_at") if base else sample.finished_at
            if type(checked_at) not in (int, float) or not sample.finished_at <= checked_at:
                return None
            observations.append((sample.started_at, checked_at, sample.head, base.get("ref"), base.get("sha")))
    except (PRControlError, OSError, ValueError, TypeError, KeyError):
        return None
    if any(start <= at <= end for start, end, *_ in observations):
        return None
    before = max((row for row in observations if row[1] < at), key=lambda row: row[1], default=None)
    after = min((row for row in observations if row[0] > at), key=lambda row: row[0], default=None)
    if before is None or after is None or before[2:] != after[2:] or before[2] != replace(head, head_sha=reviewed):
        return None
    ref, oid = before[3:]
    return (ref, oid) if _valid_git_branch(ref) and isinstance(oid, str) and _SHA.fullmatch(oid) else None


def _reviewed_diff_proof(
    home: Path, head: GithubPRHead, base_ref: str, base_sha: str, review: dict, token: str,
    reviewed_base: tuple[str, str] | None,
) -> tuple[str, tuple[str, str]]:
    """Prove that the PR still has the reviewed diff; also return the base at the time of the review.

    ``reviewed_base`` is that base as an earlier offer proved it. Its head
    samples can be gone by now.
    """
    reviewed = review.get("commit_id")
    if not isinstance(reviewed, str) or not _SHA.fullmatch(reviewed):
        raise PRRemediationDeferred("newest blocking review has no verified commit")
    reviewed_ref, reviewed_oid = _remediation_proof(
        _reviewed_pr_base(home, head, reviewed, review) or reviewed_base,
        "the original review base could not be verified",
    )
    if _remediation_base_tip(head.repo, base_ref, token) != base_sha:
        raise PRRemediationDeferred("the live PR diff base could not be verified")

    @lru_cache(maxsize=2)
    def compare(before: str, after: str) -> dict | None:
        result = _api_pr_read(f"repos/{head.repo}/compare/{before}...{after}", token)
        return result[1] if result and result[0] == 200 and isinstance(result[1], dict) else None

    @lru_cache(maxsize=4)
    def tree_at(oid: str) -> dict[str, tuple[str, str]] | None:
        return _remediation_commit_tree(head.repo, oid, token)

    original = _remediation_pr_diff(reviewed_oid, reviewed, compare, tree_at)
    current = _remediation_pr_diff(base_sha, head.head_sha, compare, tree_at)
    # A difference is meaningful only after both complete diffs are bound.
    _remediation_proof(original, "the reviewed PR diff could not be verified")
    _remediation_proof(current, "the live PR diff could not be verified")
    if original != current:
        raise _ChangedReviewedDiff("the published diff changed since the newest blocking review")
    # Equal diffs can survive a base rewrite; require the sampled tip in the live base's history.
    if _remediation_base_descends(head.repo, reviewed_oid, base_sha, token) is not True:
        raise PRRemediationDeferred("the original review base could not be verified")
    proof = hashlib.sha256(json.dumps((reviewed_ref, reviewed_oid, reviewed, original), sort_keys=True).encode()).hexdigest()
    return proof, (reviewed_ref, reviewed_oid)


def _observe_ci_generation(head: GithubPRHead, base_ref: str, token: str) -> _RemediationCIGeneration:
    """Binding and protected retry settlement share one inventory per fire."""
    from mimir.pollers import _github_fire_attestation

    fire = _github_fire_attestation.get()
    if fire is None:
        return _live_remediation_ci(head, token)
    key = (head, base_ref)
    if key not in fire.ci_generation_cache:
        try:
            fire.ci_generation_cache[key] = _live_remediation_ci(head, token)
        except ForgeError:
            fire.ci_generation_cache[key] = None
    return _remediation_proof(fire.ci_generation_cache[key], _CI_PROOF_UNAVAILABLE)


def _observe_ci_notice(
    head: GithubPRHead, base_ref: str, token: str, *, generation: _RemediationCIGeneration | None = None,
) -> _RemediationSource | RemediationCINotice | None:
    """Share the bound CI observation across copies of a notice in this fire."""
    from mimir.pollers import _github_fire_attestation

    fire = _github_fire_attestation.get()
    # Settlement is bound to an open PR at this head and base ref. Copies
    # from different base tips share that observation, not repair authority.
    key = (head, base_ref)
    cache = fire.ci_notice_cache if fire is not None else {}
    if key not in cache:
        try:
            cache[key] = _read_ci_notice(
                head, base_ref, token, generation or _observe_ci_generation(head, base_ref, token),
            )
        except ForgeError:
            cache[key] = RemediationCINotice.DEFERRED
            if fire is not None:
                fire.ci_generation_cache[key] = None
    return cache[key]


def _ci_failure_source(generation: _RemediationCIGeneration) -> _RemediationSource | None:
    failed = generation.failed
    if failed:
        # The producer's check listing may include superseded failures. Accept
        # its aggregate only if it matches the independently covered inventory,
        # and bind the delivery to the current failing jobs, not that aggregate.
        return _RemediationSource(
            remediation_check_version(failed), proof=generation.proof, ci_jobs=generation.failing_jobs,
            ci_listing_version=remediation_check_version(generation.listed_failures),
        )
    return None


def _read_ci_notice(
    head: GithubPRHead, base_ref: str, token: str, generation: _RemediationCIGeneration,
) -> _RemediationSource | RemediationCINotice | None:
    """Bind a repairable failure, classify a no-turn notice, or leave a failure review-only."""
    if (source := _ci_failure_source(generation)) is not None:
        return source
    conclusions = generation.conclusions
    if conclusions & _REMEDIATION_FAILURES:
        return None  # A failed run without jobs or an external failure is review-only.
    if not conclusions <= _PASSING_CI:
        return RemediationCINotice.DEFERRED  # Pending, cancelled, or stale evidence is not a pass.
    if not generation.listed_failures:
        return RemediationCINotice.DEFERRED  # The listing doesn't show a failure was superseded.

    # Close the check observation too: a new external check or a rerun can
    # appear while we are reading the workflow inventory. The base tip can
    # move; the observation must still apply to the same open PR head.
    _require_unchanged_ci_checks(head, generation, token)
    latest, latest_ref, _, pr = _read_dispatch_target(head, token)
    if (latest, latest_ref, pr["state"]) != (head, base_ref, "open"):
        raise PRRemediationDeferred("the live PR target could not be bound")
    return RemediationCINotice.RESOLVED


def _ci_replacement_notice(head: GithubPRHead, item: dict, generation: _RemediationCIGeneration) -> str | None:
    """Find the exact successor notice for a fully superseded, verified failure set."""
    listed = generation.listed_failures
    current_ids = {row["id"] for row in generation.failed}
    if not current_ids:
        return None
    hinted = item.get("source_version")
    ids = item.get("ci_check_ids")
    if ids is None:
        # Older retained hints did not keep the IDs. Recover an exact match
        # from chronological prefixes of the historical failures.
        ordered = sorted(
            (row for row in listed if row["id"] not in current_ids),
            key=lambda row: (_pr_timestamp(row["completed_at"]), row["id"]),
        )
        rows = next((ordered[:end] for end in range(1, len(ordered) + 1)
                     if remediation_check_version(ordered[:end]) == hinted), [])
    elif isinstance(ids, list) and 0 < len(ids) <= len(listed) and all(_positive_id(i) for i in ids):
        ids = set(ids)
        rows = [row for row in listed if row["id"] in ids]
        if len(rows) != len(ids):
            return None
    else:
        return None
    original_key = remediation_ci_delivery_key(head.repo, head.number, head.head_sha, rows)
    if not rows or remediation_check_version(rows) != hinted or item.get("delivery_key") != f"{original_key}:{hinted}":
        return None
    successors = _ci_job_successors(
        generation, tuple(generation.jobs[row["id"]].version for row in rows), distinct=False,
    )
    if not successors or any(job.check_id not in current_ids for job in successors):
        return None
    return (f"{remediation_ci_delivery_key(head.repo, head.number, head.head_sha, listed)}:"
            f"{remediation_check_version(listed)}")


def _derived_remediation_source(
    home: Path, kind: str, head: GithubPRHead, base_ref: str, base_sha: str, recipient: str,
    pr: dict, token: str, client: ForgeClient, *, review_hint: str | None = None,
    reviewed_base: tuple[str, str] | None = None,
) -> _RemediationSource:
    from mimir.pollers import _github_author_is_trusted
    from .repository import RepositoryInventory

    trusted_reviews = []
    for row in _remediation_pr_rows(head, "reviews", token):
        actor = _handoff_login(_pr_object(row.get("user")).get("login"))
        review_state = row.get("state")
        if not actor or review_state not in ("CHANGES_REQUESTED", "APPROVED", "DISMISSED", "COMMENTED", "PENDING"):
            raise PRRemediationDeferred("incomplete PR review identity")
        if actor == recipient.casefold() or review_state in ("COMMENTED", "PENDING"):
            continue
        _remediation_proof(_feedback_version_proof("pr_review", row), "incomplete PR review version")
        verdict = _github_author_is_trusted(head.repo, actor, token)
        if verdict is None:
            raise PRRemediationDeferred("reviewer trust unavailable")
        if verdict is True:
            trusted_reviews.append(row)
    blocking = remediation_blocking_reviews(trusted_reviews, recipient)
    if kind == "pr_changes_requested_stale":
        if not blocking:
            raise _ClearedBlockingReviews("no current, trusted request for changes on this head")
        version = remediation_review_version(blocking)
        if review_hint is not None and review_hint != version:
            raise PRRemediationDeferred("the hinted review generation could not be verified")
        proof, reviewed_base = _reviewed_diff_proof(
            home, head, base_ref, base_sha, blocking[0], token, reviewed_base,
        )
        return _RemediationSource(version, tuple(blocking), proof, reviewed_base=reviewed_base)
    if blocking:
        raise _StaleRemediationSource("mergeability repair is no longer eligible")
    try:
        queued = client.is_pull_request_queued(head.repo, head.number, expected_head=head.head_sha)
    except ForgeError as exc:
        raise PRRemediationDeferred("the PR's merge-queue state could not be verified") from exc
    if _remediation_proof(queued, "the PR's merge-queue state could not be verified"):
        raise _StaleRemediationSource("mergeability repair is no longer eligible")
    mergeable = _dispatch_mergeability(kind, pr)
    comparison = _api_pr_read(f"repos/{head.repo}/compare/{base_sha}...{head.head_sha}", token)
    behind = _pr_object(comparison[1]).get("behind_by") if comparison and comparison[0] == 200 else None
    if type(behind) is not int or behind < 0:
        raise PRRemediationDeferred("current base drift could not be verified")
    update = "conflict"
    if kind == "pr_mergeability_rebase":
        if not mergeable or behind == 0:
            raise _StaleRemediationSource("no eligible base drift")
        record = RepositoryInventory.load(home / "repositories.yaml").repository(head.repo)
        update = record.base_update if record else "required"
        if update != "always":
            try:
                required = client.requires_up_to_date_branch(head.repo, base_ref, expected_tip=base_sha)
            except ForgeError as exc:
                raise PRRemediationDeferred("the branch update requirement could not be verified") from exc
            if not _remediation_proof(required, "the branch update requirement could not be verified"):
                raise _StaleRemediationSource("base update no longer required")
    elif mergeable:
        raise _StaleRemediationSource("the reviewed head no longer conflicts")
    return _RemediationSource(remediation_mergeability_version(mergeable, behind, update))


def _feedback_head_bound(home: Path, live: GithubPRHeadSample, at: float, source: str) -> bool | None:
    from .worklink.pr_ownership import protected_pr_lock

    head = live.head
    with protected_pr_lock(home, create=False) as files:
        retained = _control_records(files, _REMEDIATION_SOURCES).get(source) if files else None
        if retained is not None and retained["expires"] > _clock.time():
            return retained["head"] == asdict(head)
        history = [] if files is None else _control_records(files, _HEAD_SAMPLES).get(f"{head.repo}#{head.number}", [])
    samples = list(map(_head_history_sample, history))
    before = max((sample for sample in samples if sample.finished_at < at),
                 key=lambda sample: sample.finished_at, default=None)
    if (before is not None and before.head != head
            or any(sample.finished_at >= at and sample.head != head for sample in samples)):
        return False
    if before is None or not at < live.started_at or any(s.started_at <= at <= s.finished_at for s in samples):
        return None
    return True


def _bind_feedback_retry(binding: GithubPRReviewBinding, token: str) -> GithubPRReviewBinding:
    from .worklink.pr_ownership import protected_pr_lock

    # The poller payload is only a hint. Only a protected offer for this
    # delivery may supply an earlier ancestry anchor.
    with protected_pr_lock(Path(binding.home), create=False) as files:
        record = _control_records(files, _REMEDIATION_DELIVERIES).get(_triage_source(binding)) if files else None
    if record is None or record["delivery"] != binding.delivery_id or record["expires"] <= _clock.time():
        return binding
    item = record["item"]
    try:
        _, _, descends = _observed_feedback_target(binding.head, item["base_ref"], item["base_sha"], token)
    except ForgeError:
        descends = None
    if descends is not True:
        return replace(binding, candidate_id=None)
    return replace(binding, base_sha=item["base_sha"])


def bind_remediation_review(
    home: Path, repos: str, token: str, login: str, item: dict, author: str | None,
    retrying_new_base: bool = False, retry_source: str | None = None, *, raise_unverified_base: bool = False,
) -> tuple[GithubPRReviewBinding, str] | RemediationCINotice | ReplacedCINotice | None:
    """Bind already-attested feedback to a live PR or return a no-turn CI disposition."""
    from mimir.pollers import _github_author_is_trusted, github_feedback_locator
    from .policy import pr_remediation_repo_target
    from .worklink.pr_ownership import PRControlError, pr_remediation_has_no_live_owner, protected_pr_lock

    repo, kind = item.get("repo"), item["event_type"]
    recipient = _handoff_login(login)
    target = github_feedback_locator(item)
    if not token or not recipient or target is None or not isinstance(repo, str) or target[0] != repo.lower():
        return None
    repo, number = target
    if repo not in _remediation_repos(repos) or item.get("number", number) != number:
        return None
    observed = _read_live_remediation_pr(repo, number, token)
    if observed is None:
        return None
    live, pr = observed
    head = live.head
    base = _remediation_pr_base(pr, repo)
    if base is None:
        return None
    base_ref, base_sha = base
    if (head.head_sha != item.get("head_sha", head.head_sha)
            or head.head_ref != item.get("head_ref", head.head_ref)
            or head.head_repo != str(item.get("head_repo", head.head_repo)).lower()
            or (kind not in GITHUB_PR_FEEDBACK_TYPES and base_ref != item.get("base_ref"))):
        return None
    owned = _triage_owner(head, recipient, kind) is not None
    actor = _handoff_login(author)
    proof = None
    ordinary_author = owned
    feedback_fields = {}
    feedback_text = ""
    actionable = True
    complete = False
    offered = {}
    if retry_source is not None:
        with protected_pr_lock(home, create=False) as files:
            offered = _control_records(files, _REMEDIATION_DELIVERIES).get(retry_source, {}) if files else {}
    checkout_deferred = item.get("checkout_deferred_review") is not None
    if kind in GITHUB_PR_FEEDBACK_TYPES:
        if not actor or actor == recipient:
            return None
        retained_at = offered.get("pressure_feedback_at")
        feedback = _feedback_record(head, item, actor, token, retained_at=retained_at)
        if feedback is None:
            return None
        raw, at = feedback
        version = _feedback_version_proof(kind, raw, token=token)
        commit = raw.get("commit_id")
        head_bound = None
        if version is not None:
            if commit is not None:
                head_bound = commit == head.head_sha
            elif retained_at is not None:
                # The head samples can be gone after a long time under pressure.
                head_bound = offered["item"]["head_sha"] == head.head_sha
            else:
                head_bound = _feedback_head_bound(home, live, at, _source_key(head, kind, raw["id"], version))
        matched = version is not None and item.get("source_version", version) == version
        actionable = matched and head_bound is True
        if actionable and (checkout_deferred or retained_at and raw.get("state") == "CHANGES_REQUESTED"):
            try:
                actionable = _deferred_review_is_current(head, raw["id"], recipient, token)
            except PRRemediationDeferred:
                actionable = False  # Incomplete listing; keep the durable retry pending.
        # An unmatched writable digest could describe an incomplete listing,
        # not a proven previous version. It cannot acknowledge the hint.
        complete = matched and head_bound is False
        state = raw.get("state") if kind == "pr_review" else None
        body = raw.get("body")
        if body is None and (state in ("APPROVED", "DISMISSED")
                             or (state == "CHANGES_REQUESTED" and raw.get("commit_id") == head.head_sha)):
            body = ""
        if not isinstance(body, str):
            return None
        location = ""
        if kind == "pr_review_comment" and isinstance(raw.get("path"), str) and raw["path"]:
            location = " on " + json.dumps(raw["path"][:4096], ensure_ascii=True)
            line, side = raw.get("line"), raw.get("side")
            if type(line) is int and 0 < line <= 2**31 - 1:
                location += f", line {line}"
                if side in ("LEFT", "RIGHT"):
                    location += f" ({side.lower()} side)"
        feedback_text = (
            f"\nGitHub {'review ' + state if state else 'feedback'} from @{actor}{location} (quoted): "
            + json.dumps(body[:2048], ensure_ascii=True)
        )
        if state == "CHANGES_REQUESTED" and not body:
            feedback_text += " No summary was provided; inspect the inline comments."
        if head_bound is not True:
            feedback_text += " This feedback is not bound to the current head for remediation."
        feedback_fields = {
            "feedback_id": raw["id"], "feedback_at": at,
            "feedback_state": state, "feedback_url": raw["html_url"],
            "feedback_version": version,
        }
        ordinary_author = owned or _github_author_is_trusted(repo, head.pr_author, token) is True
        if head_bound is False and not ordinary_author:
            return None
        if not owned:
            try:
                proof = _find_verified_handoff(home, live, pr, kind, *feedback, recipient, token)
            except (PRControlError, OSError, ValueError, TypeError, KeyError):
                log.warning("Could not verify PR handoff for %s#%s", repo, number)
            if not ordinary_author and proof is None:
                return None
    elif not owned:
        return None
    else:
        actor = recipient
    if owned:
        tip = _remediation_base_tip(repo, base_ref, token)
        if tip is None:
            if raise_unverified_base:
                raise _UnverifiedRemediationBase("the current PR base tip could not be verified")
            return None
        base_sha = tip
    hinted_base = item.get("base_sha")
    if kind not in GITHUB_PR_FEEDBACK_TYPES and hinted_base != base_sha:
        if kind != "pr_ci_failure" or not isinstance(hinted_base, str) or not _SHA.fullmatch(hinted_base):
            return None
    expiry = int(min(
        offered.get("expires") or feedback_fields.get("feedback_at", _clock.time()) + _HANDOFF_LIFETIME,
        proof.expires_at if proof else float("inf"),
    ))
    derived = None
    source_stale = False
    cleared_reviews = False
    mergeable = None
    ci_review_version = ci_replacement_key = None
    if kind not in GITHUB_PR_FEEDBACK_TYPES:
        try:
            mergeable = _dispatch_mergeability(kind, pr)
            if kind == "pr_ci_failure":
                generation = _observe_ci_generation(head, base_ref, token)
                ci_notice = (
                    _ci_failure_source(generation) if retry_source is not None
                    else _observe_ci_notice(head, base_ref, token, generation=generation)
                )
                if isinstance(ci_notice, RemediationCINotice):
                    return ci_notice
                if retry_source is not None and ci_notice is None:
                    return RemediationCINotice.DEFERRED  # The retry can only settle or re-offer a protected key.
                derived = ci_notice
            else:
                derived = _derived_remediation_source(
                    home, kind, head, base_ref, base_sha, login, pr, token, _client_for_repository(repo),
                    review_hint=item.get("source_version", ""), reviewed_base=offered.get("reviewed_base"),
                )
        except _StaleRemediationSource as exc:
            actionable = False
            source_stale = isinstance(exc, _ChangedReviewedDiff)
            cleared_reviews = isinstance(exc, _ClearedBlockingReviews)
            complete = source_stale or cleared_reviews
        except ForgeError:
            if kind == "pr_ci_failure":
                return RemediationCINotice.DEFERRED
            actionable = False
        else:
            hinted = item.get("source_version")
            actionable = derived is not None and (
                hinted == derived.version
                or kind == "pr_ci_failure" and hinted == derived.ci_listing_version
                or retrying_new_base and kind in _MERGEABILITY_KINDS
            )
            if kind == "pr_ci_failure":
                if not actionable:
                    if retry_source is not None:
                        return RemediationCINotice.DEFERRED
                    ci_review_version = generation.review_version
                    ci_replacement_key = _ci_replacement_notice(head, item, generation)
                    derived = None
                if hinted_base != base_sha:
                    actionable = False
                    if ci_replacement_key is None:
                        return None  # A prior base can be acknowledged, but cannot authorize a turn.
    if actionable or complete or ci_replacement_key is not None:
        try:
            latest, latest_ref, latest_sha, closing = _observed_dispatch_target(head, token, read_base_tip=owned)
            if ((latest, latest_ref, latest_sha, closing["state"]) != (head, base_ref, base_sha, "open")
                    or _dispatch_mergeability(kind, closing) != mergeable):
                raise PRRemediationDeferred("the live PR target could not be bound")
        except PRRemediationDeferred:
            if kind == "pr_ci_failure":
                return RemediationCINotice.DEFERRED
            actionable = complete = source_stale = cleared_reviews = False
            derived = None
    if ci_replacement_key is not None and hinted_base != base_sha:
        return ReplacedCINotice(ci_replacement_key, None)
    derived_version, source_proof = (derived.version, derived.proof) if derived else (None, None)
    source_version = feedback_fields.get("feedback_version") or (base_sha.lower(), derived_version, source_proof)
    delivery_id = hashlib.sha256(json.dumps(
        (repo, number, head.head_sha, kind, feedback_fields.get("feedback_id"), source_version),
    ).encode()).hexdigest()
    configured = pr_remediation_repo_target(repo)
    candidate_id = uuid4().hex if actionable and configured is True else None
    binding = GithubPRReviewBinding(
        kind, head, base_ref, base_sha.lower(), login, actor, str(home), proof,
        candidate_id=candidate_id, delivery_id=delivery_id, expires_at=expiry,
        derived_version=derived_version, ordinary_author=ordinary_author,
        discovery_complete=complete or actionable and configured is False, source_proof=source_proof,
        reviewed_base=derived.reviewed_base if derived else None,
        ci_jobs=derived.ci_jobs if derived else (), source_stale=source_stale,
        ci_review_version=ci_review_version,
        checkout_deferred=checkout_deferred, cleared_blocking_reviews=cleared_reviews, **feedback_fields,
    )
    if binding.candidate_id is not None and kind in GITHUB_PR_FEEDBACK_TYPES:
        binding = _bind_feedback_retry(binding, token)
    goal = {
        "pr_ci_failure": "Inspect the current failing checks and report whether they concern this PR.",
        "pr_changes_requested_stale": "Check whether the current reviews still need a reply.",
        "pr_mergeability_rebase": "Inspect and report base drift at the bound head.",
        "pr_mergeability_conflicting": "Inspect and report the conflict or ask for clarification.",
    }.get(kind, "Read the current feedback and answer, ask for clarification, or report what needs to change.")
    if cleared_reviews:
        goal = "The current reviews no longer contain a trusted request for changes. Check whether any reply is needed."
    limitation = (
        " Current source evidence could not be verified; defer remediation and report that limitation."
        if not actionable and not complete else ""
    )
    owner_guidance = ""
    if binding.candidate_id is not None:
        try:
            no_owner = pr_remediation_has_no_live_owner(
                home, repo, number, head_repo=head.head_repo, head_ref=f"refs/heads/{head.head_ref}",
            )
        except (OSError, ValueError, PRControlError):
            pass  # This optional snapshot does not affect candidate authority.
        else:
            if no_owner:
                owner_guidance = (
                    ' No live Worklink job owns this PR; use decision "code_change" '
                    "if settling a candidate that needs code changes."
                )
    ci_guidance = ""
    if kind in GITHUB_PR_FEEDBACK_TYPES and head.pr_author.casefold() != recipient:
        # A review from this turn settles the head. Without the marker nothing
        # asks for the verdict once CI completes.
        ci_guidance = ci_pending_review_guidance(
            ci_pending_review_marker(repo, number, head.head_sha, recipient)
        ) + (
            " If your latest review of this head is COMMENTED and you now have a finding or a "
            "question, submit a new review without that line. If that review lacks the line, all "
            "your findings and questions on this head are settled, and CI alone prevents approval, "
            "submit a new review with it. A reply alone neither stops nor starts the approval."
        )
    result = binding, (
        f"Review-only triage for {repo}#{number} at {head.head_sha}. "
        f"Start with `repo_checkout` before scoped PR reads. {goal} "
        f"Leave edits and publication to Worklink.{limitation}{owner_guidance}{ci_guidance}{feedback_text}"
    )
    return ReplacedCINotice(ci_replacement_key, result) if ci_replacement_key is not None else result


_REBIND_IDENTITY = {
    "pr_author": "pr_author_changed", "head_repo": "head_repository_changed", "head_ref": "head_ref_changed",
}


def rebind_remediation_review(
    binding: GithubPRReviewBinding, repos: str, token: str,
) -> tuple[GithubPRReviewBinding, str] | str | None:
    """Follow a PR head that moved after the event was queued, through the checks of a new event.

    Returns the new binding with its presentation, or the reason to drop the
    event. ``None`` keeps the event unchanged: the head did not move, or GitHub
    did not answer one of the checks, and a moved head is then refused at
    checkout. The reads may wait for GitHub, so call this off the event loop
    and without a lock.
    """
    from mimir.pollers import _github_author_is_trusted, _github_framework_trigger_is_trusted

    head, kind, recipient = binding.head, binding.event_type, binding.recipient
    with github_check(None, head.repo, head.number, wait=True) as check:
        try:
            live, _, _, pr = _read_dispatch_target(head, token)
        except ForgeError:
            return None
        if pr["state"] != "open":
            return "pr_closed"
        for field, reason in _REBIND_IDENTITY.items():
            if getattr(live, field) != getattr(head, field):
                return reason
        if live == head:
            return None
        hints = _offer_hints(replace(binding, head=live))
        if binding.feedback_id is None:
            checks = [("not_confirmed_at_current_head", _github_framework_trigger_is_trusted(
                live.repo, hints, token, recipient, True,  # The base may have moved as well.
            ))]
        else:
            del hints["source_version"]  # Present the feedback as it reads now.
            checks = [("feedback_author_not_trusted", _github_author_is_trusted(live.repo, binding.actor, token))]
            if _triage_owner(live, recipient, kind) is None:
                checks.append(("pr_author_not_trusted", _github_author_is_trusted(live.repo, live.pr_author, token)))
        for reason, trusted in checks:
            if trusted is not True:
                return reason if trusted is False else None
        del hints["head_sha"]  # Bind to whichever head is live when the binding reads the PR.
        try:
            bound = bind_remediation_review(
                Path(binding.home), repos, token, recipient, hints, binding.actor,
                True, raise_unverified_base=True,  # A push can change the drift, so the old version proves nothing.
            )
        except _UnverifiedRemediationBase:
            return None
        if bound is None:
            reason = "refused_at_current_head"
        elif isinstance(bound, (RemediationCINotice, ReplacedCINotice)):
            reason = "not_confirmed_at_current_head"
        elif replace(bound[0].head, head_sha=head.head_sha) != head:
            return "refused_at_current_head"
        elif binding.feedback_id is None and bound[0].derived_version is None:
            reason = "not_confirmed_at_current_head"
        else:
            # The offer was made for the old head. A new event has to make a new one.
            rebound = replace(bound[0], candidate_id=None)
            if binding.feedback_id is not None:  # Whether the poller sends it again was decided for this event.
                rebound = replace(rebound, discovery_complete=(
                    binding.discovery_complete or binding.delivery_transport is not None))
            return rebound, bound[1]
        # These two can also mean that a read behind them went unanswered.
        return None if check.marks else reason


def _confirm_dispatch_target(binding: GithubPRReviewBinding, token: str) -> tuple[dict, str]:
    """Return the live base tip. A repair follows a moved base, never a rewritten one."""
    pr, sha, descends = _observed_feedback_target(binding.head, binding.base_ref, binding.base_sha, token)
    if descends is not True:
        raise _UnverifiedRemediationBase("the live PR base is not a verified descendant of the offered base")
    return pr, sha


def _same_derived_source(
    kind: str, current: _RemediationSource, version: str | None, proof: str | None, *, base_moved: bool,
) -> bool:
    # Drift from the base is part of the version of a mergeability source only.
    return current.proof == proof and (current.version == version or base_moved and kind in _MERGEABILITY_KINDS)


def _dispatch_mergeability(kind: str, pr: dict) -> bool | None:
    if kind in _MERGEABILITY_KINDS and pr["state"] == "open":
        value = pr.get("mergeable")
        return _remediation_proof(value if type(value) is bool else None, "mergeability unavailable")
    return None


def _dispatch_feedback(
    head: GithubPRHead, item: dict, actor: str, expected: str | None, token: str,
    *, retained_at: float | None = None,
) -> dict:
    from mimir.pollers import _github_author_is_trusted

    _remediation_proof(expected, "the bound feedback version is unavailable")
    raw, _ = _remediation_proof(
        _feedback_record(head, item, actor, token, retained_at=retained_at),
        "the original feedback version could not be verified",
    )
    version = _remediation_proof(
        _feedback_version_proof(item["event_type"], raw, token=token),
        "the original feedback version could not be verified",
    )
    trusted = _remediation_proof(
        _github_author_is_trusted(head.repo, actor, token), "feedback author trust could not be verified",
    )
    if version != expected or raw.get("commit_id") not in (None, head.head_sha) or not trusted:
        raise _StaleRemediationSource("the original feedback or its author is no longer eligible")
    return raw


def _dispatch_live_review(
    context: AuthContext, state: RepoReviewState, client: ForgeClient, *, reason: str | None = None,
    before_close: Callable[[], None] | None = None,
) -> tuple[str | None, list[tuple[str, dict]], str]:
    """Recheck authority, source version and both branch identities on use.

    A base that cannot be verified returns the turn's attempt, once per turn.
    The turn may still settle the delivery after the base can be read again.
    """
    try:
        for _ in range(3):
            basis, sources, checked, base_oid = _observed_dispatch_review(context, state, client, reason, before_close)
            if checked == base_oid:
                return basis, sources, base_oid
        raise _UnverifiedRemediationBase("the PR base tip kept moving during verification")
    except _UnverifiedRemediationBase:
        from .worklink.pr_ownership import PRControlError

        try:
            refund_remediation_base_attempt(state.dispatch_binding)
        except (PRControlError, OSError, ValueError) as exc:
            # The attempt stays charged. The turn still learns why it was refused.
            log.warning("PR remediation attempt could not be returned: %s", type(exc).__name__)
        raise


def _observed_dispatch_review(
    context: AuthContext, state: RepoReviewState, client: ForgeClient, reason: str | None,
    before_close: Callable[[], None] | None,
) -> tuple[str | None, list[tuple[str, dict]], str, str]:
    """Return the base that the source was checked against and the closing one."""
    binding, scope = state.dispatch_binding, state.action_scope
    if binding is None or not binding.expires_at or binding.expires_at <= _clock.time():
        raise _StaleRemediationSource(_FRESH_HANDOFF)
    token = getattr(client, "_token", os.environ.get("GITHUB_TOKEN", ""))
    owner = _triage_owner(binding.head, binding.recipient, binding.event_type)
    owned = owner is not None
    basis = owner or (binding.handoff.kind if binding.handoff else None)
    pr, base_sha = _confirm_dispatch_target(binding, token)
    mergeable = _dispatch_mergeability(binding.event_type, pr)
    sources = []
    stale = None
    try:
        if binding.feedback_id is not None:
            raw = _dispatch_feedback(binding.head, {
                "event_type": binding.event_type, "url": binding.feedback_url,
            }, binding.actor, binding.feedback_version, token, retained_at=binding.feedback_at)
            if (
                binding.checkout_deferred
                or raw.get("state") == "CHANGES_REQUESTED" and _remediation_was_parked(binding)
            ) and not _deferred_review_is_current(binding.head, binding.feedback_id, binding.recipient, token):
                raise _StaleRemediationSource("the deferred changes-requested review is no longer current")
            sources.append((binding.event_type, raw))
        elif not owned:
            raise _StaleRemediationSource(_FRESH_HANDOFF)
        elif binding.event_type == "pr_ci_failure":
            _require_current_ci(
                _live_remediation_ci(binding.head, token), binding.source_proof, binding.ci_jobs,
                green=reason == "green_rerun",
            )
        else:
            current = _derived_remediation_source(
                Path(binding.home), binding.event_type, binding.head, binding.base_ref,
                base_sha, binding.recipient, pr, token, client, reviewed_base=binding.reviewed_base,
            )
            if not _same_derived_source(
                binding.event_type, current, binding.derived_version, binding.source_proof,
                base_moved=base_sha != binding.base_sha,
            ):
                raise _StaleRemediationSource("the scoped feedback generation changed")
            sources.extend(("pr_review", row) for row in current.reviews[:1] if row.get("commit_id") != binding.head.head_sha)
            sources.extend(("pr_review", row) for row in current.reviews if row.get("commit_id") == binding.head.head_sha)
        if before_close is not None:
            before_close()
    except _StaleRemediationSource as exc:
        stale = exc
    trusted = _remediation_proof(pr_trust_verdict(context, scope, client), "current PR trust could not be verified")
    if binding.handoff is not None and scope.pr_handoff is None:
        trusted = _remediation_proof(
            _live_handoff(scope, token, proof=binding.handoff), "current handoff could not be verified",
        ) and trusted
    latest, base_oid = _confirm_dispatch_target(binding, token)
    if not trusted:
        raise _StaleRemediationSource(_FRESH_HANDOFF)
    if _dispatch_mergeability(binding.event_type, latest) != mergeable:
        raise _StaleRemediationSource("mergeability changed during triage")
    if stale is not None:
        raise stale
    if binding.expires_at <= _clock.time():
        raise _StaleRemediationSource(_FRESH_HANDOFF)
    return basis, sources, base_sha, base_oid


def _remediation_reviews(
    binding: GithubPRReviewBinding, sources: list[tuple[str, dict]], token: str,
) -> tuple[tuple[PRRemediationReview, ...], tuple[PRRemediationFeedback, ...]]:
    from mimir.pollers import _github_author_is_trusted
    from .worklink.compute import PRRemediationFeedback, PRRemediationReview

    review_ids = {raw["id"] for kind, raw in sources if kind == "pr_review"}
    if review_ids:
        for raw in _remediation_pr_rows(binding.head, "comments", token):
            actor = _handoff_login(_pr_object(raw.get("user")).get("login"))
            if (raw.get("pull_request_review_id") in review_ids and actor
                    and raw.get("commit_id") == binding.head.head_sha
                    and _comment_belongs(binding.head, "pr_review_comment", raw)
                    and _github_author_is_trusted(binding.head.repo, actor, token) is True):
                sources.append(("pr_review_comment", raw))
    excerpts = []
    feedback = []
    for kind, raw in sources:
        body = raw.get("body")
        has_text = None
        if isinstance(body, str):
            has_text = bool(body.strip())
        elif "body" in raw and body is None:
            has_text = False
        if has_text and len(excerpts) < 8:
            text, truncated = _bounded_remediation_excerpt(body)
            if text.strip():
                excerpts.append(PRRemediationReview(kind, raw["id"], text, truncated))
        # Keep blocking-review evidence even when there is no excerpt.
        change_request = kind == "pr_review" and raw.get("state") == "CHANGES_REQUESTED"
        reviewed_head = raw.get("original_commit_id") if kind == "pr_review_comment" else None
        if not isinstance(reviewed_head, str) or not _SHA.fullmatch(reviewed_head):
            reviewed_head = raw.get("commit_id")
        feedback.append(PRRemediationFeedback(
            kind, raw["id"], _remediation_settlement_version(kind, raw),
            changes_requested_at=raw.get("commit_id") if change_request else None,
            has_text=has_text,
            reviewed_head=reviewed_head.lower() if isinstance(reviewed_head, str) and _SHA.fullmatch(reviewed_head) else None,
        ))
    return tuple(excerpts), tuple(feedback)


_ACTIONS_TIME = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ")
_PYTEST_SECTION = re.compile(r"^=+ (?P<name>.+) =+$")
_PYTEST_FAILED = re.compile(
    r"FAILED (?P<node>(?P<path>[\w./-]+)::[\w.:-]+(?:\[[^\r\n]*?\])?)(?: - .*)?"
)
_PYTEST_COUNTS = re.compile(
    r"(?:=+ )?(?P<counts>\d+ \w+(?:, \d+ \w+)*) in \d+(?:\.\d+)?s(?: \([\d:]+\))?(?: =+)?"
)
_PYTEST_FRAME = re.compile(r"(?P<path>\S.*?\.[\w-]+):[1-9]\d*:(?: (?P<location>in \S+|[A-Za-z_]\w*))?")
_PYTEST_MISSING_INPUT = re.compile(
    r"E +FileNotFoundError: \[Errno 2\] No such file or directory: '(?P<path>[\w./-]+)'"
)
_PYTEST_OMISSION = re.compile(r"\[omitted \d+ bytes\]|\[truncated\]|\.\.\.Full output truncated")


def _remediation_trace_path(path: str) -> bool:
    return (re.fullmatch(r"[\w./-]+", path) is not None and len(path.encode("utf-8")) <= 1024
            and not path.startswith("-") and not {"", ".", ".."}.intersection(path.split("/")))


def _remediation_test_failure(log: str) -> PRRemediationFailure | None:
    """Read one complete pytest summary and its own structured traceback, not prose."""
    from .worklink.compute import PRRemediationFailure

    lines = [_ACTIONS_TIME.sub("", line, count=1).rstrip() for line in log.splitlines()]
    if any(_PYTEST_OMISSION.search(line) or "\ufffd" in line for line in lines):
        return None
    sections = [(i, match["name"]) for i, line in enumerate(lines) if (match := _PYTEST_SECTION.fullmatch(line))]
    summaries = [i for i, name in sections if name == "short test summary info"]
    if len(summaries) != 1:
        return None
    summary = summaries[0]
    failed = []
    for line in lines[summary + 1:]:
        if counts := _PYTEST_COUNTS.fullmatch(line):
            if "1 failed" not in counts["counts"].split(", ") or re.search(r"\b\d+ errors?\b", counts["counts"]):
                return None
            break
        if match := _PYTEST_FAILED.fullmatch(line):
            failed.append(match)
        elif not re.fullmatch(r"(?:SKIPPED|XFAIL|XPASS) .+", line):
            return None
    else:
        return None  # The excerpt did not retain the end of the summary.
    if len(failed) != 1:
        return None
    test = failed[0]
    modules: set[str] = set()
    inputs: set[str] = set()
    traceback_complete = False
    supporting_paths_complete = False
    failures = [i for i, name in sections if name == "FAILURES" and i < summary]
    if len(failures) == 1:
        start = failures[0]
        end = next((i for i, _ in sections if i > start), summary)
        trace = lines[start + 1:end]
        captured = next((i for i, line in enumerate(trace) if re.fullmatch(r"-+ Captured .+ -+", line)), len(trace))
        trace = trace[:captured]
        headers = [(i, m[1]) for i, line in enumerate(trace) if (m := re.fullmatch(r"_+ (.+) _+", line))]
        test_name = test["node"].split("[", 1)[0].split("::")[-1]
        if len(headers) == 1 and headers[0][1].split("[", 1)[0].rsplit(".", 1)[-1] == test_name:
            trace = trace[headers[0][0] + 1:]
            if any(line.strip() in {"...", "…"} for line in trace):
                return None
            frames = [match for line in trace if (match := _PYTEST_FRAME.fullmatch(line))]
            if frames and frames[0]["path"] == test["path"]:
                frame_paths = {frame["path"] for frame in frames if frame["path"] != test["path"]}
                modules = {path for path in frame_paths if path.endswith(".py") and _remediation_trace_path(path)}
                # Short tracebacks end with the exception; long tracebacks
                # append its source location after the exception line.
                tail = [line for line in trace if line.strip()]
                footer = _PYTEST_FRAME.fullmatch(tail[-1])
                location = frames[-1]["location"] or ""
                if footer and location and not location.startswith("in "):
                    tail.pop()
                terminal = tail[-1] if tail else ""
                traceback_complete = re.match(r"E +\S", terminal) is not None
                supporting_paths_complete = traceback_complete and frame_paths == modules
                missing_inputs = [line for line in trace if re.match(r"E +FileNotFoundError:", line)]
                if missing_inputs:
                    match = _PYTEST_MISSING_INPUT.fullmatch(terminal)
                    if (missing_inputs == [terminal] and match and _remediation_trace_path(match["path"])
                            and (location.startswith("in ") or footer and location == "FileNotFoundError")):
                        inputs.add(match["path"])
                    else:
                        supporting_paths_complete = False
    if not traceback_complete or len(modules) > 64:
        return None
    try:
        facts = (tuple(sorted(modules)), tuple(sorted(inputs)))
        version = hashlib.sha256(json.dumps((test["node"], *facts)).encode()).hexdigest()
        return PRRemediationFailure(test["path"], *facts, version, supporting_paths_complete)
    except ValueError:
        return None


def remediation_ci_failures(
    ci: tuple[PRRemediationCI, ...], failing_test: str, imported_modules: tuple[str, ...], inputs: tuple[str, ...],
) -> Iterator[tuple[tuple[int, int, int], PRRemediationFailure]]:
    for item in ci:
        if item.availability != "available" or len(item.failure_diagnostics) != 1:
            continue
        failure = item.failure_diagnostics[0]
        if (failure.supporting_paths_complete and failure.test_path == failing_test
                and set(imported_modules).issubset(failure.imported_modules)
                and set(inputs).issubset(failure.inputs)):
            yield (item.check_id, item.run_id, item.job_id), failure


def remediation_ci_job(
    ci: tuple[PRRemediationCI, ...], limit: PRRemediationCILimit,
) -> tuple[tuple[int, int, int], str | None] | None:
    """Read the exact job bound to the edit limit, or select one for an override."""
    if limit.override is not None:
        matches = [((item.check_id, item.run_id, item.job_id), None) for item in ci
                   if item.availability != "unavailable"]
    else:
        matches = [(job, failure.version) for job, failure in remediation_ci_failures(
            ci, limit.failing_test, limit.imported_modules, limit.inputs,
        )]
    if limit.failure_job is not None:
        matches = [match for match in matches if match[0] == limit.failure_job]
    return min(matches) if matches else None


def _pr_remediation_receipt_proofs(home: Path, order: PRRemediationOrder, token: str) -> RepairReceiptProofs:
    from .worklink.pr_ownership import prove_repair_receipts, read_pr_ledger

    if not order.feedback:
        return frozenset()
    snapshot = read_pr_ledger(home)
    if order.order_id in snapshot["deliveries"]:
        return frozenset()
    return prove_repair_receipts(
        snapshot, order.repo_slug, order.pr_number, order.head_oid, (asdict(order),),
        is_ancestor=lambda older, newer: _remediation_base_descends(order.repo_slug, older, newer, token),
    )


def prepare_pr_remediation_delivery(
    context: AuthContext, state: RepoReviewState, *, requested_changes: str | None,
    code_change: bool, actionable: bool, reason: str | None,
    revalidate_ci: Callable[[PRRemediationCILimit, RemediationCIEvidence], None],
    revalidate_unrelated_ci: Callable[[RemediationCIEvidence], None],
) -> tuple[PRRemediationOrder | None, str, RepairReceiptProofs]:
    """Prepare the disposition, closing base OID, and proof of earlier repairs."""
    from .repository import RepositoryInventory
    from .worklink.compute import (
        PR_BASE_UPDATES, PRRemediationHandoff, PRRemediationOrder, resolve_pr_remediation_suites,
    )

    binding, scope = state.dispatch_binding, state.action_scope
    assert binding is not None and binding.delivery_id is not None
    _require_started_remediation_offer(binding)
    ci_only = binding.event_type == "pr_ci_failure"
    if reason == "insufficient_evidence":
        raise PRRemediationDeferred("report the evidence limitation and leave remediation pending")
    if ci_only and not actionable and reason not in {"unrelated_ci", "green_rerun"}:
        raise PRRemediationDeferred("report or ask for clarification without settling unverified CI")
    if not ci_only and reason in {"unrelated_ci", "green_rerun"}:
        raise PRRemediationDeferred("the candidate does not bind a CI failure")
    client = _client(scope)
    basis, sources, base_oid = _dispatch_live_review(context, state, client, reason=reason)
    if actionable and (not basis or binding.feedback_state in {"APPROVED", "DISMISSED"}):
        raise _StaleRemediationSource("PR remediation requires current change feedback and verified ownership")
    token = getattr(client, "_token", os.environ.get("GITHUB_TOKEN", ""))
    read_ci = getattr(client, "remediation_ci_evidence", None)

    def current_ci(*, capture_logs: bool = True) -> RemediationCIEvidence:
        proof = _remediation_proof(binding.source_proof, _CI_PROOF_UNAVAILABLE)
        reader = _remediation_proof(read_ci, _CI_PROOF_UNAVAILABLE)
        return reader(scope, expected_proof=proof, expected_jobs=binding.ci_jobs, capture_logs=capture_logs)

    if not code_change:
        if ci_only and reason == "unrelated_ci":
            _, _, base_oid = _dispatch_live_review(
                context, state, client, reason=reason, before_close=lambda: revalidate_unrelated_ci(current_ci()),
            )
        _require_started_remediation_offer(binding)
        return None, base_oid, frozenset()
    if not requested_changes:
        raise ForgeError("PR remediation requires current change feedback and verified ownership")
    limit = _remediation_proof(
        state.ci_remediation_limit, "no verified relevant CI failure and edit scope on the reviewed head",
    ) if ci_only else None
    reviews, feedback = _remediation_reviews(binding, sources, token)
    ci = ()
    if limit is not None:
        ci = current_ci().jobs
    elif callable(read_ci):
        try:
            ci = read_ci(scope).jobs
        except ForgeError:
            pass  # Optional evidence is not the source of authority for a review.
    if limit is not None and not any(item.availability != "unavailable" for item in ci):
        raise PRRemediationDeferred("no verified failing job on the reviewed head")
    inventory = RepositoryInventory.load(Path(binding.home) / "repositories.yaml")
    record = inventory.repository(state.repo) if inventory.declared else None
    suites = tuple(suite.name for suite in record.test_suites) if record else ()
    if record and record.test_command and not any(suite.default for suite in record.test_suites):
        suites = ("default", *suites)
    proof = binding.handoff
    order = PRRemediationOrder(
        binding.delivery_id, state.repo, state.pr_number, binding.head.pr_author,
        scope.head_repo, scope.destination_ref, scope.observed_head_sha, state.repo,
        # A CI edit limit binds the base it was derived at. The live tip descends
        # from that base, and Worklink merges the tip before it builds (#2414).
        f"refs/heads/{scope.base_ref}", limit.base_oid if limit else base_oid, basis, requested_changes,
        reviews=reviews, feedback=feedback, ci=tuple(replace(item, failure_diagnostics=()) for item in ci),
        suite_ids=suites, ci_limit=limit,
        handoff=PRRemediationHandoff(
            "assignment" if proof.kind == "assigned" else "tag", proof.provider_event_id, proof.version_digest,
        ) if proof else None,
        # Owner decision D6: the bound triage kind, never the turn, chooses how
        # Worklink brings the PR current with the verified base tip above.
        base_update=PR_BASE_UPDATES.get(binding.event_type),
    )
    resolve_pr_remediation_suites(order, root=Path(scope.canonical_root), repository=record)

    def recheck_ci() -> None:
        frozen_limit = order.ci_limit
        assert frozen_limit is not None
        selected = (frozen_limit.failure_job, frozen_limit.failure_diagnostic)
        if remediation_ci_job(ci, frozen_limit) != selected:
            raise PRRemediationDeferred("the scoped CI evidence changed during capture")
        # Logs and review excerpts have already been captured. Read the
        # actual failure again before the closing identity read.
        current = current_ci(capture_logs=frozen_limit.override is None)
        revalidate_ci(frozen_limit, current)

    _, _, latest_base_oid = _dispatch_live_review(
        context, state, client, before_close=recheck_ci if limit is not None else None,
    )
    if limit is None and latest_base_oid != base_oid:
        order = replace(order, base_oid=latest_base_oid)
    # Do this after the required forge reads. An unavailable comparison must
    # leave the order eligible without blocking those checks.
    proven_receipts = _pr_remediation_receipt_proofs(Path(binding.home), order, token)
    _require_started_remediation_offer(binding)
    return order, latest_base_oid, proven_receipts


def _require_started_remediation_offer(binding: GithubPRReviewBinding) -> None:
    from .worklink.pr_ownership import protected_pr_lock

    with protected_pr_lock(Path(binding.home), create=False) as files:
        records = _control_records(files, _REMEDIATION_DELIVERIES) if files is not None else {}
        record = _current_remediation_offer(records, binding)
        if record is None or not record.get("started") or record.get("deferred"):
            raise _StaleRemediationSource("the PR remediation offer is no longer current")


def _live_handoff(
    scope: RepoPRActionScope, token: str, *, proof: GithubPRHandoff | None = None,
) -> bool | None:
    """Recheck the immutable retained record and provider version, never samples."""
    proof = proof or scope.pr_handoff
    if proof is None or not token:
        return None
    if proof.expires_at <= _clock.time():
        return False
    if _recorded_handoff(scope, proof, None) is False:
        return False
    head = proof.head
    observed = _read_live_remediation_pr(head.repo, head.number, token)
    if observed is None:
        return None
    if observed[0].head != head:
        return False
    verdict = _verified_handoff_current(proof, _current_handoff_event(proof, observed[1], token), token)
    return _recorded_handoff(scope, proof, verdict)


def _recorded_handoff(scope: RepoPRActionScope, proof: GithubPRHandoff, verdict: bool | None) -> bool | None:
    """Combine a live verdict with the retained record, whose recorded "no" is final."""
    from .worklink.pr_ownership import PRControlError, protected_pr_lock

    head = proof.head
    target, key = f"{head.repo}#{head.number}", _handoff_key(proof)
    home = Path(scope.pr_control_home)
    try:
        # Lease consumers may already hold the lease-root lock. Never wait
        # behind a legacy admission holding PR control while taking that lock.
        with protected_pr_lock(home, create=False, blocking=False) as files:
            if files is None:
                return None
            records = _control_records(files, _VERIFIED_HANDOFFS)
            retained = _retained_handoffs(records, head)
            stored = retained.get(key)
            if stored is None or stored["proof"] != asdict(proof):
                return None
            if stored["revoked"]:
                return False
            if verdict is False:
                retained[key]["revoked"] = True
                records[target] = retained
                files.replace_json(_VERIFIED_HANDOFFS, {"version": 1, "records": records})
            return verdict if proof.expires_at > _clock.time() else False
    except (PRControlError, OSError, ValueError, TypeError, KeyError):
        return None


def remediation_checkout_preflight(
    context: AuthContext | None,
    repository: str,
    pull_request: int,
) -> tuple[RepoReviewState | None, str | None]:
    """Refresh one stale own-remediation scope from a live provider snapshot."""
    from mimir.access_control import (
        get_trusted_service_from_auth_context, heartbeat_git_authority_enabled,
    )
    from .worklink.pr_ownership import remediation_ownership_refusal

    heartbeat_authority = heartbeat_git_authority_enabled(get_trusted_service_from_auth_context(context)) or heartbeat_git_authority_enabled(
        getattr(context, "service_authority", None),
    )
    registry = getattr(context, "repo_pr_scope_registry", None)
    original = registry.resolve(repository, pull_request) if isinstance(
        registry, RepoPRScopeRegistry,
    ) else None
    cache = getattr(context, "server_discovered_pr_states", None)
    if original is None and isinstance(cache, ServerDiscoveredPRStates):
        cached = cache.resolve(repository, pull_request)
        if cached is not None and cached.action_scope.pinned_review:
            original = cached
    if original is not None and original.action_scope.pinned_review:
        scope = original.action_scope
        if original.pinned_checkout_refused:
            return original, _FRESH_HANDOFF
        if scope.event_type == "pr_ci_failure":
            client = _client_for_repository(scope.canonical_repo)
            binding = original.dispatch_binding
            if binding is not None and binding.source_proof is not None:
                try:
                    _dispatch_live_review(context, original, client)
                except _StaleRemediationSource as exc:
                    return original, str(exc)
                return original, None
            if pr_trust_verdict(context, scope, client) is not True:
                return original, _FRESH_HANDOFF
            # This read-only path can show a check but cannot establish a
            # disposition or grant a dispatch candidate or edit limit.
            try:
                checks = client.list_checks(scope)
            except ForgeError:
                return original, "pull request checks could not be revalidated for this head"
            if not any(check.status == "completed" and check.conclusion in _REMEDIATION_FAILURES for check in checks):
                return original, "current failing checks could not be verified for this head"
            if pr_trust_verdict(context, scope, client) is not True:
                return original, _FRESH_HANDOFF
        return original, None
    ownership_refusal = remediation_ownership_refusal(repository, pull_request)
    if ownership_refusal is not None:
        log.warning("PR remediation stopped for %s#%s: %s", repository, pull_request, ownership_refusal)
        return None, ownership_refusal
    if original is None:
        original = resolve_review_state_for_context(context, repository, pull_request)
        if original.action_scope.event_type != "pr_ci_failure":
            return original, None
    scope = original.action_scope
    if heartbeat_authority and scope.event_type != "pr_ci_failure":
        return resolve_review_state_for_context(context, repository, pull_request), None
    if scope.event_type not in {"pr_changes_requested_stale", "pr_ci_failure"} or (
        scope.event_type != "pr_ci_failure" and scope.provenance.value != "poller_payload"
    ):
        return resolve_review_state_for_context(context, repository, pull_request), None

    client = _client_for_repository(repository)
    try:
        snapshot = client.get_pull_request_snapshot(repository.lower(), pull_request)
    except ForgeError as exc:
        _publish_scoped_error(SimpleNamespace(context=context), scope)
        raise ToolException(f"repository checkout rejected: {exc}") from exc
    if snapshot.state != "open":
        return None, "pull request is closed or merged"
    if scope.event_type == "pr_ci_failure":
        fresh = None
        if snapshot.head_sha.lower() != scope.observed_head_sha.lower():
            if scope.provenance.value != "poller_payload":
                return None, "pull request head moved; next ordinary CI event authorizes the new head"
            cache = getattr(context, "server_discovered_pr_states", None)
            if not isinstance(cache, ServerDiscoveredPRStates) or not cache.begin_remint(
                repository, pull_request,
            ):
                cached = cache.resolve(repository, pull_request) if isinstance(cache, ServerDiscoveredPRStates) else None
                if cached is None or cached.action_scope.observed_head_sha.lower() != snapshot.head_sha.lower():
                    return None, "pull request head moved; next ordinary CI event authorizes the new head"
                # Re-enter with the exact already-reminted scope, but still
                # consume live CI below rather than returning cached permission.
                original = cached
                scope = cached.action_scope
            else:
                from mimir.access_control import create_server_discovered_heartbeat_scope

                fresh_scope = create_server_discovered_heartbeat_scope(
                    repository, snapshot, event_type=scope.event_type,
                )
                if fresh_scope is None:
                    return None, "pull request head was superseded; next ordinary CI event retries authorization"
                fresh = RepoReviewState(fresh_scope)
                scope = fresh_scope
        try:
            checks = client.list_checks(scope)
        except ForgeError as exc:
            _publish_scoped_error(SimpleNamespace(context=context), scope)
            raise ToolException(f"repository checkout rejected: {exc}") from exc
        if not any(
            check.status == "completed"
            and check.conclusion in {
                "failure", "timed_out",
            }
            for check in checks
        ):
            return None, "pull request checks are no longer failing; next ordinary CI event rechecks live CI"
        try:
            current = client.get_pull_request_snapshot(repository.lower(), pull_request)
        except ForgeError as exc:
            _publish_scoped_error(SimpleNamespace(context=context), scope)
            raise ToolException(f"repository checkout rejected: {exc}; next ordinary CI event retries live CI") from exc
        if current.state != "open" or current.head_sha.lower() != scope.observed_head_sha.lower():
            return None, "pull request head moved; next ordinary CI event authorizes the new head"
        if fresh is not None:
            reminted = cache.remember_remint(original, fresh)
            _seed_verified_remint(context, original.action_scope, reminted.action_scope)
            return reminted, None
        return original, None
    if snapshot.head_sha.lower() == scope.observed_head_sha.lower():
        return original, None

    cache = getattr(context, "server_discovered_pr_states", None)
    if not isinstance(cache, ServerDiscoveredPRStates) or not cache.begin_remint(
        repository, pull_request,
    ):
        return resolve_review_state_for_context(context, repository, pull_request), None

    from mimir.access_control import create_server_discovered_heartbeat_scope

    fresh_scope = create_server_discovered_heartbeat_scope(
        repository, snapshot, event_type=scope.event_type,
    )
    if fresh_scope is None:
        # Failed re-authorization must retain today's exact stale-scope refusal.
        return original, None
    fresh = RepoReviewState(fresh_scope)

    from .repository import was_agent_push

    if not was_agent_push(
        repository, pull_request, scope.observed_head_sha, snapshot.head_sha,
    ):
        try:
            reviews = client.list_reviews(fresh_scope)
        except ForgeError as exc:
            raise ToolException(f"repository checkout rejected: {exc}") from exc
        latest: dict[str, str] = {}
        self_login = os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()
        for review in reviews:
            state = review.state.upper()
            if review.author == self_login or state not in {"APPROVED", "CHANGES_REQUESTED"}:
                continue
            latest[review.author] = state
        if "CHANGES_REQUESTED" not in latest.values():
            return None, "pull request no longer has a blocking changes-requested review"
    reminted = cache.remember_remint(original, fresh)
    _seed_verified_remint(context, original.action_scope, reminted.action_scope)
    return reminted, None


def _seed_verified_remint(
    context: AuthContext | None, old: RepoPRActionScope, new: RepoPRActionScope,
) -> None:
    from .repository import was_verified_push

    if (
        context is not None
        and context.ifc_state is not None
        and old.canonical_repo.casefold() == new.canonical_repo.casefold()
        and old.pr_number == new.pr_number
        and was_verified_push(
            old.canonical_repo, old.pr_number, old.observed_head_sha, new.observed_head_sha,
        )
    ):
        context.ifc_state.record_own_push(
            old.canonical_repo, old.pr_number, old.observed_head_sha,
        )


def _client(scope: RepoPRActionScope) -> ForgeClient:
    return _client_for_repository(scope.canonical_repo)


def _require_own_pr_edit(scope: RepoPRActionScope) -> None:
    from .policy import RepoPRAction

    if RepoPRAction.PR_EDIT.value not in scope.allowed_operations:
        raise _ContentFreeForgeError("pr_mark_ready refused: scope_missing_pr_edit")
    if not scope.pull_request_author or scope.pull_request_author != scope.principal:
        raise _ContentFreeForgeError("pr_mark_ready refused: other_pr_author")


def _forge_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("timestamp missing")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp lacks timezone")
    return parsed


def _changes_requests(reviews: tuple[ReviewProjection, ...]) -> tuple[ReviewProjection, ...]:
    latest: dict[str, ReviewProjection] = {}
    for review in reviews:
        if review.state.upper() in {"APPROVED", "CHANGES_REQUESTED", "DISMISSED"}:
            latest[review.author.casefold()] = review
    return tuple(review for review in latest.values() if review.state.upper() == "CHANGES_REQUESTED")


def has_trusted_changes_request(scope: RepoPRActionScope) -> bool:
    """Server-only review evidence for a CI continuation's metadata grants."""
    try:
        client = _client(scope)
        snapshot = client.get_pull_request_snapshot(scope.canonical_repo, scope.pr_number)
        if (snapshot.author != scope.principal or snapshot.state != "open"
                or snapshot.repo.lower() != scope.canonical_repo
                or snapshot.number != scope.pr_number
                or snapshot.head_sha != scope.observed_head_sha):
            return False
        from mimir.config import trusted_github_bot_logins

        for review in _changes_requests(client.list_reviews(scope)):
            if review.author.casefold() == scope.principal.casefold():
                continue
            trusted = (
                review.author.casefold() in trusted_github_bot_logins()
                if review.author.endswith("[bot]")
                else client.author_is_trusted(scope.canonical_repo, review.author)
            )
            if trusted is True:
                return True
    except (ForgeError, requests.RequestException, AttributeError):
        pass
    return False


def _client_for_repository(repository: str) -> ForgeClient:
    client = _clients.get(repository.lower()) or _default_client
    if client is None:
        client = GitHubForgeClient()
    return client


def _body(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _publish_content_free_error(
            "body must be non-empty text; for example, body='Looks good'", ToolPolicyRefusal,
        )
    if len(value.encode("utf-8")) > _BODY_MAX_BYTES:
        raise _publish_content_free_error(
            "body must be non-empty text within the 65536-byte UTF-8 limit; "
            "for example, body='Looks good'", ToolPolicyRefusal,
        )
    if "\x00" in value:
        raise _publish_content_free_error(
            "body must contain text without null bytes; for example, body='Looks good'",
            ToolPolicyRefusal,
        )
    return value


def _repository(value: str) -> str:
    if not isinstance(value, str) or _REPOSITORY.fullmatch(value) is None:
        raise _publish_content_free_error(
            "repository must be text shaped 'owner/repo'; for example, repository='octocat/hello'",
            ToolPolicyRefusal,
        )
    return value


def _branch(value: str, name: str, *, qualified: bool = False) -> str:
    branch = value
    if qualified and isinstance(value, str) and ":" in value:
        owner, separator, branch = value.partition(":")
        if _REVIEWER.fullmatch(owner) is None or not separator:
            raise ToolPolicyRefusal(f"{name} must be a valid branch name")
    if (
        not isinstance(value, str) or not branch or branch.startswith("-") or ":" in branch
        or len(value.encode("utf-8")) > 255 or ".." in value
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ToolPolicyRefusal(f"{name} must be a valid branch name within 255 UTF-8 bytes")
    return value


def _merged_since(value: str) -> datetime:
    if not isinstance(value, str):
        raise ToolPolicyRefusal("merged_since must be an ISO-8601 date or datetime")
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            parsed = datetime.combine(date.fromisoformat(value), time.min)
        else:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if "T" not in value and " " not in value:
                raise ValueError("not a datetime")
    except ValueError as exc:
        raise ToolPolicyRefusal("merged_since must be an ISO-8601 date or datetime") from exc
    return parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).astimezone(timezone.utc)


def _pr_search(value: str) -> str:
    if (
        not isinstance(value, str) or not value.strip()
        or len(value.encode("utf-8")) > 256
        or any(unicodedata.category(char) == "Cc" for char in value)
    ):
        raise ToolPolicyRefusal("search must be non-empty text within 256 UTF-8 bytes without control characters")
    if any(forbidden in value.casefold() for forbidden in ("repo:", "org:", "user:", "is:issue")):
        raise ToolPolicyRefusal("search cannot contain repo:, org:, user:, or is:issue")
    # Appending repo: is not confinement if boolean syntax or an open quote
    # can change how GitHub's advanced search parser binds those qualifiers.
    if any(char in value for char in '\"()') or any(
        token.casefold() in {"or", "and", "not"} for token in value.split()
    ):
        raise ToolPolicyRefusal("search cannot contain quotes, parentheses, or boolean operators")
    fixed = {
        "in:title", "in:body", "in:comments", "is:open", "is:closed",
        "is:merged", "is:unmerged", "is:draft",
    }
    for token in value.split():
        if ":" not in token or token in fixed:
            continue
        qualifier, _, argument = token.partition(":")
        if qualifier in {"head", "base"}:
            _branch(argument, qualifier)
        elif qualifier == "author" and _REVIEWER.fullmatch(argument) is not None:
            continue
        elif qualifier == "label" and 0 < len(argument) <= 50 and argument.isprintable() and ":" not in argument:
            continue
        else:
            raise ToolPolicyRefusal("search contains an unsupported qualifier")
    return value


def _issue_number(value: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise _publish_content_free_error(
            "issue must be a positive integer; for example, issue=220", ToolPolicyRefusal,
        )
    return value


def resolve_issue_comment_target(repository: str, issue: int) -> IssueTarget:
    """Fetch and validate the exact configured issue used as the IFC sink."""
    repo = _repository(repository)
    number = _issue_number(issue)
    from mimir.access_control import is_configured_github_repo

    if not is_configured_github_repo(repo):
        raise _publish_content_free_error(
            "issue comment rejected: repository is not configured in GITHUB_REPOS",
            ToolPolicyRefusal,
        )
    return _call(lambda: _client_for_repository(repo).get_open_issue_target(repo, number))


def _path(value: str) -> str:
    path = Path(value)
    if (
        not value
        or len(value.encode("utf-8")) > _PATH_MAX_BYTES
        or path.is_absolute()
        or ".." in path.parts
        or any(ord(character) < 32 for character in value)
    ):
        raise _publish_content_free_error(
            "path must be a relative repository path without '..' or control characters, "
            "at most 4096 UTF-8 bytes; for example, path='src/app.py'", ToolPolicyRefusal,
        )
    return value


def _publish_scoped_error(runtime: ToolRuntime[AuthContext] | None, scope: RepoPRActionScope | None) -> None:
    """Attest server error text only after an exact own-repository PR is known."""
    if scope is None or scope.pinned_review:
        return
    from mimir.access_control import _github_repo_from_remote

    context = getattr(runtime, "context", None)
    author = scope.pull_request_author
    if (
        context is None or context.ifc_state is None or not author
        or scope.head_repo != scope.canonical_repo
        or scope.head_remote != "origin"
        or (_github_repo_from_remote(scope.canonical_origin) or "").casefold() != scope.canonical_repo.casefold()
        or scope.checkout_ref not in (None, f"refs/pull/{scope.pr_number}/head")
    ):
        return
    try:
        if _author_verdict(context, scope, author, _client(scope)) is True:
            _publish_trusted_pr_label(runtime, scope, scope.observed_head_sha)
    except ForgeError:
        return


def _publish_content_free_error(
    message: str, exception_type: type[ToolException] = ToolException,
) -> ToolException:
    """Attest only a controller diagnostic at the model-facing error boundary."""
    from mimir.access_control import publish_protected_result

    publish_protected_result((), content_free_error=message)
    return exception_type(message)


def _call(operation: Any, *, runtime: ToolRuntime[AuthContext] | None = None,
          scope: RepoPRActionScope | None = None,
          error_prefix: str = "", error_suffix: str = "") -> Any:
    try:
        return operation()
    except ForgeError as exc:
        message = f"{error_prefix}{exc}{error_suffix}"
        if isinstance(exc, _ContentFreeForgeError):
            # A typed, fixed diagnostic contains no third-party content. Do
            # not extend this exemption to arbitrary adapter error strings.
            refusal = isinstance(exc, (ForgeReadUnavailable, _PinnedComparisonIncomplete))
            exception_type = ToolPolicyRefusal if refusal else ToolException
            raise _publish_content_free_error(message, exception_type) from exc
        if isinstance(exc, GitHubIdentityVerificationError):
            _latch_github_identity_degraded(exc)
            raise ToolException(
                f"coding capability disabled: GitHub identity verification failed: {exc}"
            ) from exc
        # The adapter may have contacted the forge before failing, so this is a
        # fault rather than a proven pre-execution policy refusal.
        _publish_scoped_error(runtime, scope)
        raise ToolException(message) from exc


def _author_verdict(
    context: AuthContext, repo: str | RepoPRActionScope, author: str, client: Any, *, live: bool = False,
) -> bool | None:
    from mimir.config import trusted_github_bot_logins

    repository = repo.canonical_repo if isinstance(repo, RepoPRActionScope) else repo
    if not isinstance(author, str) or not author or context.ifc_state is None:
        return None
    attest = getattr(client, "author_is_trusted", None)
    bot = _BOT_LOGIN.fullmatch(author) is not None
    if not bot and not callable(attest):
        return None

    def verify() -> bool | None:
        # A bot is trusted only by exact operator designation; never ask the
        # collaborator API to upgrade an unlisted app identity.
        if bot:
            return author.casefold() in trusted_github_bot_logins()
        return attest(repository, author)

    if live:
        return verify()
    return asks_again(context.ifc_state.repository_author_trust.resolve)(repository, author, verify)


def pr_trust_verdict(
    context: AuthContext, scope: RepoPRActionScope, client: Any, *, wait: bool | None = None,
) -> bool | None:
    """Return the PR's trust verdict, or None when it could not be established."""
    from mimir.access_control import raise_if_pr_check_cancelled

    raise_if_pr_check_cancelled()
    with github_check(context, scope.canonical_repo, scope.pr_number, wait=wait) as check:
        verdict = _read_pr_trust(context, scope, client)
        if verdict is False:  # Such as a handoff that expired meanwhile.
            check.marks.pop(check.key, None)
    # A pinned refusal must still reach the lease guard to invalidate its turn
    # state. A successful verdict must not authorize work after cancellation.
    if verdict is True or not scope.pinned_review:
        raise_if_pr_check_cancelled()
    return verdict


def _read_pr_trust(
    context: AuthContext, scope: RepoPRActionScope, client: Any,
) -> bool | None:
    """Attest the last contributor from pinned, identity-only GitHub facts.

    The event actor and unsigned commit email are never evidence of authorship.
    A base-repository head is writable only by principals with repository write
    access. On a fork, GitHub verification binds the committer, not the author.
    Web-flow signatures cannot identify a contributor; use the repository owner.
    """
    from mimir.pollers import _github_author_trust_cause, github_author_trust_cause
    from .repository import invalidate_pinned_review, pinned_review_state

    def unresolved(cause: str) -> None:
        _github_author_trust_cause.set(cause)
        if scope.pinned_review:
            invalidate_pinned_review(context, scope)
        return None

    def lookup_failed(stage: str, exc: ForgeError) -> None:
        if isinstance(exc, GitHubIdentityVerificationError):
            _latch_github_identity_degraded(exc)
            return unresolved("github_identity_verification_failed")
        if isinstance(exc, _GitHubRequestError):
            status = exc.status_code
            kind = ("rate_limited" if status == 429 else
                    "server_error" if status is not None and status >= 500 else
                    "request_refused" if status is not None else "transport_failed")
            return unresolved(f"{stage}_{kind}")
        return unresolved(f"{stage}_unavailable")

    if context.ifc_state is None:
        return unresolved("ifc_state_missing")
    if scope.pinned_review:
        state = pinned_review_state(context, scope)
        if state is not None and state.pinned_checkout_refused:
            return unresolved("pr_identity_unavailable")
    # A content projection lacks live repository identity. Do not trust the
    # poller-supplied head_repo as a substitute, including for legacy adapters.
    read_snapshot = getattr(client, "get_pull_request_identity", None)
    if not callable(read_snapshot):
        return unresolved("pr_identity_reader_missing")
    try:
        metadata = read_snapshot(scope.canonical_repo, scope.pr_number)
    except ForgeError as exc:
        return lookup_failed("pr_identity", exc)
    for field, expected, cause in (
        ("number", scope.pr_number, "pr_number_mismatch"),
        ("head_sha", scope.observed_head_sha, "pr_head_sha_mismatch"),
        ("author", scope.pull_request_author, "pr_author_mismatch"),
    ):
        value = getattr(metadata, field, None)
        if value != expected or (field == "author" and (not isinstance(value, str) or not value)):
            return unresolved(cause)
    for field, expected, cause in (
        ("repo", scope.canonical_repo, "pr_repository_mismatch"),
        ("head_repo", scope.head_repo, "pr_head_repository_mismatch"),
    ):
        value = getattr(metadata, field, None)
        if not isinstance(value, str) or value.casefold() != expected.casefold():
            return unresolved(cause)
    if scope.pinned_review:
        if _scope_binding_misbound(scope):
            return unresolved("scope_binding_mismatch")
        if (
            getattr(metadata, "state", None) != "open"
            or getattr(metadata, "head_ref", None) != scope.head_ref
            or _handoff_login(os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip()) != scope.principal.casefold()
        ):
            return unresolved("pr_identity_unavailable")
        if scope.pr_handoff is not None:
            verdict = _live_handoff(scope, getattr(client, "_token", os.environ.get("GITHUB_TOKEN", "")))
            if verdict is False:
                invalidate_pinned_review(context, scope)
            return verdict
        if scope.pull_request_author.casefold() != scope.principal.casefold():
            attest = getattr(client, "author_is_trusted", None)
            try:
                verdict = attest(scope.canonical_repo, scope.pull_request_author) if callable(attest) else None
            except ForgeError as exc:
                return lookup_failed("contributor_trust", exc)
            if verdict is not True:
                invalidate_pinned_review(context, scope)
                return verdict
    if scope.head_repo.casefold() == scope.canonical_repo.casefold():
        return True
    lookup = getattr(client, "get_head_commit_identity", None)
    if not callable(lookup):
        return unresolved("head_identity_reader_missing")
    try:
        head = lookup(scope)
    except ForgeError as exc:
        return lookup_failed("head_identity", exc)
    if head is None or not isinstance(head, tuple) or len(head) != 2 or type(head[0]) is not bool:
        return unresolved("head_identity_unavailable")
    verified, committer = head
    owner = scope.head_repo.split("/", 1)[0]
    web_flow = isinstance(committer, str) and committer.casefold() == "web-flow"
    contributor = committer if verified and not web_flow else owner
    if not isinstance(contributor, str) or not contributor:
        return unresolved("head_committer_unavailable")
    try:
        verdict = _author_verdict(context, scope.canonical_repo, contributor, client, live=scope.pinned_review)
    except ForgeError as exc:
        return lookup_failed("contributor_trust", exc)
    if verdict is None and github_author_trust_cause() is None:
        return unresolved("contributor_trust_unavailable")
    if scope.pinned_review and verdict is not True:
        invalidate_pinned_review(context, scope)
    return verdict


def _publish_trusted_pr_label(
    runtime: ToolRuntime[AuthContext] | None, scope: RepoPRActionScope, head_sha: str,
) -> None:
    from mimir.access_control import publish_protected_result
    from mimir.models import SourceLabel

    context = getattr(runtime, "context", None)
    if context is None:
        return
    principal = context.canonical_principal
    if context.is_service and principal:
        principal = f"service:{principal}"
    publish_protected_result((SourceLabel(
        principal=principal, domain="repository",
        resource_id=f"{scope.canonical_repo}#pull/{scope.pr_number}@{head_sha}",
        bridge_instance="forge", sensitivity="internal",
        authorized_principals=frozenset({principal}) if principal else frozenset(),
        source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
    ),))


def _live_pr_head(client: Any, scope: RepoPRActionScope, context: AuthContext | None = None) -> str | None:
    read_snapshot = getattr(client, "get_pull_request_identity", None)
    if not callable(read_snapshot):
        return None
    try:
        target = scope.canonical_repo, scope.pr_number
        identity = github_check(context, *target)(read_snapshot)(*target)
    except ForgeError:
        return None
    head = getattr(identity, "head_sha", None)
    return head if getattr(identity, "number", None) == scope.pr_number and isinstance(head, str) else None


def _pinned_review_result_refusal(
    context: AuthContext, scope: RepoPRActionScope, client: ForgeClient,
) -> str | None:
    """Require an exact open PR observation after the live authority checks."""
    from .repository import invalidate_pinned_review

    if pr_trust_verdict(context, scope, client, wait=True) is True:
        token = getattr(client, "_token", os.environ.get("GITHUB_TOKEN", ""))
        observed = github_check(context, scope.canonical_repo, scope.pr_number, wait=True)(
            _read_live_remediation_pr)(scope.canonical_repo, scope.pr_number, token)
        head = observed[0].head if observed is not None else None
        if (
            scope.pull_request_author is not None
            and head == GithubPRHead(
                scope.canonical_repo, scope.pr_number, scope.pull_request_author,
                scope.head_repo, scope.head_ref, scope.observed_head_sha,
            )
            and (scope.pr_handoff is None or scope.pr_handoff.expires_at > _clock.time())
        ):
            return None
        live_head = head.head_sha if head is not None else None
    elif github_trust_unanswered(context, scope.canonical_repo, scope.pr_number) is None:
        live_head = _live_pr_head(client, scope)
    invalidate_pinned_review(context, scope)
    if github_trust_unanswered(context, scope.canonical_repo, scope.pr_number) is not None:
        return "GitHub could not be reached to confirm review authority"
    return ("head moved" if live_head is not None and live_head != scope.observed_head_sha
            else "review authority revoked or unavailable")


def _refuse_pr_content(tool: str, verdict: bool | None, who: str = "latest contributor") -> NoReturn:
    """Content-free refusal: nothing was fetched, so the turn stays clean."""
    from mimir.pollers import bounded_github_author_cause, github_author_trust_cause

    reason = "non_collaborator" if verdict is False else "attestation_unavailable"
    _withheld_event(tool, "pull_request", reason)
    if verdict is False:
        raise ToolPolicyRefusal(
            f"{tool} withheld: the pull request's {who} is not trusted; no content was fetched"
        )
    raise ToolPolicyRefusal(
        f"{tool} withheld: contributor attestation unavailable "
        f"({bounded_github_author_cause(github_author_trust_cause())}); no content was fetched"
    )


def _trusted_pr_head(
    runtime: ToolRuntime[AuthContext] | None, scope: RepoPRActionScope, client: Any, tool: str,
) -> str:
    """Decide the PR verdict from identity before any content request.

    Failing closed means not fetching: an untrusted or unresolved verdict
    refuses without content instead of labelling fetched text untrusted. A
    verified own push keeps the scope's verdict; any other head move leaves the
    scope's head unattested. Returns the head the content must be read at.
    """
    from mimir.pollers import _github_author_trust_cause, github_author_trust_cause

    from .repository import invalidate_pinned_review, was_verified_push

    context = getattr(runtime, "context", None)
    if context is None or context.ifc_state is None:
        _github_author_trust_cause.set("ifc_state_missing")
        _refuse_pr_content(tool, None)
    state = context.ifc_state
    if _scope_binding_misbound(scope):
        # Nothing binds this scope's server checkout to the attested repository.
        _github_author_trust_cause.set("scope_binding_mismatch")
        if scope.pinned_review:
            invalidate_pinned_review(context, scope)
        _refuse_pr_content(tool, None)
    _github_author_trust_cause.set(None)
    verdict = pr_trust_verdict(context, scope, client)
    if verdict is True:
        state.pr_content_trusted_scopes.add(scope.scope_id)
        return scope.observed_head_sha
    if scope.pinned_review:
        state.pr_content_trusted_scopes.discard(scope.scope_id)
    if not scope.pinned_review and verdict is None and github_author_trust_cause() == "pr_head_sha_mismatch" and (
        scope.scope_id in state.pr_content_trusted_scopes
        or state.pr_checkout_author_trust.get(scope.scope_id) is True
    ):
        live = _live_pr_head(client, scope, context)
        if live is not None and was_verified_push(
            scope.canonical_repo, scope.pr_number, scope.observed_head_sha, live,
        ):
            state.record_own_push(scope.canonical_repo, scope.pr_number, scope.observed_head_sha)
            return live
    _refuse_pr_content(tool, verdict)


def _confirm_pr_head(
    scope: RepoPRActionScope, client: Any, tool: str, head_sha: str, read_head: str | None = None,
    *, context: AuthContext | None = None,
) -> None:
    """Discard what was read across a head move; never label it after the fact."""
    if scope.pinned_review and (
        context is None or pr_trust_verdict(context, scope, client) is not True
    ):
        raise ToolPolicyRefusal(f"{tool} withheld: {_FRESH_HANDOFF}; nothing was returned")
    if read_head is None:
        read_head = head_sha if scope.pinned_review else _live_pr_head(client, scope, context)
    if read_head != head_sha:
        if scope.pinned_review:
            from .repository import invalidate_pinned_review

            invalidate_pinned_review(context, scope)
        _withheld_event(tool, "pull_request", "attestation_unavailable")
        raise ToolPolicyRefusal(
            f"{tool} withheld: the pull request head "
            f"{'could not be confirmed after' if read_head is None else 'moved during'} the read; nothing was returned"
        )


def _read_pr_content(
    runtime: ToolRuntime[AuthContext] | None, scope: RepoPRActionScope, client: Any,
    tool: str, fetch: Any, *, read_head: Any = None, label_head: str | None = None,
    text_author: str | None = None, publish_head: bool = True,
) -> Any:
    """Fetch PR-owned text only after its verdict, and return it only at that head.

    The head verdict attests commits, not text another person wrote: a PR's
    title and body need their own ``text_author`` to be trusted as well.
    """
    head_sha = _trusted_pr_head(runtime, scope, client, tool)
    if text_author is not None:
        from mimir.pollers import _github_author_trust_cause

        _github_author_trust_cause.set(None)
        verdict = github_check(runtime.context, scope.canonical_repo, scope.pr_number)(
            _author_verdict)(runtime.context, scope, text_author, client)
        if verdict is not True:
            _refuse_pr_content(tool, verdict, "author")
    # The verdict, not the fetched text, decides the label, so an adapter
    # error about the attested head is trusted. Text from a moved head is
    # refused below, never labelled after the fact.
    if publish_head and not scope.pinned_review:
        _publish_trusted_pr_label(runtime, scope, label_head or head_sha)
    context = getattr(runtime, "context", None)
    try:
        result = _call(fetch, runtime=runtime, scope=scope)
    except (ToolException, ToolPolicyRefusal):
        _confirm_pr_head(scope, client, tool, head_sha, context=context)
        raise
    _confirm_pr_head(scope, client, tool, head_sha,
                     read_head(result) if read_head is not None else None, context=context)
    if publish_head and scope.pinned_review:
        _publish_trusted_pr_label(runtime, scope, label_head or head_sha)
    return result


def _withheld_event(tool: str, kind: str, reason: str, count: int = 1) -> None:
    from mimir.event_logger import log_event_sync

    try:
        log_event_sync("github_content_withheld", tool=tool, kind=kind, count=count, reason=reason)
    except RuntimeError:
        pass


def _withhold_thread(runtime: ToolRuntime[AuthContext], scope: RepoPRActionScope,
                     items: Any, tool: str) -> list[dict[str, Any]]:
    client = _client(scope)
    context = runtime.context
    projected = [dict(asdict(item), kind=(
        "review" if tool == "pr_reviews" else
        "review_comment" if item.path is not None else "comment"
    ), repository=scope.canonical_repo) for item in items]
    from . import github_trust

    # GitHub reports no edit time for a review body, so a later trusted reply
    # cannot prove which text it saw: untrusted reviews are never vouched for.
    created, modified = (("submitted_at", None) if tool == "pr_reviews"
                         else ("created_at", "updated_at"))
    from mimir.config import github_agent_logins

    self_login = os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "").strip().casefold()
    agents = github_agent_logins()

    def can_vouch(item: dict[str, Any]) -> bool:
        # Only a trusted person attests to what they replied under. Our own
        # replies, other agents' and app identities never saw withheld text, so
        # posting a comment never attests the PR; with no known self login,
        # nothing can be told apart from our own replies.
        author = item["author"]
        return (bool(self_login) and isinstance(author, str) and not _BOT_LOGIN.fullmatch(author)
                and author.casefold() != self_login and author.casefold() not in agents)

    kept, withheld = github_trust.partition(
        projected, lambda item: item["author"],
        lambda author: _author_verdict(context, scope, author, client),
        vouched=github_trust.vouched_by_later_trusted(
            lambda item: item.get(created),
            lambda item: item.get(modified) if modified else None, can_vouch,
        ),
    )
    # Kept text is trusted or vouched for by a later trusted item; withheld
    # text never reaches the model, so the result carries no author taint.
    _publish_trusted_pr_label(runtime, scope, scope.observed_head_sha)
    for item in withheld:
        _withheld_event(tool, item.kind, item.reason)
    result = [{key: value for key, value in item.items() if key not in {"kind", "repository"}}
              for item in kept]
    if len(withheld) > 20:
        result.append(github_trust.summarise(withheld))
    else:
        result.extend(github_trust.placeholder(item) for item in withheld)
    return result


def _publish_write_projection(runtime: ToolRuntime[AuthContext] | None, scope: RepoPRActionScope) -> None:
    """Attest our own completed write's result echo at the scoped head.

    Call only after the adapter write returned. The echo is server-authored, so
    no author verdict applies and nothing PR-owned is fetched. A misbound scope
    publishes nothing, likewise keeping the untrusted default.
    """
    if _scope_binding_misbound(scope):
        log.warning("forge write completed; result attestation refused for a misbound scope")
        return
    _publish_trusted_pr_label(runtime, scope, scope.observed_head_sha)


def _publish_issue_write_projection(runtime: ToolRuntime[AuthContext] | None, target: IssueTarget) -> None:
    """Attest only the server-resolved target of a completed issue write.

    Unlike PR-write provenance, which inherits PR content-author attestation,
    this trusts only our own CommentProjection echo regardless of issue author.
    No issue content or adapter error text may enter this successful projection.
    """
    from mimir.access_control import publish_protected_result
    from mimir.models import SourceLabel

    context = getattr(runtime, "context", None)
    if context is None:
        return
    principal = context.canonical_principal
    if context.is_service and principal:
        principal = f"service:{principal}"
    try:
        publish_protected_result((SourceLabel(
            principal=principal, domain="repository", resource_id=target.sink_destination,
            bridge_instance="forge", sensitivity="internal",
            authorized_principals=frozenset({principal}) if principal else frozenset(),
            source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
        ),))
    except Exception:  # noqa: BLE001 — a completed write must not be retried
        log.warning("forge write completed; result attestation unavailable")


def _check_url_matches_scope(url: str, scope: RepoPRActionScope) -> bool:
    from urllib.parse import unquote, urlsplit

    if not url.startswith("https://github.com/"):
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    parts = parsed.path.split("/")
    if (parsed.scheme != "https" or parsed.netloc != "github.com"
            or len(parts) < 4 or parts[0] != ""
            or "/".join(parts[1:3]).casefold() != scope.canonical_repo.casefold()):
        return False
    for part in parts[1:]:
        # A browser can decode path components before resolving dot segments.
        # Never attest a URL that could escape the checked repository prefix.
        while True:
            decoded = unquote(part)
            if decoded in {".", ".."} or (decoded != part and ("/" in decoded or "\\" in decoded)):
                return False
            if decoded == part:
                break
            part = decoded
    return True


def _safe_review_request_projection(item: Any, index: int) -> dict[str, Any]:
    """Withhold a malformed reviewer instead of labelling the listing untrusted."""
    if (item.kind in {"user", "team"} and isinstance(item.reviewer, str)
            and _REVIEWER.fullmatch(item.reviewer) is not None):
        return asdict(item)
    from mimir.event_logger import log_event_sync

    try:
        log_event_sync("pr_review_request_withheld", request_index=index)
    except RuntimeError:
        pass
    return {**asdict(item), "kind": item.kind if item.kind in {"user", "team"} else "user",
            "reviewer": "<withheld-reviewer>"}


def _safe_check_projection(check: Any, scope: RepoPRActionScope, index: int) -> dict[str, Any]:
    from mimir.event_logger import log_event_sync

    result = asdict(check)

    def withhold(field: str, replacement: Any) -> None:
        result[field] = replacement
        try:
            log_event_sync("pr_checks_field_withheld", field=field, check_index=index)
        except RuntimeError:
            pass

    if not isinstance(check.name, str) or _CHECK_NAME.fullmatch(check.name) is None:
        withhold("name", "<withheld-check-name>")
    if not isinstance(check.status, str) or check.status not in _CHECK_STATUSES:
        withhold("status", "unknown")
    if check.conclusion is not None and (
        not isinstance(check.conclusion, str) or check.conclusion not in _CHECK_CONCLUSIONS
    ):
        withhold("conclusion", "unknown")
    if check.details_url is not None and (
        not isinstance(check.details_url, str) or not _check_url_matches_scope(check.details_url, scope)
    ):
        withhold("details_url", None)
    return result


def _scope_binding_misbound(scope: RepoPRActionScope) -> bool:
    """An own-repository scope must be bound to this GitHub origin and PR ref."""
    if scope.pinned_review:
        return not (
            scope.head_remote == "origin" and _github_origin_matches(scope)
            and scope.checkout_ref == f"refs/pull/{scope.pr_number}/head"
        )
    return (scope.head_repo == scope.canonical_repo
            or scope.head_remote == "origin" and scope.checkout_ref is None) and (
        scope.head_repo != scope.canonical_repo
        or scope.head_remote != "origin"
        or not _github_origin_matches(scope)
        or scope.checkout_ref not in (None, f"refs/pull/{scope.pr_number}/head")
    )


@tool
def pr_list(
    repository: str,
    state: str = "open",
    author: str | None = None,
    base: str | None = None,
    head: str | None = None,
    merged_since: str | None = None,
    limit: StrictInt = 30,
    search: str | None = None,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded, untrusted PRs in a configured repository. Search results omit
    head_ref, base_ref and head_sha (empty strings); use pr_metadata for those fields.
    """
    repo = _repository(repository)
    from mimir.access_control import is_configured_github_repo

    if not is_configured_github_repo(repo):
        raise ToolPolicyRefusal("pull-request list rejected: repository is not configured in GITHUB_REPOS")
    if state not in {"open", "closed", "merged", "all"}:
        raise ToolPolicyRefusal("state must be open, closed, merged, or all")
    if author is not None and (not isinstance(author, str) or _REVIEWER.fullmatch(author) is None):
        raise ToolPolicyRefusal("author must be a valid GitHub login")
    if base is not None:
        _branch(base, "base")
    if head is not None:
        _branch(head, "head", qualified=True)
    since = _merged_since(merged_since) if merged_since is not None else None
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ToolPolicyRefusal("limit must be an integer from 1 through 100")
    query = _pr_search(search) if search is not None else None
    client = _client_for_repository(repo)
    if query is None:
        items = _call(lambda: client.list_pull_requests(
            repo, state=state, base=base, head=head, limit=limit,
            author=author, merged_since=since,
        ))
    else:
        items = _call(lambda: client.search_pull_requests(
            repo, query=query, state=state, base=base, head=head, limit=limit,
            author=author, merged_since=since,
        ))
    context = getattr(runtime, "context", None)
    if context is None or context.ifc_state is None:
        # Direct invocations have no turn cache; still attest before projecting.
        def verdict_for(author: str) -> bool | None:
            from mimir.config import trusted_github_bot_logins

            if not isinstance(author, str) or not author:
                return None
            if _BOT_LOGIN.fullmatch(author):
                return author.casefold() in trusted_github_bot_logins()
            attest = getattr(client, "author_is_trusted", None)
            return attest(repo, author) if callable(attest) else None
    else:
        verdict_for = lambda author: _author_verdict(context, repo, author, client)
    result = []
    trusted = True
    for item in items:
        verdict = verdict_for(item.author)
        if verdict is True:
            result.append(asdict(item))
            continue
        trusted = False
        reason = ("attestation_unavailable" if verdict is None else
                  "bot_not_allowlisted" if item.author.endswith("[bot]") else "non_collaborator")
        result.append({"number": item.number, **placeholder(WithheldItem(
            "pull_request", sanitize_login(item.author), None,
            sanitize_url(item.url, repo), reason,
        ))})
        _withheld_event("pr_list", "pull_request", reason)
    if trusted and context is not None:
        from mimir.access_control import publish_protected_result
        from mimir.models import SourceLabel

        principal = context.canonical_principal
        if context.is_service and principal:
            principal = f"service:{principal}"
        publish_protected_result((SourceLabel(
            principal=principal, domain="repository", resource_id=f"{repo.lower()}#pulls",
            bridge_instance="forge", sensitivity="internal",
            authorized_principals=frozenset({principal}) if principal else frozenset(),
            source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
        ),))
    return result


@tool
def pr_metadata(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read metadata for an exact pull request authorized by this turn."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    # The verdict compared the live PR author with the scope's; its title and
    # body are that author's text, whoever pushed the head.
    metadata = _read_pr_content(
        runtime, scope, client, "pr_metadata", lambda: client.get_pull_request(scope),
        read_head=lambda item: item.head_sha if item.number == scope.pr_number else "",
        text_author=scope.pull_request_author or "",
    )
    return asdict(metadata)


def _issue_bound_to_pr(home: Path, repository: str, pull_request: int) -> int | None:
    """Resolve an issue only from a unique server-recorded PR evidence URL."""
    evidence = home / "state" / "worklink" / "evidence"
    if not evidence.is_dir():
        return None
    target = f"https://github.com/{repository.lower()}/pull/{pull_request}"
    matched: set[int] = set()
    for path in evidence.glob("*.json"):
        issue = re.fullmatch(r"([1-9][0-9]*)-[^/]+\.json", path.name)
        if issue is None:
            continue
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeError):
            continue
        if not isinstance(record, dict) or not isinstance(record.get("pr_url"), str):
            continue
        url = record["pr_url"].strip().rstrip("/")
        match = re.match(
            r"https?://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/pull/(\d+)",
            url, flags=re.IGNORECASE,
        )
        if match is not None:
            owner, repo, number = match.groups()
            if f"https://github.com/{owner.lower()}/{repo.lower()}/pull/{number}" == target:
                matched.add(int(issue.group(1)))
                if len(matched) > 1:
                    return None
    return next(iter(matched)) if matched else None


@tool
def pr_spec(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read the armed Chainlink spec of record bound by Worklink evidence to this PR."""
    scope = _scope(runtime, repository, pull_request)

    def read_spec() -> dict[str, Any]:
        home = os.environ.get("MIMIR_HOME", "").strip()
        issue_id = _issue_bound_to_pr(Path(home), scope.canonical_repo, scope.pr_number) if home else None
        if issue_id is None:
            return {"error": "no_bound_spec"}
        try:
            with tempfile.TemporaryFile() as output:
                result = subprocess.run(
                    [os.environ.get("CHAINLINK_BIN") or "chainlink", "issue", "show", str(issue_id), "--json"],
                    cwd=home, stdout=output, stderr=subprocess.DEVNULL, timeout=5, check=False,
                )
                if result.returncode != 0 or output.tell() > 131_072:
                    return {"error": "spec_read_failed"}
                output.seek(0)
                payload = json.load(output)
            if not isinstance(payload, dict) or type(payload.get("id")) is not int or payload["id"] != issue_id:
                return {"error": "spec_read_failed"}
            labels = payload.get("labels")
            if not isinstance(labels, list) or not all(isinstance(label, str) for label in labels):
                return {"error": "spec_read_failed"}
            if not any(label.startswith("worklink:") for label in labels):
                return {"error": "spec_not_armed"}
            if not all(isinstance(payload.get(key), str) for key in ("title", "status", "description")):
                return {"error": "spec_read_failed"}
            spec = {key: payload[key] for key in ("id", "title", "status", "labels")}
            spec["description"] = strip_external_record(payload["description"])
            return spec
        except (OSError, subprocess.SubprocessError, ValueError, UnicodeError):
            return {"error": "spec_read_failed"}

    if scope.pinned_review:
        # Attest the pinned PR around the tracker read, including fixed diagnostics.
        return _read_pr_content(runtime, scope, _client(scope), "pr_spec", read_spec)
    _publish_trusted_pr_label(runtime, scope, scope.observed_head_sha)
    return read_spec()


@tool
def pr_files(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded file projections for the pull request bound to this turn."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    items = _read_pr_content(runtime, scope, client, "pr_files", lambda: client.list_files(scope))
    return [asdict(item) for item in items]


@tool
def pr_diff(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> str:
    """Read the bounded unified diff for the pull request bound to this turn."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    return _read_pr_content(runtime, scope, client, "pr_diff", lambda: client.get_diff(scope))


@tool
def pr_file_content(
    repository: str,
    pull_request: int,
    path: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> str:
    """Read one regular file at the pull request's verified head."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    # The adapter walks the scope's immutable observed head, so after a verified
    # own push the bytes, and therefore the label, are the observed head's.
    return _read_pr_content(
        runtime, scope, client, "pr_file_content", lambda: client.get_file_content(scope, path),
        label_head=scope.observed_head_sha,
    )


@tool
def pr_checks(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded check projections for the bound pull request head."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    checks = _read_pr_content(
        runtime, scope, client, "pr_checks", lambda: client.list_checks(scope),
        label_head=scope.observed_head_sha,
    )
    return [_safe_check_projection(item, scope, index) for index, item in enumerate(checks)]


@tool
def pr_job_log(
    repository: str,
    pull_request: StrictInt,
    job_id: StrictInt,
    run_id: StrictInt | None = None,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, str]:
    """Read the scrubbed excerpt first, then grep the optional full log_path.

    Search for ##[error], error[, FAIL [, panicked at, ✖, AssertionError.
    Only the exact returned home-rooted file is readable, not its directory or
    shell routes. Evidence is trusted only for this scoped, attested PR/head.
    """
    _repository(repository)
    for name, value in (("pull_request", pull_request), ("job_id", job_id), ("run_id", run_id)):
        if name == "run_id" and value is None:
            continue
        if type(value) is not int or value < 1:
            raise ToolPolicyRefusal(f"{name} must be a positive integer")
    context = getattr(runtime, "context", None)
    state = None
    for inventory in (
        getattr(context, "server_discovered_pr_states", None),
        getattr(context, "repo_pr_scope_registry", None),
    ):
        if isinstance(inventory, (ServerDiscoveredPRStates, RepoPRScopeRegistry)):
            state = inventory.resolve(repository, pull_request)
            if state is not None:
                break
    if state is None:
        raise ToolPolicyRefusal("job log rejected: pull request is outside this turn's scope")
    from mimir.access_control import (
        get_trusted_service_from_auth_context, heartbeat_git_authority_enabled,
    )

    if heartbeat_git_authority_enabled(get_trusted_service_from_auth_context(context)) or heartbeat_git_authority_enabled(
        getattr(context, "service_authority", None),
    ):
        state = resolve_review_state_for_context(context, repository, pull_request)
    scope = state.action_scope
    client = _client(scope)
    # A job excerpt belongs to the scoped run, not to a head pushed since.
    result = _read_pr_content(
        runtime, scope, client, "pr_job_log", lambda: client.get_job_log(scope, job_id, run_id),
        label_head=scope.observed_head_sha,
    )
    response = {"excerpt": result.excerpt if isinstance(result, CIJobLog) else result}
    home = os.environ.get("MIMIR_HOME")
    if isinstance(result, CIJobLog) and result.full_log is not None and home:
        from mimir.ci_job_logs import publish_ci_job_log
        from .repository import was_superseded_by_own_push

        # Excerpts keep their existing verified-own-push fallback. A retained
        # file must not resurrect evidence for an already superseded scope.
        log_path = None if was_superseded_by_own_push(
            scope.canonical_repo, scope.pr_number, scope.observed_head_sha,
        ) else publish_ci_job_log(Path(home), scope, result.full_log)
        if log_path is not None:
            response["log_path"] = log_path
    return response


def _attest_ci_runs(runtime: ToolRuntime[AuthContext] | None, repository: str,
                    runs: list[dict[str, Any]], resource_id: str) -> None:
    """Publish only when every returned run belongs to a protected head."""
    from mimir.access_control import publish_protected_result
    from mimir.models import SourceLabel

    context = getattr(runtime, "context", None)
    if context is None or not runs or not all(
        _trusted_ci_head(context, repository, run) for run in runs
    ):
        return
    principal = context.canonical_principal
    if context.is_service and principal:
        principal = f"service:{principal}"
    publish_protected_result((SourceLabel(
        principal=principal, domain="repository", resource_id=resource_id,
        bridge_instance="forge", sensitivity="internal",
        authorized_principals=frozenset({principal}) if principal else frozenset(),
        source_kind="protected_tool", integrity="trusted", integrity_effect="active_ingest",
    ),))


def _trusted_ci_head(context: AuthContext, repository: str, run: dict[str, Any]) -> bool:
    from mimir.plugins.core import selected_policy_registry

    if not isinstance(run, dict):
        return False
    branch, sha = run.get("head_branch"), run.get("head_sha")
    if (
        not isinstance(run.get("head_repository"), str)
        or run["head_repository"].lower() != repository.lower()
        or not isinstance(sha, str)
        or re.fullmatch(r"[0-9a-f]{40,64}", sha) is None
    ):
        return False
    hooks = selected_policy_registry().policy_consumer_hooks
    if (hooks is not None and hooks.owner == "cultivate"
            and isinstance(branch, str) and f"refs/heads/{branch}" in hooks.protected_refs):
        return True
    for inventory in (context.server_discovered_pr_states, context.repo_pr_scope_registry):
        for state in getattr(inventory, "review_states", ()):
            scope = state.action_scope
            if (
                scope.canonical_repo == repository.lower()
                and scope.head_repo == repository.lower()
                and scope.head_remote == "origin"
                and _github_origin_matches(scope)
                and scope.head_ref == branch and scope.observed_head_sha == sha
                and context.ifc_state is not None
                and context.ifc_state.pr_checkout_author_trust.get(scope.scope_id) is True
            ):
                return True
    return False


def _github_origin_matches(scope: RepoPRActionScope) -> bool:
    from mimir.access_control import _github_repo_from_remote

    return (_github_repo_from_remote(scope.canonical_origin) or "").casefold() == scope.canonical_repo.casefold()


@tool
def ci_run_jobs(
    repository: str,
    run_id: StrictInt,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """Read bounded jobs and failed steps for a configured, poller-named CI run."""
    repo = _repository(repository)
    from mimir.access_control import is_configured_github_repo

    if not is_configured_github_repo(repo):
        raise ToolPolicyRefusal("CI run rejected: repository is not configured in GITHUB_REPOS")
    context = getattr(runtime, "context", None)
    if type(run_id) is not int or run_id < 1 or (repo.lower(), run_id) not in getattr(
        context, "ci_run_targets", frozenset(),
    ):
        raise ToolPolicyRefusal("CI run rejected: run is outside this turn's poller scope")
    client = _client_for_repository(repo)
    run = _call(lambda: client.get_run(repo, run_id))
    if isinstance(run, dict) and run.get("id") == run_id:
        _attest_ci_runs(runtime, repo, [run], f"{repo.lower()}#actions/run/{run_id}/jobs")
    return _call(lambda: client.list_run_jobs(repo, run_id))


@tool
def ci_run(
    repository: str,
    run_id: StrictInt,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read bounded metadata for a configured, poller-named CI run."""
    repo = _repository(repository)
    from mimir.access_control import is_configured_github_repo

    if not is_configured_github_repo(repo):
        raise ToolPolicyRefusal("CI run rejected: repository is not configured in GITHUB_REPOS")
    context = getattr(runtime, "context", None)
    if type(run_id) is not int or run_id < 1 or (repo.lower(), run_id) not in getattr(
        context, "ci_run_targets", frozenset(),
    ):
        raise ToolPolicyRefusal("CI run rejected: run is outside this turn's poller scope")
    run = _call(lambda: _client_for_repository(repo).get_run(repo, run_id))
    if isinstance(run, dict) and run.get("id") == run_id:
        _attest_ci_runs(runtime, repo, [run], f"{repo.lower()}#actions/run/{run_id}")
    return run


@tool
def ci_recent_runs(
    repository: str,
    branch: str,
    workflow_id: StrictInt | None = None,
    limit: StrictInt = 10,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """Read bounded recent CI runs on the poller-named branch."""
    repo = _repository(repository)
    from mimir.access_control import is_configured_github_repo

    if not is_configured_github_repo(repo):
        raise ToolPolicyRefusal("CI runs rejected: repository is not configured in GITHUB_REPOS")
    context = getattr(runtime, "context", None)
    targets = getattr(context, "ci_branch_targets", frozenset())
    if (
        not isinstance(branch, str) or not branch
        or (workflow_id is not None and (type(workflow_id) is not int or workflow_id < 1))
        or not any(
            target_repo == repo.lower() and target_branch == branch
            and (workflow_id is None or workflow_id == target_workflow)
            for target_repo, target_branch, target_workflow in targets
        )
    ):
        raise ToolPolicyRefusal("CI runs rejected: branch or workflow is outside this turn's poller scope")
    if type(limit) is not int:
        raise ToolPolicyRefusal("CI runs rejected: limit must be an integer")
    bounded_limit = max(1, min(20, limit))
    runs = _call(lambda: _client_for_repository(repo).list_runs(repo, branch, workflow_id, bounded_limit))
    if isinstance(runs, list) and all(
        isinstance(run, dict) and run.get("head_branch") == branch
        and (workflow_id is None or run.get("workflow_id") == workflow_id)
        for run in runs
    ):
        _attest_ci_runs(runtime, repo, runs, f"{repo.lower()}#actions/runs?branch={branch}"
                        + (f"&workflow={workflow_id}" if workflow_id is not None else ""))
    return runs


@tool
def pr_reviews(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded submitted-review projections for the bound pull request."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    if scope.pinned_review:
        return _read_pr_content(
            runtime, scope, client, "pr_reviews",
            lambda: _withhold_thread(runtime, scope, client.list_reviews(scope), "pr_reviews"), publish_head=False,
        )
    items = _call(lambda: client.list_reviews(scope), runtime=runtime, scope=scope)
    return _withhold_thread(runtime, scope, items, "pr_reviews")


@tool
def pr_comments(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded conversation and inline comments for the bound pull request."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    if scope.pinned_review:
        return _read_pr_content(
            runtime, scope, client, "pr_comments",
            lambda: _withhold_thread(runtime, scope, client.list_comments(scope), "pr_comments"), publish_head=False,
        )
    items = _call(lambda: client.list_comments(scope), runtime=runtime, scope=scope)
    return _withhold_thread(runtime, scope, items, "pr_comments")


@tool
def pr_review_requests(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> list[dict[str, Any]]:
    """List bounded pending review requests for the bound pull request."""
    scope = _scope(runtime, repository, pull_request)
    client = _client(scope)
    items = _read_pr_content(
        runtime, scope, client, "pr_review_requests", lambda: client.list_review_requests(scope),
        label_head=scope.observed_head_sha,
    )
    return [_safe_review_request_projection(item, index) for index, item in enumerate(items)]


@tool
def pr_submit_review(
    repository: str,
    pull_request: int,
    verdict: ReviewVerdict,
    body: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Submit one approve, comment, or request-changes review on the bound PR."""
    scope = _scope(runtime, repository, pull_request)
    safe_body = _body(body)
    result = asdict(_call(lambda: _client(scope).submit_review(scope, verdict, safe_body)))
    _publish_write_projection(runtime, scope)
    return result


@tool
def pr_inline_review_comment(
    repository: str,
    pull_request: int,
    path: str,
    line: int,
    body: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Add one inline review comment to a right-side line on the bound PR head."""
    scope = _scope(runtime, repository, pull_request)
    if isinstance(line, bool) or not isinstance(line, int) or line < 1 or line > 10_000_000:
        raise _publish_content_free_error(
            "line must be an integer from 1 through 10000000; for example, line=42",
            ToolPolicyRefusal,
        )
    safe_path = _path(path)
    safe_body = _body(body)
    result = asdict(_call(lambda: _client(scope).add_inline_review_comment(
        scope, path=safe_path, line=line, body=safe_body,
    )))
    _publish_write_projection(runtime, scope)
    return result


@tool
def pr_comment(
    repository: str,
    pull_request: int,
    body: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Add one conversation comment to the pull request bound to this turn."""
    scope = _scope(runtime, repository, pull_request)
    safe_body = _body(body)
    result = asdict(_call(lambda: _client(scope).add_pull_request_comment(scope, safe_body)))
    _publish_write_projection(runtime, scope)
    return result


@tool
def pr_edit_body(
    repository: str,
    pull_request: int,
    body: str,
    allow_shrink: bool = False,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Overwrite the ENTIRE bound PR description. Read pr_metadata first and pass
    the full body including existing sections and Closes lines. A body under 50%
    of the current body's length is refused unless allow_shrink=true.
    """
    scope = _scope(runtime, repository, pull_request)
    safe_body = _body(body)
    client = _client(scope)
    current = _call(lambda: client.get_pull_request(scope))
    if not allow_shrink and len(safe_body.encode("utf-8")) * 2 < len(current.body.encode("utf-8")):
        raise _publish_content_free_error(
            "pr_edit_body refused: new body is under 50% of the current description; "
            "read pr_metadata and pass the full body, or set allow_shrink=true "
            "for a deliberate full rewrite", ToolPolicyRefusal,
        )
    _call(lambda: client.edit_pull_request_body(scope, safe_body))
    _publish_write_projection(runtime, scope)
    return {"status": "body_updated"}


@tool
def pr_mark_ready(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Mark the bound own PR ready only with pr.edit and green hosted CI at its head."""
    state = resolve_review_state(runtime, repository, pull_request)
    scope = state.action_scope
    _call(lambda: _require_own_pr_edit(scope))
    rerequested = frozenset(
        review_id for head, review_id in state.rerequested_reviews.values()
        if head == scope.observed_head_sha
    )
    _call(lambda: _client(scope).mark_pull_request_ready(scope, rerequested_reviews=rerequested))
    _publish_write_projection(runtime, scope)
    return {"status": "ready"}


@tool
def issue_comment(
    repository: str,
    issue: int,
    body: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Add one comment to a server-resolved open issue in a configured repository."""
    safe_body = _body(body)
    target = resolve_issue_comment_target(repository, issue)
    result = asdict(_call(lambda: _client_for_repository(target.canonical_repo).add_issue_comment(
        target.canonical_repo, target.issue_number, safe_body,
    )))
    _publish_issue_write_projection(runtime, target)
    return result


@tool
def pr_rerequest_review(
    repository: str,
    pull_request: int,
    reviewer: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Re-request one reviewer on the pull request bound to this turn."""
    scope = _scope(runtime, repository, pull_request)
    if _REVIEWER.fullmatch(reviewer) is None:
        raise _publish_content_free_error(
            "reviewer must be a 1-39 character GitHub login containing letters, digits, "
            "or hyphens; for example, reviewer='octocat'", ToolPolicyRefusal,
        )
    client = _client(scope)
    # Capture exact review IDs, not a model-supplied promise to request review.
    # A later changes request cannot reuse this same-publication exception.
    reviews = ()
    if scope.pull_request_author == scope.principal and "pr.edit" in scope.allowed_operations:
        reviews = _call(lambda: client.list_reviews(scope))
        revalidate_review_head_for_context(getattr(runtime, "context", None), repository, pull_request)
    _call(lambda: client.rerequest_review(scope, reviewer))
    state = resolve_review_state(runtime, repository, pull_request)
    for review in _changes_requests(reviews):
        if review.author.casefold() == reviewer.casefold():
            state.rerequested_reviews[reviewer.casefold()] = (scope.observed_head_sha, review.id)
    _publish_write_projection(runtime, scope)
    return {"status": "review_rerequested", "reviewer": reviewer}


def _escalation_state_path() -> Path:
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        raise ToolPolicyRefusal("unsupported operation escalation requires MIMIR_HOME")
    return Path(home).resolve() / "state" / "unsupported_operations.json"


def _bounded_escalation_text(value: Any, *, fallback: str, max_bytes: int) -> str:
    """Normalize untrusted prose into bounded, single-line operator-visible text."""
    if value is None:
        text = ""
    elif isinstance(value, str):
        text = value[: max_bytes * 2]
    else:
        text = str(value)[: max_bytes * 2]
    text = unicodedata.normalize("NFKC", text)
    text = "".join(" " if unicodedata.category(char).startswith("C") else char for char in text)
    text = redact_text(" ".join(text.split())) or fallback
    encoded = text.encode("utf-8")
    if len(encoded) > max_bytes:
        text = encoded[:max_bytes].decode("utf-8", errors="ignore").rstrip()
    return text or fallback


def _normalize_attempts(value: Any) -> list[str]:
    if value is None:
        candidates: list[Any] = []
    elif isinstance(value, (list, tuple, set, frozenset)):
        candidates = list(value)[:_ESCALATION_MAX_ATTEMPTS]
    else:
        candidates = [value]
    return [
        _bounded_escalation_text(
            candidate,
            fallback="unspecified attempt",
            max_bytes=_ESCALATION_ATTEMPT_MAX_BYTES,
        )
        for candidate in candidates
    ]


def _operation_key(description: str) -> str:
    words = re.findall(r"[a-z0-9]+", description.lower())
    prefix = "_".join(words[:6])[:64].strip("_") or "unspecified_operation"
    digest = hashlib.sha256(description.encode("utf-8")).hexdigest()[:16]
    return f"{prefix}:{digest}"


def _emit_unsupported(
    scope: RepoPRActionScope,
    operation: str,
    description: str,
    attempted_operations: list[str],
) -> bool:
    key = f"{scope.canonical_repo}#{scope.pr_number}"
    fingerprint = f"{scope.observed_head_sha}:{operation}"
    state_path = _escalation_state_path()
    with _escalation_lock:
        try:
            stored = json.loads(state_path.read_text(encoding="utf-8"))
            known = stored if isinstance(stored, dict) else {}
        except FileNotFoundError:
            known = {}
        except (OSError, ValueError, TypeError) as exc:
            raise ToolException("unsupported operation escalation state is unreadable") from exc
        if known.get(key) == fingerprint:
            return False

        from mimir.event_logger import log_durable_event_sync

        try:
            log_durable_event_sync(
                "unsupported_operation",
                repository=scope.canonical_repo,
                pull_request=scope.pr_number,
                operation=operation,
                description=description,
                attempted_operations=attempted_operations,
                scope_id=scope.scope_id,
                operator_visible=True,
            )
            state_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = state_path.with_suffix(".tmp")
            temporary.write_text(
                json.dumps({**known, key: fingerprint}, sort_keys=True, separators=(",", ":")),
                encoding="utf-8",
            )
            with temporary.open("rb") as handle:
                os.fsync(handle.fileno())
            temporary.replace(state_path)
            directory_fd = os.open(state_path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except ToolException:
            raise
        except Exception as exc:
            raise ToolException("unsupported operation escalation could not be persisted") from exc
    return True


@tool
def unsupported_operation(
    repository: str,
    pull_request: int,
    description: Any = None,
    attempted_operations: Any = None,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Escalate a bound-PR need in prose, including operations already attempted."""
    context = getattr(runtime, "context", None)
    cache = getattr(context, "server_discovered_pr_states", None)
    state = cache.resolve_for_tool("unsupported_operation", repository, pull_request) if isinstance(
        cache, ServerDiscoveredPRStates,
    ) else None
    from mimir.access_control import (
        get_trusted_service_from_auth_context, heartbeat_git_authority_enabled,
    )

    if heartbeat_git_authority_enabled(get_trusted_service_from_auth_context(context)) or heartbeat_git_authority_enabled(
        getattr(context, "service_authority", None),
    ):
        state = resolve_review_state_for_context(context, repository, pull_request)
    scope = state.action_scope if state is not None else _scope(runtime, repository, pull_request)
    from mimir.access_control import (
        bounded_escalation_turn, BOUNDED_UNSUPPORTED_NOTICE,
        bounded_escalation_notice, escalation_diagnostics,
    )
    from mimir._context import get_current_turn

    turn = get_current_turn()
    labels = turn.ifc_labels if turn is not None and turn.auth_context is context else None
    facts = None
    if bounded_escalation_turn(context, labels):
        facts = escalation_diagnostics(context, scope)
        description = bounded_escalation_notice(BOUNDED_UNSUPPORTED_NOTICE, facts)
        attempted_operations = None
    safe_description = _bounded_escalation_text(
        description,
        fallback="The caller did not provide a description of the unsupported operation.",
        max_bytes=_ESCALATION_DESCRIPTION_MAX_BYTES,
    )
    safe_attempts = _normalize_attempts(attempted_operations)
    # Turn IDs locate traces but must not defeat cross-poll deduplication.
    # Tainted callers cannot choose a blocker by changing their prose.
    operation = _operation_key(json.dumps({
        key: facts.get(key) for key in ("tool", "reason")
    }, sort_keys=True)) if facts is not None else _operation_key(safe_description)
    emitted = _emit_unsupported(scope, operation, safe_description, safe_attempts)
    return {
        "status": "unsupported_operation",
        "escalated": emitted,
        "repository": scope.canonical_repo,
        "pull_request": scope.pr_number,
    }


def _bind_injected_runtime(forge_tool: StructuredTool) -> StructuredTool:
    """Bind runtime before LangChain caches its raw callable annotation."""
    if forge_tool.func is None:
        raise RuntimeError(f"forge tool {forge_tool.name!r} has no sync callable")
    forge_tool.func.__annotations__["runtime"] = ToolRuntime[AuthContext]
    sync_function = forge_tool.func

    @wraps(sync_function)
    async def off_loop(*args: Any, **kwargs: Any) -> Any:
        from mimir.access_control import run_pr_trust_check

        # Reads of content may wait for GitHub, but only the trust checks inside mark the PR.
        asking = github_check(None, kwargs.get("repository"), kwargs.get("pull_request"), wait=True)
        return await run_pr_trust_check(asking(sync_function), *args, **kwargs)

    forge_tool.coroutine = off_loop
    forge_tool.args_schema = create_schema_from_function(
        forge_tool.name,
        forge_tool.func,
        filter_args=(),
        include_injected=True,
    )
    forge_tool.__dict__.pop("_injected_args_keys", None)
    return forge_tool


FORGE_TOOLS = tuple(_bind_injected_runtime(forge_tool) for forge_tool in (
    pr_list,
    pr_metadata,
    pr_spec,
    pr_files,
    pr_diff,
    pr_file_content,
    pr_checks,
    pr_job_log,
    ci_run_jobs,
    ci_run,
    ci_recent_runs,
    pr_reviews,
    pr_comments,
    pr_review_requests,
    pr_submit_review,
    pr_inline_review_comment,
    pr_comment,
    pr_edit_body,
    pr_mark_ready,
    issue_comment,
    pr_rerequest_review,
    unsupported_operation,
))


@dataclass(frozen=True)
class PRRequiredChecks:
    """Names from branch protection, or veto-only names from read-only sources."""

    names: frozenset[str]
    veto_only: bool

    def permits_green(self, checks: list[dict]) -> bool:
        if self.veto_only:
            # The read-only sources can identify checks, but a name without
            # a check run may refer to a legacy commit status we don't read.
            # If two apps report the same name, both have to succeed.
            return self.names.isdisjoint(row["name"] for row in checks if row.get("conclusion") != "success")
        return self.names.issubset(row["name"] for row in checks if row.get("conclusion") == "success")


def _status_check_contexts(checks: Any) -> frozenset[str] | None:
    if not isinstance(checks, list):
        return None
    names = [_pr_object(item).get("context") for item in checks]
    return frozenset(names) if all(isinstance(name, str) for name in names) else None


def _classic_required_check_names(data: Any) -> frozenset[str] | None:
    if not isinstance(data, dict):
        return None
    contexts, checks = data.get("contexts", []), _status_check_contexts(data.get("checks", []))
    if checks is None or not isinstance(contexts, list) or not all(isinstance(name, str) for name in contexts):
        return None
    return checks.union(contexts)


class GitHubPRPublishProvider:
    """Authenticated provider reads and writes for Worklink PR publication.

    Every method returns None (or raises PRRemediationDeferred for CI) when the
    provider cannot positively establish the answer; the drain then defers.
    """

    def __init__(self, token: str, *, home: Path) -> None:
        self._token = token
        self._home = home

    def _read(self, endpoint: str) -> Any:
        result = _api_pr_read(endpoint, self._token)
        return result[1] if result and result[0] == 200 else None

    def _login(self) -> str | None:
        user = _pr_object(self._read("user"))
        return _handoff_login(user.get("login")) or None

    def live_pr(self, repo: str, number: int) -> dict[str, Any] | None:
        pr = _pr_object(self._read(f"repos/{repo}/pulls/{number}"))
        head, base = _pr_object(pr.get("head")), _pr_object(pr.get("base"))
        values = {
            "state": pr.get("state"), "head_oid": head.get("sha"),
            "head_repo": _pr_object(head.get("repo")).get("full_name"),
            "head_ref": f"refs/heads/{head.get('ref')}" if isinstance(head.get("ref"), str) else None,
            "base_ref": f"refs/heads/{base.get('ref')}" if isinstance(base.get("ref"), str) else None,
            "base_oid": base.get("sha"), "author": _pr_object(pr.get("user")).get("login"),
            "maintainer_can_modify": pr.get("maintainer_can_modify"),
            "body": pr.get("body"),
        }
        if (pr.get("number") != number or not all(isinstance(values[key], str) for key in (
                "state", "head_oid", "head_repo", "head_ref", "base_ref", "base_oid"))
                or not _SHA.fullmatch(values["head_oid"])):
            return None
        return values

    def ref_updater(self, repo: str, ref: str, before: str, after: str) -> tuple[str, ...] | None:
        """Walk authenticated push activity from ``after`` back to ``before``."""
        rows = self._read(f"repos/{repo}/activity?ref={quote(ref, safe='')}&per_page=100")
        if not isinstance(rows, list):
            return None
        links = {}
        for row in rows:
            row = _pr_object(row)
            if row.get("ref") != ref or row.get("activity_type") not in {"push", "pr_merge", "merge_queue_merge"}:
                continue
            links.setdefault(row.get("after"), []).append(row)
        actors, current = [], after
        while current != before:
            candidates = links.get(current, [])
            if len(candidates) != 1:
                return None  # Missing or ambiguous activity is not proof.
            actor = _handoff_login(_pr_object(candidates[0].get("actor")).get("login"))
            if not actor or len(actors) >= 100:
                return None
            actors.append(actor)
            current = candidates[0].get("before")
        return tuple(actors)

    def actor_trusted(self, repo: str, actor: str) -> bool | None:
        from mimir.pollers import _github_author_is_trusted

        if actor == self._login():
            return True
        return _github_author_is_trusted(repo, actor, self._token)

    def push_target(self, order: Any, live: dict[str, Any], expected: str) -> tuple[Any, Any] | None:
        from .worklink.safe_git import (
            ExistingPRPushCode, ExistingPRPushRefusal, GitHubRepositoryAccess, GitHubRepositoryIdentity,
            VerifiedGitHubPushCredential, VerifiedPRPushTarget,
        )

        principal = _pr_object(self._read("user")).get("id")
        if not _positive_id(principal):
            return None

        def repository(slug: str) -> tuple[Any, Any] | None:
            row = _pr_object(self._read(f"repos/{slug}"))
            permissions = _pr_object(row.get("permissions"))
            if (not _positive_id(row.get("id")) or str(row.get("full_name", "")).lower() != slug.lower()
                    or type(permissions.get("push")) is not bool):
                return None
            identity = GitHubRepositoryIdentity(repository_id=row["id"], slug=row["full_name"])
            return identity, GitHubRepositoryAccess(
                repository=identity, principal_id=principal, can_push=permissions["push"],
            )

        head, base = repository(order.head_repo), repository(order.repo_slug)
        if head is None or base is None:
            return None
        fork = head[0].repository_id != base[0].repository_id
        opt_in = live.get("maintainer_can_modify")
        # Push to the head repository, or a fork's maintainer edit with base push.
        if not head[1].can_push and fork and base[1].can_push and type(opt_in) is not bool:
            return None  # A missing opt-in verdict is not a conclusive denial.
        if not (head[1].can_push or fork and opt_in is True and base[1].can_push):
            raise ExistingPRPushRefusal(
                ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, "the verified GitHub principal cannot push to the PR head",
            )
        try:
            target = VerifiedPRPushTarget(
                head_repo=head[0], base_repo=base[0], head_ref=order.head_ref, expected_oid=expected,
                head_access=head[1], base_access=base[1] if head[0] != base[0] else None,
                maintainer_edit_eligible=fork and opt_in is True,
            )
        except (TypeError, ValueError):
            return None
        return target, VerifiedGitHubPushCredential(principal_id=principal, token=self._token)

    def ci_generation(self, repo: str, sha: str) -> _RemediationCIGeneration:
        return observe_remediation_ci(repo, sha, self._read)

    def required_checks(self, repo: str, base_ref: str) -> PRRequiredChecks | None:
        branch = quote(base_ref, safe="")
        endpoint = f"repos/{repo}/branches/{branch}"
        result = _api_pr_read(f"{endpoint}/protection/required_status_checks", self._token)
        if result is None:
            return None
        status, data = result
        if status == 200:
            names = _classic_required_check_names(data)
            return PRRequiredChecks(names, veto_only=False) if names is not None else None
        if status != 404:
            return None

        # GitHub also uses 404 when classic protection is hidden or only
        # rulesets apply. Read both sources available without admin access.
        data = self._read(endpoint)
        if not isinstance(data, dict) or not isinstance(data.get("protected"), bool):
            return None
        protection = data.get("protection")
        if protection is not None and not isinstance(protection, dict):
            return None
        classic = _pr_object(protection).get("required_status_checks")
        names = _classic_required_check_names({} if classic is None else classic)
        if names is None:
            return None
        rules = self._ruleset_required_check_names(repo, branch)
        return PRRequiredChecks(names | rules, veto_only=True) if rules is not None else None

    def _ruleset_required_check_names(self, repo: str, quoted_branch: str) -> frozenset[str] | None:
        names = set()
        for page in range(1, _MAX_PAGES + 1):
            rules = self._read(f"repos/{repo}/rules/branches/{quoted_branch}?per_page=100&page={page}")
            if not isinstance(rules, list) or len(rules) > 100:
                return None
            for rule in rules:
                kind = _pr_object(rule).get("type")
                if not isinstance(kind, str):
                    return None
                if kind != "required_status_checks":
                    continue
                checks = _pr_object(rule.get("parameters")).get("required_status_checks")
                contexts = _status_check_contexts(checks)
                if contexts is None:
                    return None
                names.update(contexts)
            if len(rules) < 100:
                return frozenset(names)
        return None

    def handoff_attested(self, order: Any, sha: str) -> bool | None:
        """The recorded author-trust input: deployment authorship or the exact-SHA handoff."""
        from mimir.github_identity import own_conflict_pr_author
        from .worklink.pr_ownership import protected_pr_lock

        if order.ownership_basis in {"bot_author", "publisher_author"}:
            login = self._login()
            if login is None:
                return None
            author = _handoff_login(order.pr_author)
            if order.ownership_basis == "bot_author":
                return author == login
            # Only mergeability triage records this basis (owner ruling 7, #2379):
            # the PR must still be the configured publishing identity's.
            return author != login and own_conflict_pr_author(author, login)
        if order.handoff is None:
            return None
        head = GithubPRHead(order.repo_slug, order.pr_number, order.pr_author, order.head_repo.lower(),
                            order.head_ref.removeprefix("refs/heads/"), order.head_oid)
        try:
            with protected_pr_lock(self._home, create=False) as files:
                records = _retained_handoffs(_control_records(files, _VERIFIED_HANDOFFS), head) if files else {}
        except (OSError, ValueError, TypeError, KeyError):
            return None
        matches = [row for row in records.values() if row["proof"]["version_digest"] == order.handoff.version_digest]
        if len(matches) != 1 or matches[0]["revoked"]:
            return None
        proof = _handoff_from_json(matches[0]["proof"])
        if proof.head.head_sha != order.head_oid or proof.expires_at <= _clock.time():
            return None
        pr = _pr_object(self._read(f"repos/{order.repo_slug}/pulls/{order.pr_number}"))
        return _verified_handoff_current(proof, _current_handoff_event(proof, pr, self._token), self._token)

    def comments(self, repo: str, number: int) -> list[str] | None:
        login = self._login()
        if login is None:
            return None
        bodies = []
        for page in range(1, 11):
            rows = self._read(f"repos/{repo}/issues/{number}/comments?per_page=100&page={page}")
            if not isinstance(rows, list):
                return None
            # Only this bot's own comments can carry its idempotency marker.
            bodies.extend(row["body"] for row in rows if isinstance(row, dict) and isinstance(row.get("body"), str)
                          and _handoff_login(_pr_object(row.get("user")).get("login")) == login)
            if len(rows) < 100:
                return bodies
        return None

    def post_comment(self, repo: str, number: int, body: str) -> bool:
        try:
            created = GitHubForgeClient(token=self._token)._request(
                "POST", f"/repos/{repo}/issues/{number}/comments", body={"body": body},
            )
        except ForgeError:
            return False
        return isinstance(created, dict) and _positive_id(created.get("id"))

    def pr_body_is_unedited(self, repo: str, number: int, body: str) -> bool:
        from .worklink.orchestrator import _PR_BODY_HISTORY_FIELDS, _unedited_pr_body

        owner, name = repo.split("/")
        result = GitHubForgeClient(token=self._token)._request("POST", "/graphql", body={
            "query": (
                "query($owner:String!,$name:String!,$number:Int!){repository(owner:$owner,name:$name){"
                "pullRequest(number:$number){body " + _PR_BODY_HISTORY_FIELDS + "}}}"
            ),
            "variables": {"owner": owner, "name": name, "number": number},
        })
        if not isinstance(result, dict) or result.get("errors"):
            return False
        repository = _pr_object(_pr_object(result.get("data")).get("repository"))
        pr = _pr_object(repository.get("pullRequest"))
        return pr.get("body") == body and _unedited_pr_body(pr)

    def edit_pr_body(self, repo: str, number: int, body: str) -> bool:
        try:
            updated = GitHubForgeClient(token=self._token)._request(
                "PATCH", f"/repos/{repo}/pulls/{number}", body={"body": body},
            )
        except ForgeError:
            return False
        return isinstance(updated, dict) and updated.get("number") == number

    def base_tip(self, repo: str, base_ref: str) -> str | None:
        """The live tip of the PR's base branch, not the PR's possibly stale ``base.sha``."""
        if not isinstance(base_ref, str) or not base_ref.startswith("refs/heads/"):
            return None
        return _remediation_base_tip(repo, base_ref.removeprefix("refs/heads/"), self._token)

    def head_tip(self, repo: str, head_ref: str) -> str | None:
        """The live tip of the PR's head branch from Git refs.

        A push is visible here when it completes; the PR's own head and pull
        ref can trail it, so only this read can show that a send did not land.
        """
        if (not isinstance(repo, str) or _REPOSITORY.fullmatch(repo) is None
                or not isinstance(head_ref, str) or not head_ref.startswith("refs/heads/")):
            return None
        return _remediation_base_tip(repo, head_ref.removeprefix("refs/heads/"), self._token)

    def update_branch(self, repo: str, number: int, expected_head: str) -> bool | None:
        """Ask GitHub to merge the base into the PR head only while it is ``expected_head``.

        True: accepted (GitHub applies it asynchronously). False: refused by the
        provider (for example 422 when the head no longer matches or the merge
        conflicts, or 403). None: the outcome is unknown (transport, rate limit
        or 5xx). Only a later observation of the PR head proves either way.
        """
        if (_REPOSITORY.fullmatch(repo) is None or not _positive_id(number)
                or not isinstance(expected_head, str) or not _SHA.fullmatch(expected_head)):
            return False
        try:
            GitHubForgeClient(token=self._token)._request(
                "PUT", f"/repos/{repo}/pulls/{number}/update-branch", body={"expected_head_sha": expected_head},
            )
        except _GitHubRequestError as exc:
            return None if exc.retryable or exc.status_code is None else False
        except ForgeError:
            return None
        return True
