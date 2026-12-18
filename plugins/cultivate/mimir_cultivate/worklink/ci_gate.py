"""Head-bound draft PR CI observation for Worklink leaf publication."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from io import BytesIO
import json
import random
import re
import subprocess
import time
from typing import Callable, Mapping

from mimir.redaction import redact_text
from mimir.pollers import _github_author_is_trusted
from mimir_cultivate.ci import capture_job_log, clean_log_tail
from mimir_cultivate.review_checks import approval_blocker
from .ci_budget import CIPollBudget

Runner = Callable[..., subprocess.CompletedProcess[str]]
_SHA = re.compile(r"[0-9a-fA-F]{40}")
_SLUG = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_PR = re.compile(r"https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/pull/([1-9][0-9]*)")
_MAX_TRANSIENT_FAILURES = 10
# Classify forge diagnostics only at the read boundary, never integrity errors.
_PERMANENT_FORGE_READ = re.compile(
    r"\b(?:401|403|404)\b|\bnot found\b|\bbad credentials\b"
    r"|\b(?:requires?|required) authentication\b|\bauthentication required\b"
    r"|\bforbidden\b|\bresource not accessible\b",
    re.IGNORECASE,
)
_HTTP_STATUS = re.compile(r"^HTTP/\d(?:\.\d+)? (\d{3})(?:\s|$)")
_RATE_LIMIT = re.compile(r"rate[\s_-]*limit|too many requests|abuse detection", re.I)
_MAX_RATE_LIMIT_SLEEP = 3600
QUEUED_JOB_TOO_YOUNG = "CI job has not been queued for the required time"


class _TransientForgeReadError(RuntimeError):
    """A failed or malformed forge read, not a verified integrity violation."""


class _RateLimited(_TransientForgeReadError):
    def __init__(self, retry_at: float, *, reset_at: float | None = None):
        self.retry_at = retry_at
        self.reset_at = datetime.fromtimestamp(reset_at or retry_at, UTC).isoformat()
        self.retry_time = datetime.fromtimestamp(retry_at, UTC).isoformat()
        super().__init__(f"CI GitHub read rate-limited; retry at {self.retry_time}")


class _CIStateChanged(RuntimeError):
    """Consumed CI changed during a read; the next ordinary poll retries."""


CI_YIELD_OUTCOMES = frozenset({"review_changes_requested", "ci_starved_exhausted"})
CI_EXACT_HEAD_OUTCOMES = frozenset({"pr_closed_or_merged", "ready_actor_unattested"})


class _CIMergeHandoff(RuntimeError):
    """Stop CI mutation; only merge reconciliation may act on this observation."""

    def __init__(self, outcome: str, reason: str):
        super().__init__(reason)
        self.outcome = outcome


class _CIWaitExpired(RuntimeError):
    """The budget elapsed between reads, without a failed forge request."""


@dataclass(frozen=True)
class StarvedCheck:
    name: str
    run_id: int
    job_id: int
    queued_duration_s: float | None


@dataclass
class StarvedReruns:
    """Per-head accounting, retained across other infrastructure rerun waits."""

    counts: dict[str, int] = field(default_factory=dict)
    observed_jobs: set[int] = field(default_factory=set)
    rerun_jobs: set[int] = field(default_factory=set)
    history: dict[str, StarvedCheck] = field(default_factory=dict)


@dataclass(frozen=True)
class CIResult:
    outcome: str  # Includes the terminal review_changes_requested and ci_starved_exhausted outcomes.
    reason: str
    checks: tuple[tuple[str, str], ...] = ()
    excerpt: str = ""
    rerun_ids: tuple[int, ...] = ()
    starved: tuple[StarvedCheck, ...] = ()
    merge_handoff: str | None = None


def _starved_reason(items: tuple[StarvedCheck, ...]) -> str:
    return "; ".join(
        f"{item.name} (run {item.run_id}, cancelled"
        + (f" after being queued {item.queued_duration_s:g}s" if item.queued_duration_s is not None else "")
        + ")" for item in items
    )


def _http_parts(stdout: str) -> tuple[int | None, dict[str, str], int]:
    status = _HTTP_STATUS.match(stdout)
    end = re.search(r"\r?\n\r?\n", stdout[:65536]) if status else None
    if end is None:
        return None, {}, 0
    headers = {}
    for line in stdout[:end.start()].splitlines()[1:]:
        name, separator, value = line.partition(":")
        if separator:
            headers[name.lower()] = value.strip()
    return int(status[1]), headers, end.end()


def _rate_limit(status: int | None, headers: Mapping[str, str], detail: str) -> _RateLimited | None:
    retry_after = headers.get("retry-after")
    primary = headers.get("x-ratelimit-remaining") == "0"
    # GraphQL can report a rate-limit error in a successful HTTP envelope.
    if status != 429 and not (status in (None, 200, 403) and (primary or retry_after or _RATE_LIMIT.search(detail))):
        return None
    now = time.time()
    reset = None
    reset_header = headers.get("x-ratelimit-reset", "")
    # Secondary limits may advertise the unrelated primary window's reset.
    if (primary or not retry_after) and re.fullmatch(r"\d{1,11}", reset_header):
        reset = float(reset_header)
    if retry_after:
        try:
            retry = (now + int(retry_after) if re.fullmatch(r"\d{1,11}", retry_after)
                     else parsedate_to_datetime(retry_after).timestamp())
            reset = max(reset or 0, retry)
        except (ValueError, TypeError, OverflowError, OSError):
            pass  # Fall back to GitHub's recommended minute for secondary limits.
    delay = max(1, reset - now) if reset is not None else 60
    return _RateLimited(now + min(_MAX_RATE_LIMIT_SLEEP, delay + random.uniform(0.1, 1)), reset_at=reset)


@dataclass
class CIReadSession:
    """One observation's conditional cache and admission to the host's budget."""

    run: Runner
    budget: CIPollBudget
    until: Callable[[], float] | None = None
    stopped: Callable[[], bool] = lambda: False
    pages: dict[str, tuple[str, object, bool]] = field(default_factory=dict)

    def admit(self, timeout: float) -> float:
        while True:
            remaining = self.until() if self.until else timeout
            if remaining <= 0 or self.stopped():
                raise _CIWaitExpired
            delay, retry_at = self.budget.reserve()
            if retry_at:
                raise _RateLimited(retry_at)
            if not delay:
                remaining = self.until() if self.until else timeout
                if remaining <= 0:
                    raise _CIWaitExpired
                return min(timeout, remaining)
            time.sleep(min(delay, remaining, 1))

    def __call__(self, args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        return self.run(args, **kwargs)


async def _sleep_until_retry(exc: _RateLimited, *, deadline: float, stopped: Callable[[], bool]) -> None:
    until = min(deadline, time.monotonic() + max(0, exc.retry_at - time.time()))
    while not stopped() and (remaining := until - time.monotonic()) > 0:
        await asyncio.sleep(min(10, remaining))


def _raise_rate_limit(
    run: Runner, status: int | None, headers: Mapping[str, str], detail: str,
) -> None:
    if status is None and (reported := re.search(r"\bHTTP(?:/\d(?:\.\d+)?)?\s+(\d{3})\b", detail)):
        status = int(reported[1])
    limited = _rate_limit(status, headers, detail)
    if limited is not None:
        if isinstance(run, CIReadSession):
            run.budget.defer(limited.retry_at)
        raise limited


def _response(
    run: Runner, args: list[str], *, expected: tuple[int, ...] = (),
) -> tuple[int | None, dict[str, str], str]:
    try:
        timeout = run.admit(30) if isinstance(run, CIReadSession) else 30
        result = run([*args[:2], "--include", "--hostname", "github.com", *args[2:]], timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise _TransientForgeReadError("CI forge read timed out") from exc
    except (TimeoutError, ConnectionError) as exc:
        raise _TransientForgeReadError("CI forge read failed: " + redact_text(str(exc))[:500]) from exc
    stdout, stderr = result.stdout or "", result.stderr or ""
    status, headers, offset = _http_parts(stdout)
    body = stdout[offset:]
    if status in expected:
        return status, headers, body
    if result.returncode != 0 or (status is not None and status >= 300):
        detail = (stderr or body)[:500]
        _raise_rate_limit(run, status, headers, stderr[:4000] + "\n" + body[:4000])
        error = "CI forge read failed: " + redact_text(detail or f"HTTP {status}")
        # An unsuccessful read is not a CI conclusion. Retry even unknown forge
        # diagnostics, but preserve explicit authentication/access refusals.
        if status not in (401, 403, 404) and not _PERMANENT_FORGE_READ.search(detail):
            raise _TransientForgeReadError(error)
        raise RuntimeError(error)
    return status, headers, body


def _decode(run: Runner, body: str, headers: Mapping[str, str]) -> object:
    try:
        data = json.loads(body)
    except (ValueError, TypeError) as exc:
        raise _TransientForgeReadError("CI forge response is malformed: " + str(exc)[:200]) from exc
    if isinstance(data, Mapping) and data.get("errors"):
        detail = str(data["errors"])
        _raise_rate_limit(run, None, headers, detail)
        raise _TransientForgeReadError("CI GraphQL response contains errors: " + redact_text(detail)[:500])
    return data


def _json(run: Runner, args: list[str]) -> object:
    _, headers, body = _response(run, args)
    return _decode(run, body, headers)


def _pages(run: Runner, endpoint: str, *, conditional: bool = False) -> list[object]:
    pages: list[object] = []
    while True:
        path = endpoint if not pages else f"{endpoint}&page={len(pages) + 1}"
        cache = run.pages if conditional and isinstance(run, CIReadSession) else {}
        saved = cache.get(path)
        flags = ["-H", f"If-None-Match: {saved[0]}"] if saved else []
        status, headers, body = _response(run, ["gh", "api", *flags, path], expected=(304,))
        if status == 304:
            if saved is None:
                raise _TransientForgeReadError("CI forge returned 304 without a matching conditional request")
            _, data, more = saved
            run.budget.reserve(refund=True)
        else:
            data = _decode(run, body, headers)
            # Follow the relation, never an arbitrary URL from the response.
            more = bool(re.search(r';\s*rel="next"', headers.get("link", "")))
            etag = headers.get("etag", "")
            if conditional and isinstance(run, CIReadSession):
                if len(cache) >= 128:
                    cache.clear()
                cache.pop(path, None)
                rows = data.get("check_runs") if isinstance(data, Mapping) else data
                # A 304 may omit Link. A full last page can gain a next page
                # without changing its body, so re-read that boundary page.
                full_last_page = not more and isinstance(rows, list) and len(rows) >= 100
                if not full_last_page and re.fullmatch(r'(?:W/)?"[^"\r\n]+"', etag):
                    cache[path] = (etag, data, more)
        pages.append(data)
        if not more:
            return pages


def _pr_json(run: Runner, pr_url: str, fields: str) -> object:
    match = _PR.fullmatch(pr_url)
    if match is None:
        raise RuntimeError("invalid CI PR identity")
    owner, repo = match[1].split("/")
    query = (
        "query($owner: String!, $repo: String!, $number: Int!) { "
        "repository(owner: $owner, name: $repo) { pullRequest(number: $number) { "
        + fields + " } } }"
    )
    return _json(run, ["gh", "api", "graphql", "-f", f"owner={owner}", "-f", f"repo={repo}",
                       "-F", f"number={match[2]}", "--jq", "if .errors then . else .data.repository.pullRequest end",
                       "-f", f"query={query}"])


def _trusted(run: Runner, repo: str, login: str) -> bool:
    def read(endpoint: str, _token: str, **_kwargs) -> tuple[int, object]:
        status, headers, body = _response(run, ["gh", "api", endpoint], expected=(404,))
        return status, _decode(run, body, headers) if body and status != 404 else None

    try:
        return _github_author_is_trusted(repo, login, "", read=read) is True
    except (_RateLimited, _CIWaitExpired):
        raise
    except (RuntimeError, OSError, subprocess.SubprocessError):
        return False


def _ready_actor(run: Runner, pr_url: str) -> str:
    match = _PR.fullmatch(pr_url)
    if match is None:
        raise RuntimeError("ready PR identity is invalid")
    repo, number = match.groups()
    pages = _pages(run, f"repos/{repo}/issues/{number}/timeline?per_page=100")
    if any(not isinstance(page, list) for page in pages):
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor timeline unavailable")
    transitions = [event for page in pages for event in page
                   if isinstance(event, Mapping) and event.get("event") in {"ready_for_review", "convert_to_draft"}]
    if not transitions or transitions[-1].get("event") != "ready_for_review":
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor could not be established")
    actor = transitions[-1].get("actor")
    login = actor.get("login") if isinstance(actor, Mapping) else None
    if not isinstance(login, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,39}(?:\[bot\])?", login):
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor could not be established")
    if not _trusted(run, repo, login):
        raise _CIMergeHandoff("ready_actor_unattested", f"ready PR actor {login} is not trusted or attestation unavailable")
    return login


_PR_FIELDS = "headRefOid state isDraft mergeable mergeStateStatus baseRefName"


def _pr_state_data(run: Runner, pr_url: str, *, attest_ready: bool = True) -> Mapping:
    data = _pr_json(run, pr_url, _PR_FIELDS)
    if not isinstance(data, dict) or data.get("state") not in ("OPEN", "CLOSED", "MERGED"):
        raise _TransientForgeReadError("CI PR state is unavailable")
    if data["state"] != "OPEN":
        raise _CIMergeHandoff("pr_closed_or_merged", "CI PR is closed or merged")
    draft = data.get("isDraft")
    if not isinstance(draft, bool):
        raise _TransientForgeReadError("CI PR draft state is unavailable")
    sha = data.get("headRefOid")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise _TransientForgeReadError("CI PR head is unavailable")
    return _attest_ready_state(run, pr_url, data) if attest_ready else data


def _attest_ready_state(run: Runner, pr_url: str, data: Mapping) -> Mapping:
    if data["isDraft"]:
        return data
    _ready_actor(run, pr_url)
    # The attestation and the head must describe the same live PR state.
    live = _pr_json(run, pr_url, _PR_FIELDS)
    if isinstance(live, dict) and live.get("state") in ("CLOSED", "MERGED"):
        raise _CIMergeHandoff("pr_closed_or_merged", "CI PR is closed or merged during ready handoff")
    if not isinstance(live, dict) or live.get("state") != "OPEN" or live.get("isDraft") is not False:
        raise RuntimeError("CI PR state changed during ready handoff")
    if live.get("headRefOid") != data["headRefOid"]:
        raise RuntimeError("PR head moved by another actor")
    return live


def _pr_state(run: Runner, pr_url: str) -> tuple[str, bool]:
    data = _pr_state_data(run, pr_url)
    return data["headRefOid"], data["isDraft"]


def _head(run: Runner, pr_url: str) -> str:
    return _pr_state(run, pr_url)[0]


def _changes_requested_at_head(run: Runner, repo: str, number: str, sha: str) -> bool:
    """Attest the latest substantive review per reviewer on the published head."""
    try:
        pages = _pages(run, f"repos/{repo}/pulls/{number}/reviews?per_page=100", conditional=True)
        if any(not isinstance(page, list) for page in pages):
            return False
        latest: dict[str, Mapping] = {}
        # GitHub lists reviews chronologically, including across pages.
        for page in pages:
            for review in page:
                if not isinstance(review, Mapping):
                    return False
                if review.get("state") not in ("APPROVED", "CHANGES_REQUESTED"):
                    continue
                user = review.get("user")
                login = user.get("login") if isinstance(user, Mapping) else None
                if isinstance(login, str) and login:
                    latest[login.casefold()] = review
        reviewers = [
            login for login, review in latest.items()
            if review["state"] == "CHANGES_REQUESTED" and review.get("commit_id") == sha
        ]
        if not reviewers:
            return False
        return any(_trusted(run, repo, login) for login in reviewers)
    except (_RateLimited, _CIWaitExpired):
        raise
    except (RuntimeError, OSError, subprocess.SubprocessError):
        # An unavailable review read confers no authority to yield. Ordinary CI
        # observation remains available and the next poll rechecks reviews.
        return False


def _actions_job_evidence(run: Runner, repo: str, sha: str, check: Mapping) -> tuple[Mapping, Mapping]:
    """Treat details_url only as a hint; attest job/run/head before use."""
    url = check.get("details_url")
    match = re.fullmatch(
        rf"https://github\.com/{re.escape(repo)}/actions/runs/([1-9][0-9]*)/job/([1-9][0-9]*)",
        url, re.I,
    ) if isinstance(url, str) else None
    if not match or check.get("head_sha") != sha or check.get("status") != "completed":
        raise RuntimeError("unsupported Actions URL or mismatched check head")
    run_id, job_id = map(int, match.groups())
    job = _json(run, ["gh", "api", f"repos/{repo}/actions/jobs/{job_id}"])
    workflow = _json(run, ["gh", "api", f"repos/{repo}/actions/runs/{run_id}"])
    if (
        not isinstance(job, Mapping) or not isinstance(workflow, Mapping)
        or job.get("id") != job_id or job.get("run_id") != run_id
        or workflow.get("id") != run_id
        or job.get("head_sha") != sha or workflow.get("head_sha") != sha
        or not isinstance(workflow.get("repository"), Mapping)
        or not isinstance(workflow.get("head_repository"), Mapping)
        or str(workflow["repository"].get("full_name", "")).lower() != repo.lower()
        or str(workflow["head_repository"].get("full_name", "")).lower() != repo.lower()
    ):
        raise RuntimeError("Actions job/run repository or immutable head binding unavailable; operator action required: restore verified Actions identity")
    if job.get("status") != "completed" or job.get("conclusion") != check.get("conclusion"):
        raise _CIStateChanged("CI job changed while reading; next CI poll retries live state")
    return job, workflow


def _actions_job(run: Runner, repo: str, sha: str, check: Mapping) -> int:
    return _actions_job_evidence(run, repo, sha, check)[0]["id"]


def _job_log(run: Runner, repo: str, job_id: int) -> tuple[bytes, str]:
    def inspect(stdout: bytes, stderr: bytes) -> int:
        # Latin-1 preserves the byte offset passed back to the excerpt reader.
        text = stdout.decode("latin-1")
        status, headers, offset = _http_parts(text)
        if status in (403, 429) or status is None and stderr:
            _raise_rate_limit(run, status, headers, stderr.decode("utf-8", "replace") + text[offset:])
        if status is None:
            raise RuntimeError("CI job log response headers unavailable")
        return offset

    timeout = run.admit(15) if isinstance(run, CIReadSession) else 15
    return capture_job_log(repo, job_id, token="", timeout=timeout, limit=2048, inspect_response=inspect)


def _runner_starved(
    job: Mapping, *, cancelled_annotations: Callable[[], bool] | None = None,
) -> bool:
    """Execution evidence wins over absent runner metadata or annotations."""
    steps = job.get("steps")
    if isinstance(steps, list) and any(
        isinstance(step, Mapping) and step.get("conclusion") != "skipped" and (
            step.get("started_at") or step.get("status") in {"in_progress", "completed"}
        ) for step in steps
    ):
        return False
    if cancelled_annotations is None:
        # Reviews need positive evidence that the queued job never acquired a
        # runner. Cancellation recovery also handles GitHub's incomplete data.
        return (
            type(job.get("runner_id")) is int and job["runner_id"] == 0
            and job.get("runner_name") in ("", None)
            and isinstance(steps, list) and all(
                isinstance(step, Mapping)
                and (
                    (step.get("status") == "queued" and step.get("conclusion") is None
                     and step.get("completed_at") is None)
                    or (step.get("status") == "completed" and step.get("conclusion") == "skipped")
                )
                for step in steps
            )
        )
    if not job.get("runner_name") or (
        isinstance(steps, list) and all(isinstance(step, Mapping) for step in steps)
    ):
        return True
    return cancelled_annotations()


def _runner_acquisition_annotation(run: Runner, repo: str, check: Mapping) -> bool:
    # Do not trust check summaries. GitHub supplies acquisition diagnostics as
    # annotations on the already job/head-bound check.
    check_id = check.get("id")
    if type(check_id) is not int or check_id <= 0:
        return False
    pages = _pages(run, f"repos/{repo}/check-runs/{check_id}/annotations?per_page=100")
    if any(not isinstance(page, list) for page in pages):
        raise RuntimeError("CI annotations could not be read completely")
    return any(
        isinstance(annotation, Mapping) and re.search(
            r"not acquired by (?:a )?runner", str(annotation.get("message", "")), re.I,
        ) for page in pages for annotation in page
    )


def queued_runner_starvation_blocker(job: Mapping, *, min_queued_minutes: int, now: datetime) -> str | None:
    """Check live Actions evidence; no workflow timestamp can age a newer job."""
    if job.get("status") != "queued" or job.get("conclusion") is not None:
        return "CI job is no longer queued"
    try:
        if not _runner_starved(job):
            return "CI job has a runner, has run steps, or lacks runner starvation evidence"
    except TypeError:
        return "CI job runner starvation evidence is malformed"
    try:
        created_at = datetime.fromisoformat(job["created_at"].replace("Z", "+00:00"))
        queued_seconds = (now - created_at).total_seconds()
    except (AttributeError, KeyError, TypeError, ValueError):
        return "CI job queue time could not be verified"
    if queued_seconds < min_queued_minutes * 60:
        return QUEUED_JOB_TOO_YOUNG
    return None


def _queued_duration(check: Mapping, job: Mapping, workflow: Mapping) -> float | None:
    """Use job/check queue timestamps, falling back to workflow creation."""
    try:
        queued = job.get("created_at") or check.get("started_at") or workflow.get("created_at")
        ended = job.get("completed_at") or check.get("completed_at")
        return max(0.0, (datetime.fromisoformat(ended.replace("Z", "+00:00"))
            - datetime.fromisoformat(queued.replace("Z", "+00:00"))).total_seconds())
    except (AttributeError, TypeError, ValueError):
        return None


def _head_has_workflow_runs(run: Runner, repo: str, sha: str) -> bool:
    """Runs can precede check creation while Actions waits for a runner."""
    pages = _pages(run, f"repos/{repo}/actions/runs?head_sha={sha}&per_page=100")
    workflows: list[Mapping] = []
    for page in pages:
        if (
            not isinstance(page, Mapping) or not isinstance(page.get("workflow_runs"), list)
            or type(page.get("total_count")) is not int
        ):
            raise _TransientForgeReadError("CI workflow run response is malformed")
        if page["total_count"] != pages[0]["total_count"]:
            raise _CIStateChanged("CI workflow run count changed while reading; next CI poll retries live state")
        for row in page["workflow_runs"]:
            if (
                not isinstance(row, Mapping) or not isinstance(row.get("head_sha"), str)
                or not _SHA.fullmatch(row["head_sha"]) or not isinstance(row.get("event"), str)
            ):
                raise _TransientForgeReadError("CI workflow run response is malformed")
            workflows.append(row)
    if len(workflows) != pages[0]["total_count"]:
        raise _TransientForgeReadError("CI workflow runs could not be read completely")
    # Bind locally too: the server-side head filter is not identity evidence.
    return any(
        row["head_sha"] == sha and row["event"] in {"pull_request", "pull_request_target"}
        for row in workflows
    )


def _snapshot(
    run: Runner, repo: str, pr_url: str, sha: str, *,
    previous_sha: str | None = None, settle_deadline: float = 0,
    recover_cancelled: bool = False,
) -> CIResult:
    if not _SHA.fullmatch(sha) or not _SLUG.fullmatch(repo):
        raise RuntimeError("invalid CI repository or pushed head")
    match = _PR.fullmatch(pr_url)
    if match is None or match[1].casefold() != repo.casefold():
        raise RuntimeError("CI PR repository does not match pushed head repository")

    def head_change(*, check_reviews: bool = False) -> CIResult | None:
        data = _pr_state_data(run, pr_url, attest_ready=not check_reviews)
        head = data["headRefOid"]
        if check_reviews:
            if head == sha and _changes_requested_at_head(run, repo, match[2], sha):
                # Review authority is independent of who marked the PR ready.
                if _pr_state_data(run, pr_url, attest_ready=False)["headRefOid"] != sha:
                    return CIResult("moved", "PR head moved while reading reviews")
                return CIResult("review_changes_requested", "Trusted reviewer requested changes at the published head")
            data = _attest_ready_state(run, pr_url, data)
        if head == sha:
            # Mergeability is consumed live, but only for our authorized head.
            mergeable, state = data.get("mergeable"), data.get("mergeStateStatus")
            if mergeable not in ("MERGEABLE", "CONFLICTING", "UNKNOWN") or state not in (
                "BEHIND", "BLOCKED", "CLEAN", "DIRTY", "DRAFT", "HAS_HOOKS", "UNKNOWN", "UNSTABLE",
            ):
                raise _TransientForgeReadError("CI PR mergeability is unavailable")
            if mergeable == "CONFLICTING":
                return CIResult("conflicting", "PR conflicts with its live base; base integration required")
            if mergeable == "UNKNOWN" or state == "UNKNOWN":
                return CIResult("pending", "PR mergeability is still being computed")
            if state == "DIRTY":
                return CIResult("pending", "PR mergeability fields are not yet consistent")
            return None
        # Only the head replaced by our own push can be propagation lag.
        # Check the absolute deadline on every read, including within a poll.
        if head == previous_sha and time.monotonic() < settle_deadline:
            return CIResult("pending", "PR head push has not yet propagated")
        return CIResult("moved", "PR head moved by another actor; operator action required: reconcile the authorized head")

    if changed := head_change(check_reviews=True):
        return changed
    pages = _pages(run, f"repos/{repo}/commits/{sha}/check-runs?per_page=100", conditional=True)
    status_pages = _pages(run, f"repos/{repo}/commits/{sha}/statuses?per_page=100", conditional=True)
    checks: list[object] = []
    for page in pages:
        if not isinstance(page, Mapping) or not isinstance(page.get("check_runs"), list) or type(page.get("total_count")) is not int:
            raise _TransientForgeReadError("CI check response is malformed")
        checks.extend(page["check_runs"])
        if page["total_count"] != pages[0]["total_count"]:
            raise _CIStateChanged("CI check count changed while reading; next CI poll retries live state")
    if len(checks) != pages[0]["total_count"]:
        raise _TransientForgeReadError("CI checks could not be read completely")
    statuses: list[object] = []
    seen: set[str] = set()
    for page in status_pages:
        if not isinstance(page, list):
            raise _TransientForgeReadError("CI status response is malformed")
        for row in page:
            if not isinstance(row, Mapping) or not isinstance(row.get("context"), str):
                raise _TransientForgeReadError("CI status response is malformed")
            if row["context"] not in seen:
                statuses.append(row)
                seen.add(row["context"])
    has_workflows = _head_has_workflow_runs(run, repo, sha) if not checks and not statuses else False
    if changed := head_change():
        return changed
    blocker = approval_blocker(
        {"check_runs": checks, "total_count": len(checks)}, {"statuses": statuses}, expected_head=sha,
    )
    if blocker and not blocker.startswith("CI checks not green:") and blocker != "no CI checks or commit statuses exist on this head":
        if blocker in {
            "CI checks could not be read completely", "CI check response is malformed",
            "CI status response is malformed",
        }:
            raise _TransientForgeReadError(blocker)
        raise RuntimeError(blocker)
    names = tuple(
        (str(row["name"]), str(row.get("conclusion") if row.get("status") == "completed" else row.get("status")))
        for row in checks if isinstance(row, Mapping)
    ) + tuple((str(row["context"]), str(row.get("state"))) for row in statuses if isinstance(row, Mapping))
    pending = any(isinstance(row, Mapping) and row.get("status") != "completed" for row in checks) or any(
        isinstance(row, Mapping) and row.get("state") == "pending" for row in statuses
    )
    failed = [
        row for row in checks
        if isinstance(row, Mapping) and row.get("status") == "completed"
        and row.get("conclusion") not in ("success", "neutral", "skipped")
    ]
    starved: list[StarvedCheck] = []
    starved_rows: list[Mapping] = []
    repairable: list[Mapping] = []
    for row in failed:
        if row.get("conclusion") == "cancelled":
            # Unlike log collection, classification cannot silently downgrade
            # an unavailable job API to a code failure and start a repair.
            job, workflow = _actions_job_evidence(run, repo, sha, row)
            if recover_cancelled or _runner_starved(
                job, cancelled_annotations=lambda: _runner_acquisition_annotation(run, repo, row),
            ):
                starved_rows.append(row)
                starved.append(StarvedCheck(
                    redact_text(str(row["name"]))[:150], job["run_id"], job["id"],
                    None if recover_cancelled else _queued_duration(row, job, workflow),
                ))
                continue
        repairable.append(row)
    failed = repairable
    if starved:
        # Repair prompts must name only real failures. Keep cancellations in
        # the full evidence list even when recovery handles them separately.
        blocker = approval_blocker(
            {"check_runs": [row for row in checks if row not in starved_rows],
             "total_count": len(checks) - len(starved)},
            {"statuses": statuses},
        )
        status_failure = any(row.get("state") not in ("success", "neutral", "skipped", "pending") for row in statuses)
        if not failed and not status_failure:
            if changed := head_change():
                return changed
            return CIResult("runner_starved", _starved_reason(tuple(starved)), names, starved=tuple(starved))
    # Definite completed failures can be repaired (or rerun) without waiting for
    # queued jobs. Cancellations with execution evidence still wait as before.
    early_failure = any(row.get("conclusion") in ("failure", "timed_out", "startup_failure") for row in failed)
    if not names:
        if has_workflows:
            # Even a completed run proves a trigger existed, but cannot replace
            # check/status evidence for a green verdict. The CI deadline applies.
            return CIResult("pending", "CI workflow runs exist for this head; checks have not appeared")
        return CIResult("no_checks", blocker or "CI checks have not appeared")
    if pending and not early_failure:
        return CIResult("pending", blocker or "CI checks pending", names, starved=tuple(starved))
    if blocker is None:
        return CIResult("green", "CI green", names)
    excerpts: list[str] = []
    ids: list[int] = []
    # Cancellation and runner/permission setup are not evidence of broken code.
    infrastructure = any(row.get("conclusion") in {"startup_failure", "cancelled", "action_required"} for row in failed)
    for row in failed[:3]:
        label = redact_text(clean_log_tail(BytesIO(str(row.get("name", "")).encode()), 200).decode())
        try:
            job_id = _actions_job(run, repo, sha, row)
            tail, error = _job_log(run, repo, job_id)
            text = redact_text(clean_log_tail(BytesIO(tail), 2048).decode())
            excerpts.append(f"{label}:\n{text}" if text else f"{label}: CI log limitation: {error}")
            if row.get("conclusion") in {"startup_failure", "cancelled"} or re.search(
                r"(?:registry.*429|toomanyrequests)", text, re.I,
            ):
                infrastructure = True
                ids.append(job_id)
        except (_RateLimited, _CIWaitExpired, _CIStateChanged):
            raise
        except (RuntimeError, ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError):
            excerpts.append(f"{label}: CI log limitation: verified Actions job evidence unavailable")
    if len(failed) > 3:
        excerpts.append("CI log limitation: additional failed jobs omitted")
    if changed := head_change():
        return changed
    # Keep these explicitly delimited as data when inserted into a repair prompt.
    excerpt = json.dumps("\n".join(excerpts)[:3800], ensure_ascii=False)[:4000]
    if any(row.get("conclusion") == "action_required" for row in failed):
        blocker += "; operator action required: resolve GitHub action_required checks"
    return CIResult("infrastructure" if infrastructure else "red", blocker, names, excerpt, tuple(dict.fromkeys(ids)), tuple(starved))


async def wait_for_ci(
    run: Runner, repo: str, pr_url: str, sha: str, *, timeout_s: float,
    stopped: Callable[[], bool], poll_s: float = 10, previous_sha: str | None = None,
    ci_starved_reruns: int = 2, event_logger: Callable[..., None] | None = None,
    starved_reruns: StarvedReruns | None = None,
    save_starved_reruns: Callable[[], None] | None = None,
    no_checks_grace_s: float = 600,
) -> CIResult:
    started = time.monotonic()
    deadline = started + timeout_s
    settle_deadline = started + 120 if previous_sha is not None else 0
    latest = CIResult("pending", "CI checks have not appeared")
    transient_failures = 0
    no_checks_since: float | None = None
    retries = starved_reruns if starved_reruns is not None else StarvedReruns()
    unobserved = f"CI was not observed for {pr_url} at head {sha}: "

    def bounded_run(args: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _CIWaitExpired
        return run(args, **{**kwargs, "timeout": min(kwargs.get("timeout", 30), remaining)})

    wait_run = (replace(run, until=lambda: deadline - time.monotonic(), stopped=stopped)
                if isinstance(run, CIReadSession) else bounded_run)
    rate_retry_at = 0.0

    async def back_off_rate_limit(exc: _RateLimited) -> None:
        nonlocal latest, transient_failures, no_checks_since, rate_retry_at
        if event_logger and exc.retry_at != rate_retry_at:
            event_logger("worklink_ci_rate_limited", reset_at=exc.reset_at, retry_at=exc.retry_time)
        rate_retry_at = exc.retry_at
        transient_failures = 0
        no_checks_since = None
        latest = CIResult("pending", str(exc), latest.checks)
        # Stay responsive to operator stop without polling GitHub before reset.
        await _sleep_until_retry(exc, deadline=deadline, stopped=stopped)

    def timed_out() -> CIResult:
        if latest.starved:
            return CIResult("runner_starved", "CI wait timed out: " + _starved_reason(latest.starved),
                latest.checks, starved=latest.starved)
        return CIResult("timeout", "CI wait timed out: " + latest.reason, latest.checks)

    while True:
        if stopped():
            return CIResult("stopped", "stopped by operator", latest.checks)
        if time.monotonic() >= deadline:
            return timed_out()
        try:
            latest = await asyncio.to_thread(
                _snapshot, wait_run, repo, pr_url, sha,
                previous_sha=previous_sha, settle_deadline=settle_deadline,
            )
        except _CIWaitExpired:
            if stopped():
                return CIResult("stopped", "stopped by operator", latest.checks)
            return timed_out()
        except _CIStateChanged as exc:
            transient_failures = 0
            latest = CIResult("pending", str(exc))
        except _RateLimited as exc:
            await back_off_rate_limit(exc)
            continue
        except _TransientForgeReadError as exc:
            transient_failures += 1
            reason = (
                unobserved + f"{transient_failures} consecutive transient forge read failures: "
                + redact_text(str(exc))[:500]
            )
            remaining = deadline - time.monotonic()
            if transient_failures >= _MAX_TRANSIENT_FAILURES or remaining <= 0:
                return CIResult("error", reason + "; operator action required: restore forge access and retry CI", latest.checks)
            latest = CIResult("pending", reason, latest.checks)
            no_checks_since = None
            # Keep ownership while backing off; neither retries nor individual
            # request timeouts may restart this wait's absolute deadline.
            await asyncio.sleep(min(poll_s * 2 ** (transient_failures - 1), 60, remaining))
            if stopped():
                return CIResult("stopped", "stopped by operator", latest.checks)
            if time.monotonic() >= deadline:
                return CIResult("error", reason + "; CI wait deadline expired; operator action required: restore forge access and retry CI", latest.checks)
            continue
        except (RuntimeError, ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as exc:
            return CIResult("error", unobserved + redact_text(str(exc))[:500]
                + "; operator action required: restore valid CI evidence and retry", latest.checks,
                merge_handoff=exc.outcome if isinstance(exc, _CIMergeHandoff) else None)
        else:
            transient_failures = 0
        if latest.outcome == "no_checks":
            now = time.monotonic()
            if no_checks_since is None:
                no_checks_since = now
            if now - no_checks_since >= no_checks_grace_s:
                return CIResult("no_workflows",
                    f"no workflows triggered for this head ({sha}); check the workflow triggers and the PR state")
            latest = CIResult("pending", latest.reason)
        else:
            # Unknown mergeability/failed reads are not evidence of a clean PR
            # with absent workflows.
            no_checks_since = None
        for item in latest.starved:
            retries.history[item.name] = item
            if item.job_id not in retries.observed_jobs:
                retries.observed_jobs.add(item.job_id)
                if event_logger:
                    event_logger("worklink_ci_runner_starved", check_name=item.name,
                        run_id=item.run_id, queued_duration_s=item.queued_duration_s)
        if latest.outcome == "runner_starved":
            for item in latest.starved:
                if item.job_id in retries.rerun_jobs:
                    continue  # GitHub may still show the cancelled previous attempt.
                if retries.counts.get(item.name, 0) >= ci_starved_reruns:
                    return CIResult("runner_starved",
                        f"CI runner starvation exhausted {ci_starved_reruns} reruns: " + latest.reason
                        + "; scheduled reaper rechecks live CI automatically",
                        latest.checks, starved=latest.starved)
                if stopped():
                    return CIResult("stopped", "stopped by operator", latest.checks)
                if time.monotonic() >= deadline:
                    return CIResult("runner_starved", "CI wait timed out: " + latest.reason,
                        latest.checks, starved=latest.starved)
                try:
                    rerun = await rerun_starved_check(wait_run, repo, pr_url, sha, item, retries, save_starved_reruns)
                except _RateLimited as exc:
                    await back_off_rate_limit(exc)
                    break
                except _CIWaitExpired:
                    if stopped():
                        return CIResult("stopped", "stopped by operator", latest.checks)
                    return timed_out()
                if not rerun:
                    return CIResult("runner_starved", "CI starved rerun unavailable: " + latest.reason,
                        latest.checks, starved=latest.starved)
                if event_logger:
                    event_logger("worklink_ci_starved_rerun", check_name=item.name,
                        run_id=item.run_id, queued_duration_s=item.queued_duration_s,
                        rerun=retries.counts[item.name])
            else:
                # Starvation reruns share this wait's original absolute deadline.
                latest = CIResult("pending", latest.reason, latest.checks, starved=latest.starved)
            if not latest.starved:  # A rate limit interrupted rerun preflight.
                continue
        if latest.outcome != "pending":
            return latest
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return timed_out()
        interval = run.budget.interval(poll_s) if isinstance(run, CIReadSession) else poll_s
        await asyncio.sleep(min(interval, remaining))


async def rerun_starved_check(
    run: Runner, repo: str, pr_url: str, sha: str, item: StarvedCheck,
    retries: StarvedReruns, save: Callable[[], None] | None,
) -> bool:
    def reserve() -> None:
        # Reserve after live preflight but before POST; an ambiguous POST
        # remains an attempted rerun, a failed read does not.
        retries.counts[item.name] = retries.counts.get(item.name, 0) + 1
        retries.rerun_jobs.add(item.job_id)
        if save is not None:
            save()

    return await rerun_infrastructure(run, repo, pr_url, sha, (item.job_id,), before_post=reserve)


async def rerun_infrastructure(
    run: Runner, repo: str, pr_url: str, sha: str, ids: tuple[int, ...],
    *, before_post: Callable[[], None] | None = None,
) -> bool:
    if not ids or not _SLUG.fullmatch(repo) or not _SHA.fullmatch(sha):
        return False
    match = _PR.fullmatch(pr_url)
    if match is None or match[1].casefold() != repo.casefold():
        return False
    for job_id in dict.fromkeys(ids):
        if type(job_id) is not int or job_id <= 0:
            return False
        try:
            job = await asyncio.to_thread(_json, run, ["gh", "api", f"repos/{repo}/actions/jobs/{job_id}"])
            if not isinstance(job, Mapping) or type(job.get("run_id")) is not int:
                return False
            if job.get("conclusion") not in {"failure", "timed_out", "startup_failure", "cancelled"}:
                return False
            await asyncio.to_thread(_actions_job, run, repo, sha, {
                "details_url": f"https://github.com/{repo}/actions/runs/{job['run_id']}/job/{job_id}",
                "head_sha": sha, "status": "completed", "conclusion": job.get("conclusion"),
            })
            if await asyncio.to_thread(_head, run, pr_url) != sha:
                return False
            if before_post is not None:
                before_post()
            result = await asyncio.to_thread(run, ["gh", "api", "-X", "POST", f"repos/{repo}/actions/jobs/{job_id}/rerun"], timeout=30)
            if result.returncode != 0:
                return False
        except (_RateLimited, _CIWaitExpired):
            raise
        except (RuntimeError, ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError):
            return False
    return True


async def ready_pr(run: Runner, pr_url: str, sha: str) -> None:
    live_head, draft = await asyncio.to_thread(_pr_state, run, pr_url)
    if live_head != sha:
        raise RuntimeError("PR head moved before ready for review; operator action required: reconcile the authorized head")
    match = _PR.fullmatch(pr_url)
    if match is None:
        raise RuntimeError("invalid CI PR identity; operator action required: restore PR identity")
    live_ci = await asyncio.to_thread(_snapshot, run, match[1], pr_url, sha)
    if live_ci.outcome != "green":
        raise _CIStateChanged("CI no longer green before ready; next CI poll retries: " + live_ci.reason)
    if await asyncio.to_thread(_head, run, pr_url) != sha:
        raise RuntimeError("PR head moved before ready for review; operator action required: reconcile the authorized head")
    if not draft:
        return  # A trusted reviewer already handed off this head.
    result = await asyncio.to_thread(run, ["gh", "pr", "ready", pr_url], timeout=30)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "")[:4000]
        _raise_rate_limit(run, None, {}, detail)
        raise RuntimeError("could not mark PR ready for review: " + redact_text(detail[:500]))
    live = await asyncio.to_thread(_pr_json, run, pr_url, "headRefOid state isDraft")
    if isinstance(live, Mapping) and live.get("state") in ("CLOSED", "MERGED"):
        raise _CIMergeHandoff("pr_closed_or_merged", "CI PR is closed or merged while marking ready for review")
    if (not isinstance(live, Mapping) or live.get("headRefOid") != sha
            or live.get("state") != "OPEN" or live.get("isDraft") is not False):
        raise RuntimeError("PR head moved while marking ready for review")
