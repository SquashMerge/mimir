"""Head-bound draft PR CI observation for Worklink leaf publication."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from io import BytesIO
import json
import os
import re
import subprocess
import time
from typing import Callable, Mapping

from mimir.redaction import redact_text
from mimir.pollers import _github_author_is_trusted
from mimir_cultivate.ci import capture_job_log, clean_log_tail
from mimir_cultivate.review_checks import approval_blocker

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


class _TransientForgeReadError(RuntimeError):
    """A failed or malformed forge read, not a verified integrity violation."""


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


def _json(run: Runner, args: list[str]) -> object:
    try:
        result = run(args, timeout=30)
    except subprocess.TimeoutExpired as exc:
        raise _TransientForgeReadError("CI forge read timed out") from exc
    except (TimeoutError, ConnectionError) as exc:
        raise _TransientForgeReadError("CI forge read failed: " + redact_text(str(exc))[:500]) from exc
    if result.returncode != 0:
        detail = (result.stderr or result.stdout)[:500]
        error = "CI forge read failed: " + redact_text(detail)
        # An unsuccessful read is not a CI conclusion. Retry even unknown forge
        # diagnostics, but preserve explicit authentication/access refusals.
        if not _PERMANENT_FORGE_READ.search(detail):
            raise _TransientForgeReadError(error)
        raise RuntimeError(error)
    try:
        data = json.loads(result.stdout)
    except (ValueError, TypeError) as exc:
        raise _TransientForgeReadError("CI forge response is malformed: " + str(exc)[:200]) from exc
    if isinstance(data, Mapping) and data.get("errors"):
        raise _TransientForgeReadError("CI GraphQL response contains errors: " + redact_text(str(data["errors"]))[:500])
    return data


def _ready_actor(run: Runner, pr_url: str) -> str:
    match = _PR.fullmatch(pr_url)
    if match is None:
        raise RuntimeError("ready PR identity is invalid")
    repo, number = match.groups()
    pages = _json(run, ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/issues/{number}/timeline?per_page=100"])
    if not isinstance(pages, list) or not pages or any(not isinstance(page, list) for page in pages):
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor timeline unavailable")
    transitions = [event for page in pages for event in page
                   if isinstance(event, Mapping) and event.get("event") in {"ready_for_review", "convert_to_draft"}]
    if not transitions or transitions[-1].get("event") != "ready_for_review":
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor could not be established")
    actor = transitions[-1].get("actor")
    login = actor.get("login") if isinstance(actor, Mapping) else None
    if not isinstance(login, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,39}(?:\[bot\])?", login):
        raise _CIMergeHandoff("ready_actor_unattested", "ready PR actor could not be established")
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        auth = run(["gh", "auth", "token"], timeout=30)
        token = auth.stdout.strip() if auth.returncode == 0 else ""
    if _github_author_is_trusted(repo, login, token) is not True:
        raise _CIMergeHandoff("ready_actor_unattested", f"ready PR actor {login} is not trusted or attestation unavailable")
    return login


_PR_FIELDS = "headRefOid,state,isDraft,mergeable,mergeStateStatus,baseRefName"


def _pr_state_data(run: Runner, pr_url: str, *, attest_ready: bool = True) -> Mapping:
    data = _json(run, ["gh", "pr", "view", pr_url, "--json", _PR_FIELDS])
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
    live = _json(run, ["gh", "pr", "view", pr_url, "--json", _PR_FIELDS])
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
        pages = _json(run, ["gh", "api", "--paginate", "--slurp",
                            f"repos/{repo}/pulls/{number}/reviews?per_page=100"])
        if not isinstance(pages, list) or any(not isinstance(page, list) for page in pages):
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
        token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
        if not token:
            auth = run(["gh", "auth", "token"], timeout=30)
            token = auth.stdout.strip() if auth.returncode == 0 else ""
        return any(_github_author_is_trusted(repo, login, token) is True for login in reviewers)
    except _CIWaitExpired:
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


def _runner_starved(run: Runner, repo: str, check: Mapping, job: Mapping) -> bool:
    """Execution evidence wins over absent runner metadata or annotations."""
    steps = job.get("steps")
    if isinstance(steps, list) and any(
        isinstance(step, Mapping) and step.get("conclusion") != "skipped" and (
            step.get("started_at") or step.get("status") in {"in_progress", "completed"}
        ) for step in steps
    ):
        return False
    if not job.get("runner_name") or (
        isinstance(steps, list) and all(isinstance(step, Mapping) for step in steps)
    ):
        return True
    # Do not trust check summaries. GitHub supplies acquisition diagnostics as
    # annotations on the already job/head-bound check.
    check_id = check.get("id")
    if type(check_id) is not int or check_id <= 0:
        return False
    pages = _json(run, ["gh", "api", "--paginate", "--slurp",
        f"repos/{repo}/check-runs/{check_id}/annotations?per_page=100"])
    if not isinstance(pages, list) or any(not isinstance(page, list) for page in pages):
        raise RuntimeError("CI annotations could not be read completely")
    return any(
        isinstance(annotation, Mapping) and re.search(
            r"not acquired by (?:a )?runner", str(annotation.get("message", "")), re.I,
        ) for page in pages for annotation in page
    )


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
    pages = _json(run, ["gh", "api", "--paginate", "--slurp",
        f"repos/{repo}/actions/runs?head_sha={sha}&per_page=100"])
    if not isinstance(pages, list) or not pages:
        raise _TransientForgeReadError("CI workflow runs could not be read completely")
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
    pages = _json(run, ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/commits/{sha}/check-runs?per_page=100"])
    status_pages = _json(run, ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/commits/{sha}/statuses?per_page=100"])
    if not isinstance(pages, list) or not pages or not isinstance(status_pages, list) or not status_pages:
        raise _TransientForgeReadError("CI checks could not be read completely")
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
            if recover_cancelled or _runner_starved(run, repo, row, job):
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
            tail, error = capture_job_log(repo, job_id, token="", timeout=15, limit=2048)
            text = redact_text(clean_log_tail(BytesIO(tail), 2048).decode())
            excerpts.append(f"{label}:\n{text}" if text else f"{label}: CI log limitation: {error}")
            if row.get("conclusion") in {"startup_failure", "cancelled"} or re.search(
                r"(?:registry.*429|toomanyrequests)", text, re.I,
            ):
                infrastructure = True
                ids.append(job_id)
        except _CIStateChanged:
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
                _snapshot, bounded_run, repo, pr_url, sha,
                previous_sha=previous_sha, settle_deadline=settle_deadline,
            )
        except _CIWaitExpired:
            return timed_out()
        except _CIStateChanged as exc:
            transient_failures = 0
            latest = CIResult("pending", str(exc))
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
                if not await rerun_starved_check(run, repo, pr_url, sha, item, retries, save_starved_reruns):
                    return CIResult("runner_starved", "CI starved rerun unavailable: " + latest.reason,
                        latest.checks, starved=latest.starved)
                if event_logger:
                    event_logger("worklink_ci_starved_rerun", check_name=item.name,
                        run_id=item.run_id, queued_duration_s=item.queued_duration_s,
                        rerun=retries.counts[item.name])
            # Starvation reruns share this wait's original absolute deadline.
            latest = CIResult("pending", latest.reason, latest.checks, starved=latest.starved)
        if latest.outcome != "pending":
            return latest
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return timed_out()
        await asyncio.sleep(min(poll_s, remaining))


async def rerun_starved_check(
    run: Runner, repo: str, pr_url: str, sha: str, item: StarvedCheck,
    retries: StarvedReruns, save: Callable[[], None] | None,
) -> bool:
    # Reserve before POST so a crash or ambiguous response cannot spend the
    # same allowance twice. A failed POST remains an attempted rerun.
    retries.counts[item.name] = retries.counts.get(item.name, 0) + 1
    retries.rerun_jobs.add(item.job_id)
    if save is not None:
        save()
    return await rerun_infrastructure(run, repo, pr_url, sha, (item.job_id,))


async def rerun_infrastructure(run: Runner, repo: str, pr_url: str, sha: str, ids: tuple[int, ...]) -> bool:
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
            result = await asyncio.to_thread(run, ["gh", "api", "-X", "POST", f"repos/{repo}/actions/jobs/{job_id}/rerun"], timeout=30)
            if result.returncode != 0:
                return False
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
        raise RuntimeError("could not mark PR ready for review: " + redact_text((result.stderr or result.stdout)[:500]))
    live = await asyncio.to_thread(_json, run, ["gh", "pr", "view", pr_url, "--json", "headRefOid,state,isDraft"])
    if isinstance(live, Mapping) and live.get("state") in ("CLOSED", "MERGED"):
        raise _CIMergeHandoff("pr_closed_or_merged", "CI PR is closed or merged while marking ready for review")
    if (not isinstance(live, Mapping) or live.get("headRefOid") != sha
            or live.get("state") != "OPEN" or live.get("isDraft") is not False):
        raise RuntimeError("PR head moved while marking ready for review")
