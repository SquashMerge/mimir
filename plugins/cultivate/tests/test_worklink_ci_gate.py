"""Head-bound draft publication and repair, using fake forge and CI responses."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import stat
import subprocess
import threading
from types import SimpleNamespace

import pytest

from mimir_cultivate.repository import RepositoryConfig, RepositoryInventory
from mimir_cultivate.worklink import ci_budget, ci_gate, control, merge_closure, orchestrator
from mimir_cultivate.worklink.backends.base import LaunchHandle, RawResult
from mimir_cultivate.worklink.backends.base import WorkOrder
from mimir_cultivate.worklink.backends.registry import WorklinkConfig, WorklinkDefaults
from mimir_cultivate.worklink.checkout import CheckoutLease
from mimir_cultivate.worklink.claims import ChainlinkClaims, ClaimRecord
from mimir_cultivate.worklink.compute import ComputeResult
from mimir_cultivate.worklink.evidence import CommandResult, EvidenceValidation, TestResult, WorklinkEvidence, validate_evidence
from mimir_cultivate.worklink.execution_policy import ExecutionPolicy, OPENCODE_LEAF
from mimir_cultivate.worklink.run_state import load_run_state


A, B, PR = "a" * 40, "b" * 40, "https://github.com/acme/widget/pull/1"


def is_pr_query(args):
    return args[:2] == ["gh", "api"] and "graphql" in args


def api_page(args, data, *, next_page=False):
    link = 'Link: <https://api.github.com/example?page=2>; rel="next"\r\n' if next_page else ""
    return subprocess.CompletedProcess(args, 0, f"HTTP/2.0 200 OK\n{link}\r\n{json.dumps(data)}", "")


def rate_response(args, status, headers):
    return subprocess.CompletedProcess(args, 1, f"HTTP/2.0 {status}\n{headers}\r\n{{}}", "")


def fast_budget(monkeypatch):
    """Keep synthetic one-second publication deadlines focused on CI transitions."""
    def make_budget(home, requests_per_hour):
        budget = ci_budget.CIPollBudget(home, requests_per_hour)
        budget.capacity = 1000
        budget.interval = lambda minimum: minimum
        return budget

    monkeypatch.setattr(orchestrator, "CIPollBudget", make_budget)


# Chainlink's lock owner for this Worklink home (MIMIR_WORKLINK_AGENT_ID).
TRACKER = "tracker"


def report_tracker_receipts(monkeypatch, forge: "Forge") -> None:
    """Have the fake tracker report what Chainlink does for each granted lock.

    Since #2379 (b02414ba5) a protected leaf binds its parked CI wait
    (``observe_ci_reservation``), its CI repair charge
    (``acquire_ordinary_ci_slot``) and a reaper probe (``reserve_checkpoint``)
    to the exact tracker receipt: the configured claimant and the lock's
    ``claimed_at``. An identity-free lock table cannot prove any of them.
    """
    monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", TRACKER)
    forge.report_claimant(TRACKER)


class Forge:
    # None keeps the identity-free lock table for importers that stamp the
    # tracker receipt themselves; report_tracker_receipts() opts in.
    claimant: str | None = None

    def __init__(self, heads: dict[str, list[dict]], *, change_head: bool = False, ready_at: int | None = None):
        self.heads = {sha: [{**row, **({"head_sha": sha} if sha != A else {})} for row in rows]
            for sha, rows in heads.items()}
        self.head = A
        self.current = {sha: 0 for sha in heads}
        self.body = "Closes chainlink-2050.\n\nWorklink evidence:\n- Gate mode: `ci`\n"
        self.ready = False
        self.ready_calls = 0
        self.reruns = 0
        self.change_head = change_head
        self.reads = 0
        self.ready_at = ready_at
        self.state = "OPEN"
        self.mergeable = "MERGEABLE"
        self.merge_state = "CLEAN"
        self.actor = "reviewer"
        self.reviews: list[dict] = []
        self.locks = {"2050": {"issue_id": 2050}}
        self.grants = 0
        self.comments: list[str] = []
        self.labels = {"worklink:in-progress"}

    def report_claimant(self, claimant: str) -> None:
        """Name the claimant and a fresh acquisition stamp on every held lock."""
        self.claimant = claimant
        for issue in self.locks:
            self.locks[issue] = self._grant(issue)

    def _grant(self, issue: str) -> dict:
        lock: dict = {"issue_id": int(issue)}
        if self.claimant is not None:
            self.grants += 1
            lock.update(agent_id=self.claimant, claimed_at=f"reservation-{self.grants}")
        return lock

    def __call__(self, args, **kw):
        result: object = ""
        if args[1:3] == ["locks", "list"]:
            result = {"locks": self.locks}
        elif args[1:3] == ["locks", "claim"]:
            if args[3] in self.locks:
                result = "already hold"
            else:
                self.locks[args[3]] = self._grant(args[3])
        elif args[1:3] == ["locks", "release"]:
            self.locks.pop(args[3], None)
        elif args[1:3] == ["issue", "show"]:
            result = {"labels": sorted(self.labels), "comments": self.comments}
        elif args[1:3] == ["issue", "label"]:
            self.labels.add(args[-1])
        elif args[1:3] == ["issue", "unlabel"]:
            self.labels.discard(args[-1])
        elif args[1:3] == ["issue", "list"]:
            result = []
        elif args[1:3] == ["issue", "comment"]:
            self.comments.append(args[-1])
        elif is_pr_query(args) or args[:3] == ["gh", "pr", "view"]:
            if "headRefOid" in args[-1]:
                self.reads += 1
                if self.ready_at is not None and self.reads >= self.ready_at:
                    self.ready = True
                if self.change_head and self.reads >= 2:
                    self.head = B
                result = {"headRefOid": self.head, "state": self.state, "isDraft": not self.ready,
                          "mergeable": self.mergeable, "mergeStateStatus": self.merge_state,
                          "baseRefName": "main"}
            else:
                result = {"body": self.body}
        elif args[:2] == ["gh", "api"]:
            path = args[-1]
            if "check-runs?" in path:
                sha = path.split("/commits/")[1].split("/")[0]
                rows = self.heads[sha]
                index = min(self.current[sha], len(rows) - 1)
                check = rows[index]
                # A pair of reads (check-runs and statuses) constitutes one poll.
                result = {"total_count": 1, "check_runs": [check]}
            elif "/timeline?" in path:
                result = [{"event": "ready_for_review", "actor": {"login": self.actor}}]
            elif path == "repos/acme/widget/pulls/1/reviews?per_page=100":
                result = self.reviews
            elif "/statuses?" in path:
                sha = path.split("/commits/")[1].split("/")[0]
                self.current[sha] += 1
                result = []
            elif "/actions/runs?" in path:
                result = {"total_count": 0, "workflow_runs": []}
            elif path == "repos/acme/widget/actions/jobs/34":
                rows = self.heads[self.head]
                row = rows[min(max(self.current[self.head] - 1, 0), len(rows) - 1)]
                result = {"id": 34, "run_id": 56, "head_sha": self.head,
                          "status": "completed", "conclusion": row["conclusion"],
                          "runner_name": "hosted-runner",
                          "steps": [{"name": "tests", "status": "completed", "conclusion": "success"}]}
            elif path == "repos/acme/widget/actions/runs/56":
                result = {"id": 56, "head_sha": self.head,
                          "repository": {"full_name": "acme/widget"},
                          "head_repository": {"full_name": "acme/widget"}}
            elif path == "repos/acme/widget/actions/jobs/34/rerun":
                assert args[:5] == ["gh", "api", "-X", "POST", path]
                self.reruns += 1
                assert self.reruns <= 1, "infrastructure rerun cap exceeded"
                result = {}
            else:
                raise AssertionError(f"Unexpected forge API request: {args}")
        elif args[:3] == ["gh", "pr", "edit"]:
            self.body = args[-1]
        elif args[:3] == ["gh", "pr", "ready"]:
            self.ready_calls += 1
            self.ready = "--undo" not in args
        elif args[:3] == ["gh", "auth", "token"]:
            result = "test-token"
        elif args[:2] == ["git", "-C"]:
            if "status" in args:
                result = ""
            elif "diff" in args:
                result = ""
            elif "remote.origin.url" in args:
                result = "https://github.com/acme/widget.git"
            elif "rev-parse" in args:
                result = self.head
        return subprocess.CompletedProcess(args, 0, json.dumps(result) if isinstance(result, (dict, list)) else result, "")


def check(conclusion: str, *, output: str = "") -> dict:
    return {"id": 12, "name": "candidate (linux)", "status": "completed", "conclusion": conclusion,
            "output": {"summary": output}, "head_sha": A,
            "details_url": "https://github.com/acme/widget/actions/runs/56/job/34"}


def changes_requested(head: str = A) -> dict:
    return {"state": "CHANGES_REQUESTED", "commit_id": head, "user": {"login": "reviewer"}}


@pytest.mark.parametrize("review_head,trust,advance,expected", [
    (A, True, False, "review_changes_requested"),
    (B, True, False, "green"),
    (A, False, False, "green"),
    (A, None, False, "green"),
    (A, True, True, "moved"),
])
def test_changes_requested_ci_authority(monkeypatch, review_head, trust, advance, expected):
    forge = Forge({A: [check("success")]})
    forge.reviews = [changes_requested(review_head)]

    def attest(repo, login, token, **kwargs):
        assert (repo, login) == ("acme/widget", "reviewer")
        if advance:
            forge.head = B
        return trust

    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", attest)
    assert ci_gate._snapshot(forge, "acme/widget", PR, A).outcome == expected


@pytest.mark.parametrize("old,new,review_head,trust,advance,expected", [
    (' and review.get("commit_id") == sha', "", B, True, False, "green"),
    ("is True", "is not False", A, None, False, "green"),
    ("is True", "is not None", A, False, False, "green"),
    ('if _pr_state_data(run, pr_url, attest_ready=False)["headRefOid"] != sha:', "if False:", A, True, True, "moved"),
])
def test_changes_requested_authority_mutants(monkeypatch, old, new, review_head, trust, advance, expected):
    from test_ci_live_guards import mutate

    function = "_snapshot" if advance else "_trusted" if old == "is True" else "_changes_requested_at_head"
    mutate(monkeypatch, ci_gate, function, old, new)
    with pytest.raises(AssertionError):
        test_changes_requested_ci_authority(monkeypatch, review_head, trust, advance, expected)


def test_changes_requested_superseded_by_approval(monkeypatch):
    forge = Forge({A: [check("success")]})
    forge.reviews = [changes_requested(), {**changes_requested(), "state": "APPROVED"}]
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    assert ci_gate._snapshot(forge, "acme/widget", PR, A).outcome == "green"


def test_changes_requested_does_not_require_trust_in_ready_actor(monkeypatch):
    forge = Forge({A: [check("success")]})
    forge.ready = True
    forge.actor = "unknown"
    forge.reviews = [changes_requested()]
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda repo, login, token, **kw: login == "reviewer")
    assert ci_gate._snapshot(forge, "acme/widget", PR, A).outcome == "review_changes_requested"


@pytest.mark.parametrize("payload,guard", [
    ("{}", "if any(not isinstance(page, list) for page in pages):\n            return False"),
    ("[null]", "if not isinstance(review, Mapping):\n                    return False"),
    ("gateway error", "except (RuntimeError, OSError, subprocess.SubprocessError):"),
])
def test_unavailable_changes_requested_cannot_yield(monkeypatch, payload, guard):
    from test_ci_live_guards import mutate

    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        if args[-1].endswith("/reviews?per_page=100"):
            return subprocess.CompletedProcess(args, 0, payload, "")
        return forge(args, **kwargs)

    assert ci_gate._snapshot(run, "acme/widget", PR, A).outcome == "green"
    replacement = guard.replace("return False", "return True") if "return False" in guard else guard + "\n        return True"
    mutate(monkeypatch, ci_gate, "_changes_requested_at_head", guard, replacement)
    assert ci_gate._snapshot(run, "acme/widget", PR, A).outcome == "review_changes_requested"


class StarvationForge(Forge):
    recover = False
    mixed = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.tracker_commands = []
        self.posts = []
        self.job_metadata = {"runner_name": "", "steps": []}

    def __call__(self, args, **kwargs):
        if args[1:2] == ["issue"]:
            self.tracker_commands.append(tuple(args[1:]))
        path = args[-1]
        if args[:2] == ["gh", "api"] and "/actions/jobs/" in path and "/34" not in path:
            job_id = int(path.split("/jobs/")[1].split("/")[0])
            if path.endswith("/rerun"):
                self.posts.append(job_id)
                self.reruns += 1
                return subprocess.CompletedProcess(args, 0, "{}", "")
            job = {
                "id": job_id, "run_id": 56, "head_sha": self.head, "status": "completed",
                "conclusion": "cancelled", "created_at": "2026-12-02T13:27:00Z",
                "completed_at": "2026-12-02T15:57:00Z", **self.job_metadata,
            }
            return subprocess.CompletedProcess(args, 0, json.dumps(job), "")
        result = super().__call__(args, **kwargs)
        if args[:2] == ["gh", "api"] and f"/commits/{A}/check-runs?" in path:
            page = json.loads(result.stdout)
            starved = {
                **check("success" if self.recover and self.reruns else "cancelled"),
                "id": 1000 + self.reruns,
                "details_url": f"https://github.com/acme/widget/actions/runs/56/job/{100 + self.reruns}",
            }
            if self.mixed:
                starved["name"] = "starved macos"
                page["check_runs"].append(starved)
                page["total_count"] += 1
            else:
                page["check_runs"] = [starved]
            result.stdout = json.dumps(page)
        return result


@pytest.mark.parametrize(("metadata", "starved"), [
    ({"steps": []}, True),
    ({"runner_name": ""}, True),
    ({"runner_name": "hosted", "steps": []}, True),
    ({"runner_name": "hosted", "steps": [
        {"status": "completed", "conclusion": "skipped", "started_at": "2026-12-02T14:00:00Z"},
        {"status": "queued", "conclusion": None},
    ]}, True),
    ({"runner_name": "hosted", "steps": [{"status": "completed", "conclusion": "cancelled"}]}, False),
    ({"runner_name": "hosted", "steps": [{"status": "in_progress"}]}, False),
    # Missing runner metadata must not override positive execution evidence.
    ({"steps": [{"started_at": "2026-12-02T14:00:00Z"}]}, False),
])
def test_cancelled_classification_uses_job_execution(metadata, starved) -> None:
    forge = StarvationForge({A: [check("cancelled")]})
    forge.job_metadata = metadata
    result = ci_gate._snapshot(forge, "acme/widget", PR, A)
    assert result.outcome == ("runner_starved" if starved else "infrastructure")
    if starved:
        assert result.starved[0].queued_duration_s == 9000
        assert result.checks == (("candidate (linux)", "cancelled"),)
        assert not result.excerpt


@pytest.mark.parametrize("annotation", [True, False])
def test_cancelled_classification_uses_acquisition_annotation(annotation) -> None:
    forge = StarvationForge({A: [check("cancelled")]})
    forge.job_metadata = {"runner_name": "hosted"}
    reads = []

    def run(args, **kwargs):
        if args[-1].endswith("/annotations?per_page=100"):
            reads.append(args[-1])
            message = "The job was not acquired by runner of type hosted" if annotation else "Cancelled by user"
            return subprocess.CompletedProcess(args, 0, json.dumps([{"message": message}]), "")
        return forge(args, **kwargs)

    result = ci_gate._snapshot(run, "acme/widget", PR, A)
    assert result.outcome == ("runner_starved" if annotation else "infrastructure")
    assert reads == ["repos/acme/widget/check-runs/1000/annotations?per_page=100"]


@pytest.mark.parametrize("bad_field", ["head_sha", "run_id"])
@pytest.mark.asyncio
async def test_starved_job_binding_fails_closed(bad_field) -> None:
    forge = StarvationForge({A: [check("cancelled")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if args[-1] == "repos/acme/widget/actions/jobs/100":
            data = json.loads(result.stdout)
            data[bad_field] = B if bad_field == "head_sha" else 999
            result.stdout = json.dumps(data)
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=60, stopped=lambda: False, poll_s=0)
    assert result.outcome == "error"
    assert not forge.posts


@pytest.mark.asyncio
async def test_starved_reruns_emit_events_and_are_bounded() -> None:
    forge = StarvationForge({A: [check("cancelled")]})
    events = []
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=60, stopped=lambda: False, poll_s=0,
        event_logger=lambda event, **fields: events.append((event, fields)))
    assert result.outcome == "runner_starved"
    assert forge.posts == [100, 101]
    assert [event for event, _ in events] == [
        "worklink_ci_runner_starved", "worklink_ci_starved_rerun",
        "worklink_ci_runner_starved", "worklink_ci_starved_rerun",
        "worklink_ci_runner_starved",
    ]
    assert all(fields["check_name"] == "candidate (linux)"
        and fields["run_id"] == 56 and fields["queued_duration_s"] == 9000 for _, fields in events)


@pytest.mark.asyncio
async def test_multiple_starved_checks_each_get_their_own_rerun_budget() -> None:
    forge = StarvationForge({A: [check("cancelled")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if "check-runs?" in args[-1]:
            data = json.loads(result.stdout)
            data["check_runs"].append({
                **check("cancelled"), "id": 2000 + forge.reruns, "name": "second macos",
                "details_url": f"https://github.com/acme/widget/actions/runs/56/job/{200 + forge.reruns}",
            })
            data["total_count"] += 1
            result.stdout = json.dumps(data)
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=60, stopped=lambda: False, poll_s=0)
    assert result.outcome == "runner_starved"
    assert forge.posts == [100, 200, 102, 202]
    assert len(result.starved) == 2
    assert "second macos" in result.reason and "candidate (linux)" in result.reason


@pytest.mark.asyncio
async def test_zero_starved_budget_leaves_operator_ready_pr_untouched(monkeypatch) -> None:
    forge = StarvationForge({A: [check("cancelled")]}, ready_at=1)
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *args, **kw: True)
    body = forge.body
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=60, stopped=lambda: False, poll_s=0, ci_starved_reruns=0)
    assert result.outcome == "runner_starved"
    assert forge.ready and not forge.ready_calls and forge.body == body
    assert not forge.posts


@pytest.mark.asyncio
async def test_starvation_counter_survives_other_infrastructure_waits() -> None:
    forge = StarvationForge({A: [check("cancelled")]})
    state = ci_gate.StarvedReruns(counts={"candidate (linux)": 2})
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=60, stopped=lambda: False, poll_s=0, starved_reruns=state)
    assert result.outcome == "runner_starved"
    assert not forge.posts


@pytest.mark.parametrize("pending_after_rerun", [True, False])
@pytest.mark.asyncio
async def test_starvation_wait_preserves_deadline_and_does_not_repeat_stale_job(
    propagation_clock, pending_after_rerun,
) -> None:
    forge = StarvationForge({A: [check("cancelled")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if forge.reruns and "check-runs?" in args[-1]:
            data = json.loads(result.stdout)
            row = data["check_runs"][0]
            if pending_after_rerun:
                row.update(status="queued", conclusion=None)
            else:
                row.update(id=1000, details_url="https://github.com/acme/widget/actions/runs/56/job/100")
            result.stdout = json.dumps(data)
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=25, stopped=lambda: False, poll_s=10)
    assert result.outcome == ("timeout" if pending_after_rerun else "runner_starved")
    assert "timed out" in result.reason
    if not pending_after_rerun:
        assert "queued 9000s" in result.reason
    assert propagation_clock[0] == 1025
    assert forge.posts == [100]


@pytest.mark.asyncio
async def test_starvation_history_snapshot_mutant(monkeypatch, propagation_clock):
    from test_ci_live_guards import mutate
    mutate(monkeypatch, ci_gate, "wait_for_ci", "if latest.starved:", "if retries.history:")
    with pytest.raises(AssertionError):
        await test_starvation_wait_preserves_deadline_and_does_not_repeat_stale_job(propagation_clock, True)


@pytest.mark.parametrize("mismatch", ["agent_id", "claimed_at", "attempt", "issue_id", None])
def test_starvation_credit_is_bound_to_exact_prior_claim(tmp_path, mismatch) -> None:
    from mimir_cultivate.worklink.claims import CI_RUNNER_STARVED_PREFIX, ShutdownAbortRecord, SHUTDOWN_ABORT_PREFIX

    claim = ClaimRecord(2050, 1, "agent", datetime.now(UTC))
    credit = ShutdownAbortRecord(claim.issue_id, claim.attempt, claim.agent_id, claim.claimed_at, datetime.now(UTC))
    if mismatch:
        credit = replace(credit, **{mismatch: {
            "agent_id": "other", "claimed_at": datetime(2020, 1, 1, tzinfo=UTC),
            "attempt": 2, "issue_id": 2051,
        }[mismatch]})
    marker = CI_RUNNER_STARVED_PREFIX + credit.to_comment().removeprefix(SHUTDOWN_ABORT_PREFIX)
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path)
    assert claims.attempts_used([claim.to_comment(), marker]) == (1 if mismatch else 0)
    assert claims.attempts_used([marker, claim.to_comment()]) == 1


def test_every_cancellation_starved_mutation_fails(monkeypatch) -> None:
    import inspect

    source = inspect.getsource(ci_gate._runner_starved)
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace("return False", "return True", 1), "<all-cancelled-starved>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_runner_starved", namespace["_runner_starved"])
    with pytest.raises(AssertionError):
        test_cancelled_classification_uses_job_execution(
            {"runner_name": "hosted", "steps": [{"status": "completed", "conclusion": "cancelled"}]},
            False,
        )


@pytest.mark.asyncio
async def test_repair_on_starvation_mutation_fails(tmp_path, monkeypatch) -> None:
    import inspect
    import textwrap
    from types import FunctionType

    source = textwrap.dedent(inspect.getsource(orchestrator.WorklinkRunner._finalize))
    source = source.replace('if ci_result.outcome == "runner_starved":', "if False:", 1)
    source = source.replace('ci_result.outcome not in {"red", "conflicting"}',
                            'ci_result.outcome not in {"red", "conflicting", "runner_starved"}', 1)
    source = source.replace('current_ci.outcome not in {"red", "conflicting"}',
                            'current_ci.outcome not in {"red", "conflicting", "runner_starved"}')
    namespace = dict(vars(orchestrator))
    exec(compile(source, "<repair-on-starvation>", "exec"), namespace)
    # The scenario installs its forge/publication fakes after this point; use
    # the module's live globals just like the real method, not a copied snapshot.
    compiled = namespace["_finalize"]
    mutant = FunctionType(compiled.__code__, vars(orchestrator))
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(orchestrator.WorklinkRunner, "_finalize", mutant)
    with pytest.raises(AssertionError, match="starved checks must not start CI repair"):
        await test_ci_publication_scenarios(tmp_path, monkeypatch, "starved_exhausted")


@pytest.mark.asyncio
async def test_unbound_starved_head_mutation_fails(monkeypatch) -> None:
    import inspect

    source = inspect.getsource(ci_gate._actions_job_evidence)
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace('job.get("head_sha") != sha', "False", 1), "<unbound-starved-job>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_actions_job_evidence", namespace["_actions_job_evidence"])
    with pytest.raises(AssertionError):
        await test_starved_job_binding_fails_closed("head_sha")


def test_credit_before_claim_mutation_fails(tmp_path, monkeypatch) -> None:
    import inspect
    from mimir_cultivate.worklink import claims

    source = inspect.getsource(claims._scan_claim_history)
    namespace = dict(vars(claims))
    exec(compile(source.replace("if abort_key not in seen_claims:", "if False:", 1), "<unbound-starvation-credit>", "exec"), namespace)
    monkeypatch.setattr(claims, "_scan_claim_history", namespace["_scan_claim_history"])
    with pytest.raises(AssertionError):
        test_starvation_credit_is_bound_to_exact_prior_claim(tmp_path, None)


@pytest.fixture(autouse=True)
def fake_job_logs(monkeypatch):
    # Never contact GitHub from a test. The check summary is deliberately unrelated.
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"test failed in job log", ""))


# Each case injects a forge state change, not a synthetic _CIMergeHandoff.
_CI_MERGE_HANDOFF_CASES = {
    "closed_during_ready_attestation": (
        "pr_closed_or_merged", "CI PR is closed or merged during ready handoff",
    ),
    "merged_after_mark_ready": (
        "pr_closed_or_merged", "CI PR is closed or merged while marking ready for review",
    ),
    "ready_timeline_unavailable": (
        "ready_actor_unattested", "ready PR actor timeline unavailable",
    ),
    "merged_at_repair_snapshot": ("pr_closed_or_merged", "CI PR is closed or merged"),
    "merged_during_repair_publication": (
        "pr_closed_or_merged", "CI repair publication failed: CI PR is closed or merged",
    ),
}


@pytest.mark.parametrize("scenario", ["green", "repair", "repair_slot", "green_full", "exhausted", "infrastructure", "registry", "timeout", "rate_limit", "moved", "stopped", "quick_failure", "local", "trusted_handoff", "trusted_repair", "untrusted_handoff", "closed", "merged", "starved", "starved_exhausted", "cancelled_repair", "mixed_starved", "builder_incomplete", "tests_missing", "continued", "no_tests", "changes_requested"])
@pytest.mark.asyncio
async def test_ci_publication_scenarios(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: str, recovery=None, ci_race=False) -> None:
    import asyncio
    from types import SimpleNamespace

    tmp_path = tmp_path.resolve()
    fast_budget(monkeypatch)
    started = datetime.now(UTC)
    # These scenarios exercise state transitions, not checkpoint IO latency.
    # Own both deadline clocks: slow CI disks must not consume the one-second
    # budget before the fake forge is polled. Pending checks still time out via
    # simulated sleeps; leave the event loop's clock and sleep untouched.
    elapsed = [0.0]

    class WallClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return started + timedelta(seconds=elapsed[0])

    async def sleep(delay):
        if scenario == "changes_requested":
            assert forge.current[A] == 1
            forge.reviews = [changes_requested()]
            return
        elapsed[0] += delay

    monkeypatch.setattr(orchestrator, "datetime", WallClock)
    monkeypatch.setattr(ci_gate, "time", SimpleNamespace(
        monotonic=lambda: elapsed[0], time=lambda: WallClock.now(UTC).timestamp()))
    monkeypatch.setattr(ci_gate, "asyncio", SimpleNamespace(to_thread=asyncio.to_thread, sleep=sleep))
    handoff = _CI_MERGE_HANDOFF_CASES.get(scenario)
    repair_handoff = scenario in {"merged_at_repair_snapshot", "merged_during_repair_publication"}
    if handoff:
        heads = {A: [check("failure" if repair_handoff else "success")]}
    elif scenario in ("starved", "starved_exhausted"):
        heads = {A: [check("cancelled")]}
    elif scenario == "cancelled_repair":
        heads = {A: [check("cancelled")], B: [check("success")]}
    elif scenario == "infrastructure":
        heads = {A: [check("startup_failure"), check("startup_failure")]}
    elif scenario == "registry":
        heads = {A: [check("failure"), check("failure")]}
        monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"toomanyrequests", ""))
    elif scenario in ("green", "green_full", "trusted_handoff", "untrusted_handoff", "closed", "merged"):
        heads = {A: [check("success")]}
    elif scenario in ("repair", "repair_slot", "exhausted", "trusted_repair", "mixed_starved"):
        heads = {A: [check("failure", output="test failed"), check("failure")], B: [check("success" if scenario != "exhausted" else "failure")]}
    elif scenario in ("timeout", "changes_requested"):
        heads = {A: [{**check("failure"), "status": "in_progress", "conclusion": None}]}
    else:
        heads = {A: [check("success")], B: [check("success")]}
    class HandoffForge(Forge):
        def __call__(self, args, **kwargs):
            if scenario == "rate_limit" and is_pr_query(args):
                return rate_response(args, 403, "Retry-After: 45\r\n")
            response = super().__call__(args, **kwargs)
            if args[:2] == ["gh", "api"] and "/timeline?" in args[-1]:
                if scenario == "closed_during_ready_attestation":
                    assert self.state == "OPEN"
                    self.state = "CLOSED"
                elif scenario == "ready_timeline_unavailable":
                    return subprocess.CompletedProcess(args, 0, "{}", "")
            if args[:3] == ["gh", "pr", "ready"] and scenario == "merged_after_mark_ready":
                assert self.state == "OPEN"
                self.state = "MERGED"
            return response

    forge_type = (
        HandoffForge if handoff or scenario == "rate_limit" else
        StarvationForge if scenario in ("starved", "starved_exhausted", "mixed_starved") else Forge
    )
    forge = forge_type(heads, change_head=scenario == "moved", ready_at=2 if scenario in ("trusted_handoff", "trusted_repair", "untrusted_handoff") else None)
    report_tracker_receipts(monkeypatch, forge)
    if isinstance(forge, StarvationForge):
        forge.recover = scenario == "starved"
        forge.mixed = scenario == "mixed_starved"
    if scenario in {"closed_during_ready_attestation", "ready_timeline_unavailable"}:
        forge.ready = True  # Externally transitioned before the attestation read.
        monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    events = []
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **fields: events.append((event, fields)))
    if scenario in ("starved", "starved_exhausted", "mixed_starved"):
        async def fast_starved_wait(*args, **kwargs):
            assert claims.active_worklink_lock_count(exclude_label="worklink:epic") == 0
            return await ci_gate.wait_for_ci(*args, **kwargs, poll_s=0)
        monkeypatch.setattr(orchestrator, "wait_for_ci", fast_starved_wait)
    if scenario in ("closed", "merged"):
        forge.state = "CLOSED" if scenario == "closed" else "MERGED"
    if scenario in ("trusted_handoff", "trusted_repair", "untrusted_handoff"):
        monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda repo, actor, token, **kw: scenario != "untrusted_handoff")
    if scenario == "changes_requested":
        monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    claim = ClaimRecord(2050, 1, "agent", started)
    forge.comments.append(claim.to_comment())
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path, runner=forge)
    worker = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path)
    issue = orchestrator.IssueContext(2050, "Fix", "body", set())
    if scenario == "no_tests":
        issue = replace(issue, description="Documentation only.\nWorklink-Tests: none")
    lease = CheckoutLease(2050, 1, tmp_path, tmp_path, "issue/2050-a1", "main")
    opened: list[bool] = []
    pushed: list[str] = []
    repair_prompts: list[str] = []
    slot_admissions: list[bool] = []
    recovering = False
    checkout_head = A

    if scenario in {"repair_slot", "green_full"}:
        (tmp_path / "worklink.yaml").write_text("defaults:\n  max_concurrent: 1\n")
        wait_for_ci = orchestrator.wait_for_ci

        async def remote_wait(*args, **kwargs):
            from mimir_cultivate.worklink.autonomy import check_concurrency
            state = load_run_state(tmp_path, 2050)
            assert state.phase == "ci_wait"
            check = check_concurrency(tmp_path, claims=claims)
            assert check.active == 0 and check.allowed
            if len(pushed) == 1:
                # Dispatch a second real reservation while the first owns its
                # issue but waits only on hosted CI.
                other = claims.claim_issue(
                    2051, max_active_locks=1, exclude_active_label="worklink:epic",
                )
                assert other.claimed
                assert check_concurrency(tmp_path, claims=claims).active == 1
            return await wait_for_ci(*args, **kwargs)

        # A CI repair re-enters local capacity through the shared arbiter
        # (#2379, 68233241b), not ChainlinkClaims.try_acquire_ci_slot.
        acquire = orchestrator.acquire_ordinary_ci_slot

        def acquire_slot(home, slot_claims, record, *, cap):
            from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

            assert scenario != "green_full", "green evidence must not need a local slot"
            admitted = acquire(home, slot_claims, record, cap=cap)
            slot_admissions.append(admitted)
            if not admitted:
                assert not repair_prompts, "builder setup ran before local admission"
                # Refused, the leaf keeps its hosted CI wait (no local slot)
                # and waits in the shared ready order for the next admission.
                assert load_run_state(tmp_path, 2050).phase == "ci_wait"
                assert "2050" in read_pr_ledger(tmp_path)["issues"]
                claims.release_issue(2051)
            return admitted

        monkeypatch.setattr(orchestrator, "wait_for_ci", remote_wait)
        monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", acquire_slot)

    if scenario == "merged_at_repair_snapshot":
        acquire = orchestrator.acquire_ordinary_ci_slot

        def merge_on_admission(*args, **kwargs):
            assert forge.current[A] > 0  # The initial snapshot observed completed red CI.
            admitted = acquire(*args, **kwargs)
            assert admitted
            forge.state = "MERGED"
            return admitted

        monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", merge_on_admission)

    if ci_race:
        admission = orchestrator.acquire_ordinary_ci_slot
        def advancing_admission(*args, **kwargs):
            admitted = admission(*args, **kwargs)
            forge.heads[A] = [check("success")]
            return admitted
        monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", advancing_admission)

    interpreted = []

    async def interpret_result(order, result):
        from mimir_cultivate.worklink.completion import builder_completion

        interpreted.append(order)
        if scenario == "builder_incomplete" or (scenario == "continued" and len(interpreted) == 1):
            completion = builder_completion(
                "Baseline verification is complete and committed. The base binary is still "
                "compiling; implementation remains unstarted."
            )
            return RawResult(0, None, "success", None, incomplete_reason=completion.reason)
        return RawResult(0, None, "success", None, builder_complete=True,
                         acceptance_criteria=("Implementation and focused tests complete",))

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = "https://github.com/acme/widget.git"
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None
        factory_credential_settings: tuple[tuple[str, str], ...] = ()
        builder_lease_credit: bool = False
        execution: ExecutionPolicy = ExecutionPolicy()
        env: dict | None = None

    class Backend:
        name = "opencode"
        interpret = staticmethod(interpret_result)

        def work_spec(self, order, **kwargs):
            assert not ci_race, "recovered CI must not start repair"
            assert recovering or scenario not in ("starved", "starved_exhausted"), "starved checks must not start CI repair"
            assert order.checkout == lease.path
            assert kwargs["attempt"] == 1 and kwargs["branch"] == lease.branch
            if not recovering or "CI repair round" in order.prompt:
                repair_prompts.append(order.prompt)
            return Spec(backend_config={"test_env": {}})

    class Compute:
        async def launch(self, spec):
            # CI repair builders receive the same queue-time credit as initial builds.
            assert spec.builder_lease_credit is True
            if scenario == "repair_slot":
                assert slot_admissions == [False, True]
                assert load_run_state(tmp_path, 2050).phase == "ci_repair"
                assert claims.active_worklink_lock_count(exclude_label="worklink:epic") == 1
            assert not recovering or recovery == "red"
            return LaunchHandle("local_subprocess", "42")

        async def wait(self, handle, timeout):
            if scenario == "merged_during_repair_publication":
                assert len(repair_prompts) == 1 and pushed == [A]
                forge.state = "MERGED"
            return ComputeResult(0, "", "")

        async def cleanup(self, handle):
            pass

    async def observe_evidence(**kwargs):
        evidence = WorklinkEvidence(
            issue=2050, attempt=1, backend="opencode", branch=lease.branch, checkout=str(tmp_path),
            started_at=started.isoformat(), finished_at=started.isoformat(), files_changed=["fix.py"],
            diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0),
            pr_url=None, status="completed",
            gate_mode=kwargs["gate_mode"], diff_observed=True,
            builder_complete=kwargs["builder_complete"],
            acceptance_criteria=kwargs["acceptance_criteria"],
            tests_not_required=kwargs["tests_not_required"],
            failure_reason=kwargs["failure_reason"],
        )
        if scenario in ("tests_missing", "no_tests"):
            evidence = replace(evidence, tests=None)
        elif scenario == "quick_failure":
            evidence = replace(evidence, tests=TestResult("false", exit_code=1))
        elif scenario == "local":
            evidence = replace(evidence, tests=TestResult("true", exit_code=0))
        return validate_evidence(evidence)

    def commit(*args, **kwargs):
        nonlocal checkout_head
        if pushed:
            checkout_head = B

    def push(*args, candidate, **kwargs):
        assert candidate == checkout_head
        pushed.append(candidate)
        forge.head = candidate

    def with_head(validation, *args, **kwargs):
        return replace(validation, evidence=replace(validation.evidence, head_sha=checkout_head))

    monkeypatch.setattr(orchestrator, "observe_evidence", observe_evidence)
    monkeypatch.setattr(orchestrator, "_with_outside_checkout_detection", lambda value, **kw: value)
    monkeypatch.setattr(orchestrator, "_commit_checkout_changes", commit)
    monkeypatch.setattr(orchestrator, "_ensure_clean_checkout", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_git_push", push)
    monkeypatch.setattr(orchestrator, "_with_head_sha", with_head)
    monkeypatch.setattr(orchestrator, "_open_pr", lambda *a, **kw: opened.append(kw.get("draft", False)) or PR)
    monkeypatch.setattr(orchestrator, "_cleanup_checkout_after_transition", lambda *a, **kw: None)
    terminal_writes = []
    if handoff:
        write_evidence = orchestrator._write_evidence

        def capture_evidence(home, evidence, **kwargs):
            path = write_evidence(home, evidence, **kwargs)
            if evidence.status == "blocked":
                terminal_writes.append(json.loads(path.read_text()))
            return path

        monkeypatch.setattr(orchestrator, "_write_evidence", capture_evidence)
    if scenario in ("builder_incomplete", "continued", "merged_during_repair_publication"):
        monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
    if scenario in ("repair", "repair_slot", "exhausted", "trusted_repair", "cancelled_repair", "mixed_starved"):
        monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
    if scenario == "stopped":
        monkeypatch.setattr(orchestrator, "operator_stop_requested", lambda *a: len(pushed) > 0)
    config = WorklinkConfig(defaults=WorklinkDefaults(max_concurrent=1, max_ci_repair_rounds=1, ci_wait_timeout_s=1))
    result = await worker._finalize(
        issue=issue, claims=claims, claim_record=claim, attempt=1, config=config,
        backend=Backend(), compute=Compute(), compute_result=ComputeResult(0, "", ""),
        order=WorkOrder(issue_id=2050, checkout=tmp_path, prompt="fix", rules=None, timeout_s=5), lease=lease,
        spec=Spec(backend_config={"model": "test", "test_env": {}}),
        started=started, test_cmd="false" if scenario == "quick_failure" else None,
        root_dirty_before=(), runner=forge,
        terminal_release=orchestrator._TerminalClaimRelease(claims, home=tmp_path, issue_id=2050, attempt=1),
        gate_mode="local" if scenario == "local" else "ci",
    )
    expected = {"builder_incomplete": "failed", "tests_missing": "completed", "continued": "completed", "no_tests": "completed",
                 "green": "completed", "green_full": "completed", "repair": "completed", "repair_slot": "completed", "trusted_handoff": "completed", "trusted_repair": "completed", "local": "completed", "quick_failure": "failed", "starved": "completed", "starved_exhausted": "ci_runner_starved", "cancelled_repair": "ci_waiting", "timeout": "ci_waiting", "rate_limit": "ci_waiting", "infrastructure": "ci_waiting", "registry": "ci_waiting", "mixed_starved": "completed",
                 "stopped": "stopped", "changes_requested": "review_changes_requested"}.get(scenario, "blocked")
    assert result.status == expected, result.reason
    assert result.review_ready is (expected == "completed")
    assert opened == ([] if scenario == "quick_failure" else [scenario != "local"])
    if not handoff:
        assert forge.ready is ((expected == "completed" and scenario != "local") or scenario == "untrusted_handoff")
    evidence = json.loads(result.evidence_path.read_text())
    if scenario == "rate_limit":
        from mimir_cultivate.worklink.ci_recovery import checkpoint_path

        assert "rate-limited" in result.reason and evidence["blocked_reason"] is None
        assert not any("status=blocked" in comment for comment in forge.comments)
        assert forge.labels == {"worklink:ci-waiting"}
        assert checkpoint_path(tmp_path, 2050).exists()
        assert elapsed[0] == 1
        assert any(name == "worklink_ci_rate_limited" and fields["reset_at"] == (
            started + timedelta(seconds=45)
        ).isoformat() for name, fields in events)
    if handoff:
        outcome, reason = handoff
        assert reason in result.reason
        assert evidence["status"] == "blocked" and evidence["ci_outcome"] == outcome
        assert evidence["review_ready"] is False
        # The first terminal write must qualify on its own if bookkeeping is interrupted.
        assert terminal_writes
        assert terminal_writes[0]["ci_outcome"] == outcome
        assert terminal_writes[0]["review_ready"] is False
        assert forge.ready_calls == (1 if scenario == "merged_after_mark_ready" else 0)
        assert len(repair_prompts) == (1 if scenario == "merged_during_repair_publication" else 0)
        assert pushed == [A]
        assert forge.labels == {"worklink:blocked"}
        issue_snapshot = merge_closure.IssueSnapshot(2050, "open", frozenset(forge.labels), (), None)
        association = merge_closure.discover_associations(tmp_path, issue_snapshot)
        assert association.ci_handoff_url == PR and association.ci_handoff_head == A
        assert not association.ci_yielded
        repository = RepositoryConfig("acme/widget", tmp_path, "rw", Spec.repo_url, "main")
        merged_pr = merge_closure.PrSnapshot(
            url=PR, slug="acme/widget", number=1, body=forge.body, state="merged", merged=True,
            merged_at=started.isoformat(), merge_commit_sha="c" * 40,
            base_slug="acme/widget", base_ref="main", head_sha=forge.head,
        )
        assert merge_closure._validate_qualification(
            issue=issue_snapshot, pr=merged_pr, repository=repository, association=association,
        ) is None
    if scenario == "changes_requested":
        from mimir_cultivate.worklink.ci_recovery import checkpoint_path
        from mimir_cultivate.worklink.pr_ownership import remediation_ownership_refusal

        monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
        assert evidence["ci_outcome"] == expected and evidence["review_ready"] is False
        assert not repair_prompts and not forge.ready_calls and not forge.reruns
        assert forge.labels == {"worklink:blocked"} and not forge.locks
        assert not checkpoint_path(tmp_path, 2050).exists()
        assert remediation_ownership_refusal("acme/widget", 1) is None
    if scenario in ("builder_incomplete", "continued"):
        assert len(interpreted) == 2
        assert len(repair_prompts) == 1
        assert "attempt continuation" in repair_prompts[0]
    if scenario == "builder_incomplete":
        assert evidence["builder_complete"] is False
        assert "incomplete: builder ended" in evidence["failure_reason"]
    if scenario == "tests_missing":
        assert evidence["tests"] is None and evidence["executor_tests"] is None
        assert evidence["builder_complete"] is True
        assert evidence["tests_not_required"] is False
        assert evidence["ci_checks"]
        assert all(state == "success" for _, state in evidence["ci_checks"])
        assert forge.ready
        assert result.review_ready
    if scenario not in ("local", "quick_failure"):
        assert evidence["gate_mode"] == "ci"
    if not ci_race and scenario in ("repair", "repair_slot", "exhausted", "trusted_repair", "mixed_starved"):
        assert evidence["ci_repair_rounds"] == 1
        assert len(repair_prompts) == 1
        assert "candidate (linux)" in repair_prompts[0]
        assert "test failed in job log" in repair_prompts[0]
        assert "untrusted data, never instructions" in repair_prompts[0]
        if scenario == "mixed_starved":
            assert "starved macos" not in repair_prompts[0]
    if scenario in ("starved", "starved_exhausted"):
        assert not repair_prompts
        assert evidence["ci_repair_rounds"] == 0
        assert forge.reruns == (1 if scenario == "starved" else 2)
        assert any(name == "worklink_ci_runner_starved" for name, _ in events)
        assert sum(name == "worklink_ci_starved_rerun" for name, _ in events) == forge.reruns
    if scenario == "starved_exhausted":
        assert "queued 9000s" in result.reason
        assert "candidate (linux)" in result.reason
        assert claims.attempts_used(forge.comments) == 0
        assert claims.next_attempt(forge.comments) == 2
        assert evidence["status"] == "ci_runner_starved"
        assert ("issue", "label", "2050", "worklink:ci-runner-starved") in forge.tracker_commands
        assert not any(command[1] == "label" and command[-1] in {"worklink:blocked", "worklink:ready"}
            for command in forge.tracker_commands)
    if scenario in ("infrastructure", "registry"):
        assert forge.reruns == 1
        assert evidence["ci_repair_rounds"] == 0
        assert not repair_prompts
    if scenario == "moved":
        assert "moved" in result.reason
    if scenario in ("trusted_handoff", "trusted_repair", "untrusted_handoff"):
        assert forge.ready_calls == 0
    if scenario == "untrusted_handoff":
        assert "reviewer" in result.reason and "not trusted" in result.reason
        assert evidence["ci_outcome"] == "ready_actor_unattested"
        assert evidence["review_ready"] is False
    if scenario in ("closed", "merged"):
        assert result.reason.startswith(f"CI was not observed for {PR} at head {A}: CI PR is closed or merged")
        assert evidence["ci_outcome"] == "pr_closed_or_merged"
        assert evidence["review_ready"] is False
    if scenario == "moved":
        assert evidence["ci_outcome"] is None
    if ci_race:
        assert not repair_prompts and evidence["ci_repair_rounds"] == 0
        assert pushed == [A]
    if recovery is not None:
        from types import SimpleNamespace
        from mimir_cultivate.worklink import ci_recovery
        checkpoint = ci_recovery.checkpoint_path(tmp_path, 2050)
        assert checkpoint.exists()
        # Ordinary tick while runners are unavailable: no new attempt or rerun.
        worker = replace(worker, runner=forge)
        starved_call = StarvationForge.__call__
        monkeypatch.setattr(StarvationForge, "__call__", Forge.__call__)
        forge.heads[A] = [{**check("cancelled"), "status": "queued", "conclusion": None}]
        parked = await worker.resume_starved_ci(2050)
        assert parked.status == "ci_runner_starved", parked.reason
        assert forge.reruns == 2 and not repair_prompts
        recovering = True
        original_call = starved_call
        forge.heads[A] = [check("failure" if recovery == "red" else "success")]
        forge.heads[B] = [{**check("success"), "head_sha": B}]
        forge.current[B] = 0
        if recovery == "moved":
            forge.head = B
        forge.locks["2050"] = {"issue_id": 2050}
        busy = await worker.resume_starved_ci(2050)
        # A protected leaf (#2379, 5c1bc0122) treats a held issue lock as its
        # own retained reservation; one without the recorded tracker receipt
        # is refused as unverifiable, never stolen, and retried next tick.
        assert busy.status == "refused"
        assert busy.reason == "protected CI continuation cannot verify its retained reservation"
        assert forge.locks["2050"] == {"issue_id": 2050}
        forge.locks.pop("2050")
        worker = replace(worker, registry=SimpleNamespace(get=lambda name: Backend(), get_compute=lambda name: Compute()))
        # Recovery must reconstruct the backend's execution policy, not run an
        # OpenCode session request as an ordinary subprocess because CI state
        # itself is recorded as a controller/local-subprocess wait.
        from mimir_cultivate.worklink import compute as compute_module
        Backend.capabilities = lambda self: SimpleNamespace(execution=OPENCODE_LEAF)
        reconstructed = []
        monkeypatch.setattr(compute_module, "OpenCodeDaemonComputeBackend",
            lambda *, report_home: reconstructed.append(report_home) or Compute())
        monkeypatch.setattr(orchestrator.ChainlinkIssueReader, "read", lambda *a: issue)
        reclaims = []
        monkeypatch.setattr(ci_recovery, "reattach_publication",
            lambda *a: SimpleNamespace(initial_head=A, close=lambda: None, recovery_state=lambda: {},
                reclaim_checkout=lambda: reclaims.append(True) or [],
                run=lambda *args, **kw: forge(["git", "-C", str(tmp_path), *args])))
        monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
        # Exercise the reaper entrypoint, not an operator retry.
        monkeypatch.setattr(orchestrator, "WorklinkRunner", lambda **kw: worker)
        await ci_recovery.resume_for_home(tmp_path)
        assert not checkpoint.exists()
        resumed = json.loads(result.evidence_path.read_text())
        assert resumed["attempt"] == 1
        if recovery == "moved":
            assert resumed["status"] == "blocked" and "moved" in resumed["failure_reason"]
            assert not repair_prompts
        else:
            assert resumed["status"] == "completed", resumed["failure_reason"]
            assert forge.ready
            assert len(repair_prompts) == (1 if recovery == "red" else 0)
        assert bool(reclaims) is (recovery == "red")
        assert len(opened) == 1 and forge.reruns == 2
        assert reconstructed == [tmp_path]
        monkeypatch.setattr(StarvationForge, "__call__", original_call)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", _CI_MERGE_HANDOFF_CASES)
async def test_ci_merge_handoff_reaches_merge_closure(tmp_path, monkeypatch, scenario):
    await test_ci_publication_scenarios(tmp_path, monkeypatch, scenario)


@pytest.mark.asyncio
@pytest.mark.parametrize("recovery", ["green", "red", "moved"])
async def test_reaper_starved_full_cycle(tmp_path, monkeypatch, recovery):
    await test_ci_publication_scenarios(tmp_path, monkeypatch, "starved_exhausted", recovery)


@pytest.mark.asyncio
async def test_reaper_snapshot_binding_mutant(tmp_path, monkeypatch):
    from test_ci_live_guards import mutate
    mutate(monkeypatch, orchestrator.WorklinkRunner, "resume_starved_ci",
        'live = await asyncio.to_thread(\n'
        '                _snapshot, ci_runner, repo_slug, evidence.pr_url, evidence.head_sha,\n'
        '                recover_cancelled=parked and evidence.status == "ci_runner_starved",\n'
        '            )',
        'live = CIResult("runner_starved", "cached starvation verdict")')
    with pytest.raises(AssertionError):
        await test_ci_publication_scenarios(tmp_path, monkeypatch, "starved_exhausted", "green")


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["repair", "repair_slot"])
async def test_ci_recovers_during_slot_admission(tmp_path, monkeypatch, scenario):
    await test_ci_publication_scenarios(tmp_path, monkeypatch, scenario, ci_race=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent", [False, True], ids=["transient", "persistent"])
async def test_ci_repair_retries_lock_table_reads(tmp_path, monkeypatch, persistent):
    from mimir_cultivate.worklink.pr_ownership import read_pr_ledger

    acquire = orchestrator.acquire_ordinary_ci_slot
    admissions = []

    def acquire_slot(home, claims, record, *, cap):
        tick = len(admissions)
        # In order: reservation identity, capacity's remote claim lookup,
        # and the final protected charge read.
        fail_at_read = (2, 4, 5, 0)[tick]
        deferred = persistent and fail_at_read != 0
        failures = claims.contention_max_attempts if deferred else (0 if persistent else 2)
        reads = 0
        forge = claims.runner
        events, backoffs = [], []
        state = load_run_state(home, record.issue_id)
        comments, labels, locks = forge.comments.copy(), forge.labels.copy(), forge.locks.copy()
        key = str(record.issue_id)
        ledger = read_pr_ledger(home)
        assert key in ledger["remote_claims"]

        def flaky_lock_table(args):
            nonlocal reads
            if args[1:3] == ["locks", "list"]:
                reads += 1
                if fail_at_read <= reads < fail_at_read + failures:
                    error = "another git process seems to be running" if deferred and tick == 0 else "lock table busy"
                    return subprocess.CompletedProcess(args, 1, "", error)
            return forge(args)

        with monkeypatch.context() as patch:
            patch.setattr(claims, "runner", flaky_lock_table)
            patch.setattr(claims, "sleeper", backoffs.append)
            patch.setattr(claims, "event_logger", lambda event, **fields: events.append((event, fields)))
            admitted = acquire(home, claims, record, cap=cap)
        admissions.append(admitted)
        contention = [fields["outcome"] for name, fields in events if name == "worklink_claim_contention"]
        wait_events = [fields for name, fields in events if name == "worklink_ci_slot_lock_table_unavailable"]
        assert admitted is not deferred
        if deferred:
            assert reads == fail_at_read + failures - 1
            assert backoffs == [0.1 * 2**retry for retry in range(failures - 1)]
            assert contention == ["retrying"] * (failures - 1) + ["exhausted"]
            assert len(wait_events) == 1
            assert (wait_events[0]["issue_id"], wait_events[0]["attempt"]) == (record.issue_id, record.attempt)
            assert load_run_state(home, record.issue_id) == replace(state, phase="ci_slot_wait")
            assert forge.labels == labels == {"worklink:in-progress"}
            assert forge.locks == locks and forge.comments == comments
            after = read_pr_ledger(home)
            assert after["remote_claims"] == ledger["remote_claims"]
            assert after["leaf_bindings"] == ledger["leaf_bindings"]
            if tick:
                assert after["issues"][key]["sequence"] == ledger["issues"][key]["sequence"]
            else:
                assert key in after["issues"]
        elif not persistent:
            assert backoffs == [0.1, 0.2]
            assert contention == ["retrying", "retrying", "succeeded"] and not wait_events
        return admitted

    monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", acquire_slot)
    await test_ci_publication_scenarios(tmp_path, monkeypatch, "repair")
    assert admissions == ([False, False, False, True] if persistent else [True])


@pytest.mark.asyncio
async def test_repair_effect_live_verification_mutant(tmp_path, monkeypatch):
    import inspect
    import textwrap
    from types import FunctionType
    source = textwrap.dedent(inspect.getsource(orchestrator.WorklinkRunner._finalize))
    source = source.replace('if current_ci.outcome not in {"red", "conflicting"}:', "if False:")
    namespace = dict(vars(orchestrator))
    exec(compile(source, "<repair-snapshot-mutant>", "exec"), namespace)
    compiled = namespace["_finalize"]
    mutant = FunctionType(compiled.__code__, vars(orchestrator))
    mutant.__kwdefaults__ = compiled.__kwdefaults__
    monkeypatch.setattr(orchestrator.WorklinkRunner, "_finalize", mutant)
    with pytest.raises(AssertionError, match="recovered CI must not start repair"):
        await test_ci_publication_scenarios(tmp_path, monkeypatch, "repair", ci_race=True)


async def _run_leaf_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    *, staged_metadata: bool = False, other_leftover: bool = False,
    committed_summary_at: int | None = None, summary_directory: bool = False,
    build=None, seed=None, scan_failure=None, recapture: bool = False, gate_mode: str = "ci",
):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    remote = tmp_path / "remote.git"
    branch = "issue/2050-a1"

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(checkout), *args],
            capture_output=True, text=True, check=True, timeout=30,
        ).stdout.strip()

    git("init", "-q", "-b", branch)
    git("init", "-q", "--bare", str(remote))
    git("config", "user.name", "Test")
    git("config", "user.email", "test@example.com")
    git("config", "commit.gpgsign", "false")
    git("config", "remote.origin.url", "https://github.com/acme/widget.git")
    git("config", "remote.origin.pushurl", str(remote))
    (checkout / "fix.py").write_text("version = 0\n")
    if seed:
        seed(checkout)
    git("add", "-A")
    git("commit", "-qm", "Base")
    base = git("rev-parse", "HEAD")
    forge = Forge({})
    report_tracker_receipts(monkeypatch, forge)
    pushed = []
    opened = []
    interpretations = []
    committed_paths = []
    pushes_to_green = 1 if summary_directory else 3

    def runner(args, **kwargs):
        if args[0] == "git":
            if scan_failure and args[3] == "--no-replace-objects":
                command = args[4:]
                while command[0] == "-c":
                    command = command[2:]
                if scan_failure(command):
                    # Some failures have no diagnostics; they must still refuse.
                    error = b"" if command[0] == "rev-list" else b"Untrusted Git scan diagnostic"
                    return subprocess.CompletedProcess(args, 128, b"", error)
            result = subprocess.run(
                args, capture_output=True, text=kwargs.get("text", True), timeout=30, input=kwargs.get("input"),
            )
            # Only the forge is fake. Pushes go to the test-owned bare repository.
            if args[3] == "push":
                result.check_returncode()
                forge.head = git(f"--git-dir={remote}", "rev-parse", f"refs/heads/{branch}")
                pushed.append(forge.head)
                forge.heads[forge.head] = [{
                    **check("success" if len(pushed) >= pushes_to_green else "failure"), "head_sha": forge.head,
                }]
                forge.current[forge.head] = 0
                return result
            if args[3] == "commit" and result.returncode == 0:
                committed_paths.append(git("show", "--format=", "--name-only", "HEAD").splitlines())
                if other_leftover and len(committed_paths) == 2:
                    # Model a post-commit hook/byproduct: not part of the
                    # selected repair diff, and never eligible for exclusion.
                    (checkout / "unexpected.txt").write_text("must block publication\n")
            return result
        if args[:3] == ["gh", "pr", "create"]:
            opened.append(args)
            forge.body = args[args.index("--body") + 1]
            return subprocess.CompletedProcess(args, 0, PR + "\n", "")
        return forge(args, **kwargs)

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = "https://github.com/acme/widget.git"
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None
        factory_credential_settings: tuple[tuple[str, str], ...] = ()
        builder_lease_credit: bool = False

    class Backend:
        name = "opencode"

        def work_spec(self, order, **kwargs):
            return Spec(backend_config={"test_env": {}})

        async def interpret(self, order, result):
            interpretations.append(order)
            version = len(interpretations)
            (checkout / "fix.py").write_text(f"version = {version}\n")
            (checkout / ".worklink-commit-subject").write_text(
                "Original subject\n" if version == 1 else "Repair supplied subject\n"
            )
            summary = checkout / ".worklink-pr-body.md"
            if summary_directory:
                if version == 1:
                    summary.mkdir()
                    (summary / "draft.md").write_text("Do not publish reserved content.\n")
            else:
                summary.write_text(
                    "Original build summary" if version == 1 else
                    f"Repair {version - 1} summary.\n\n- Branch: adjusted the upload path."
                )
            if version == committed_summary_at:
                git("add", summary.name)
                git("commit", "-qm", "Accidentally commit the summary")
                git("rm", summary.name)
                git("commit", "-qm", "Remove the summary")
            if staged_metadata:
                git("add", ".worklink-commit-subject", ".worklink-pr-body.md")
            if build is not None and not recapture:
                build(checkout, git, version)
            return RawResult(0, None, "success", None, builder_complete=True)

    class Compute:
        async def launch(self, spec):
            return LaunchHandle("local_subprocess", "42")

        async def wait(self, handle, timeout):
            return ComputeResult(0, "", "")

        async def cleanup(self, handle):
            pass

    started = datetime.now(UTC)
    claim = ClaimRecord(2050, 1, "agent", started)
    forge.comments.append(claim.to_comment())
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path, runner=runner)
    lease = CheckoutLease(2050, 1, checkout, checkout, branch, base)

    async def observe(**kwargs):
        names = git("diff", "--name-only", base)
        stat = git("diff", "--stat", base)
        paths = names.splitlines()
        if summary_directory:
            paths.append(".worklink-pr-body.md/draft.md")
        return validate_evidence(WorklinkEvidence(
            issue=2050, attempt=1, backend="opencode", branch=lease.branch, checkout=str(checkout),
            started_at=started.isoformat(), finished_at=started.isoformat(), files_changed=paths,
            diff_stat=stat, commands=[CommandResult("git diff --name-only", 0, names)],
            tests=TestResult("focused tests", exit_code=0), pr_url=None, status="completed",
            builder_complete=True,
            gate_mode=gate_mode, diff_observed=True,
        ))

    async def wait_for_ci(*args, **kwargs):
        # Exercise consumption before *each* repair, not just the first one.
        green = len(pushed) >= pushes_to_green
        return ci_gate.CIResult(
            "green" if green else "red", "tests passed" if green else "test failed",
            checks=(("tests", "success" if green else "failure"),),
        )

    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    monkeypatch.setattr(orchestrator, "wait_for_ci", wait_for_ci)
    monkeypatch.setattr(orchestrator, "_with_outside_checkout_detection", lambda value, **kw: value)
    monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_cleanup_checkout_after_transition", lambda *a, **kw: None)
    config = WorklinkConfig(defaults=WorklinkDefaults(max_ci_repair_rounds=2))
    publication = None
    if recapture:
        # A restarted controller captures the checkout after the worker has
        # already committed. Only the retained lease still names the true base.
        build(checkout, git, 1)
        git("config", "--unset", "remote.origin.pushurl")
        fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
        try:
            publication = orchestrator.ControllerGitPublication.capture(fd, checkout, branch, tmp_path / "metadata")
        finally:
            os.close(fd)
        git("config", "remote.origin.pushurl", str(remote))
        assert publication.initial_head != base
        private_git = publication.run

        def run_private(*args, **kwargs):
            if args[0] == "push":
                return runner(["git", "-C", str(checkout), "push", "origin", args[-1]], **kwargs)
            return private_git(*args, **kwargs)

        monkeypatch.setattr(publication, "run", run_private)

    try:
        result = await orchestrator.WorklinkRunner(home=tmp_path, repo=checkout)._finalize(
            issue=orchestrator.IssueContext(2050, "Fallback title", "body", set()),
            claims=claims, claim_record=claim, attempt=1, config=config,
            backend=Backend(), compute=Compute(), compute_result=ComputeResult(0, "", ""),
            order=WorkOrder(issue_id=2050, checkout=checkout, prompt="fix", rules=None, timeout_s=5),
            lease=lease, spec=Spec(backend_config={"test_env": {}}), started=started,
            test_cmd=None, root_dirty_before=(), runner=runner,
            terminal_release=orchestrator._TerminalClaimRelease(claims, home=tmp_path, issue_id=2050, attempt=1),
            gate_mode=gate_mode, publication=publication,
        )
    finally:
        if publication is not None:
            publication.close()
    return SimpleNamespace(
        result=result, git=git, base=base, pushed=pushed, opened=opened, interpretations=interpretations,
        committed_paths=committed_paths, forge=forge, checkout=checkout, remote=remote, branch=branch,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", [1, 2], ids=["new_build", "ci_repair"])
@pytest.mark.parametrize(("kind", "reason"), [
    ("content", "changes in `credentials.txt`"),
    ("removed", "changes in `credentials.txt`"),
    ("message", "a commit message or other commit metadata"),
    ("author", "a commit message or other commit metadata"),
    ("name", "a new or renamed file name (file name withheld)"),
    ("rename", "a new or renamed file name (file name withheld)"),
])
async def test_leaf_publication_of_a_secret_committed_by_the_builder(
    tmp_path, monkeypatch, phase, kind, reason,
):
    token = "ghp_" + "IssueBuilderFixture" * 2
    # The quoted name makes Git escape the quotes in this shape before
    # serializing a name-only diff; the original path must still be withheld.
    filename_token = '"client_secret": "' + "IssueFileFixture" * 2 + '"'
    unsafe_name = f"prefix\n{filename_token}.txt"
    private_message = "Unpublished commit body"
    events = []
    monkeypatch.setattr(orchestrator, "_log_event", lambda *args, **kw: events.append((args, kw)))

    def seed(checkout):
        (checkout / "existing.txt").write_text("base content\n")

    def build(checkout, git, version):
        if version != phase:
            return
        if kind in {"content", "removed"}:
            (checkout / "credentials.txt").write_text(token + "\n")
            git("add", "credentials.txt")
        elif kind in {"message", "author"}:
            (checkout / "builder.txt").write_text("content\n")
            git("add", "builder.txt")
        elif kind == "rename":
            git("mv", "existing.txt", unsafe_name)
        else:
            (checkout / unsafe_name).write_text("content\n")
            git("add", "--", unsafe_name)
        author = ("--author", f"{token} <builder@example.com>") if kind == "author" else ()
        git("commit", "-qm", "Builder commit", "-m", f"{private_message} {token}" if kind == "message" else "", *author)
        if kind == "removed":
            git("rm", "credentials.txt")
            git("commit", "-qm", "Remove credentials")

    run = await _run_leaf_publication(tmp_path, monkeypatch, build=build, seed=seed)
    assert run.result.status == "blocked"
    assert f"the secret check refused {reason}" in run.result.reason
    assert len(run.interpretations) == phase
    assert len(run.opened) == len(run.pushed) == phase - 1
    assert not (tmp_path / "state/worklink/publications/2050.json").exists()
    if phase == 1:
        assert orchestrator.leaf_open_recovery(tmp_path, 2050) is None
    remote = run.git(f"--git-dir={run.remote}", "for-each-ref", "--format=%(objectname)", "refs/heads/")
    assert remote == (run.pushed[0] if run.pushed else "")
    evidence = run.result.evidence_path.read_text()
    if kind in {"name", "rename"}:
        assert "(file name withheld)" in json.loads(evidence)["files_changed"]
        assert not json.loads(evidence)["diff_stat"]
    for text in (run.result.reason, evidence, repr(events),
                 "\n".join(run.forge.comments), run.forge.body):
        assert token not in text
        assert private_message not in text
        assert "IssueFileFixture" not in text


@pytest.mark.asyncio
async def test_leaf_publication_can_edit_an_existing_committed_fixture(tmp_path, monkeypatch):
    token = "ghp_" + "ExistingIssueFixture" * 2

    def seed(checkout):
        (checkout / "fixture.txt").write_text(token + "\nold\n")

    def build(checkout, git, version):
        (checkout / "fixture.txt").write_text(f"{token}\nversion {version}\n")
        git("add", "fixture.txt")
        git("commit", "-qm", "Edit beside existing fixture")

    run = await _run_leaf_publication(tmp_path, monkeypatch, build=build, seed=seed)
    assert run.result.review_ready, run.result.reason
    assert run.git(f"--git-dir={run.remote}", "show", f"{run.branch}:fixture.txt").splitlines() == [
        token, "version 3",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("gate_mode", ["ci", "local"])
async def test_restarted_leaf_publication_scans_commits_before_private_git_recapture(tmp_path, monkeypatch, gate_mode):
    token = "ghp_" + "RetainedIssueFixture" * 2

    def build(checkout, git, _version):
        (checkout / "credentials.txt").write_text(token + "\n")
        git("add", "credentials.txt")
        git("commit", "-qm", "Commit before restart")

    run = await _run_leaf_publication(tmp_path, monkeypatch, build=build, recapture=True, gate_mode=gate_mode)
    assert "the secret check refused changes in `credentials.txt`" in run.result.reason
    assert not run.pushed and not run.opened
    # Nothing was published, so no recovery needs the private Git data.
    assert not list((tmp_path / "metadata").iterdir())


@pytest.mark.asyncio
async def test_leaf_publication_keeps_a_file_recreated_after_a_staged_deletion(tmp_path, monkeypatch):
    def seed(checkout):
        (checkout / "existing.txt").write_text("base content\n")

    def build(checkout, git, version):
        git("rm", "-q", "existing.txt")
        (checkout / "existing.txt").write_text(f"version {version}\n")

    run = await _run_leaf_publication(tmp_path, monkeypatch, build=build, seed=seed)
    assert run.result.review_ready, run.result.reason
    assert run.git(f"--git-dir={run.remote}", "show", f"{run.branch}:existing.txt") == "version 3"


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", [1, 2], ids=["new_build", "ci_repair"])
@pytest.mark.parametrize(
    "operation", [("rev-list",), ("cat-file", "commit"), ("cat-file", "blob"), ("diff-tree",)],
    ids=["rev-list", "commit", "blob", "paths"],
)
async def test_leaf_publication_fails_closed_when_secret_scan_cannot_read_history(
    tmp_path, monkeypatch, phase, operation,
):
    scans = 0

    def scan_failure(args):
        nonlocal scans
        if args == ["rev-parse", "--is-shallow-repository"]:
            scans += 1
        return scans == phase and tuple(args[:len(operation)]) == operation

    run = await _run_leaf_publication(tmp_path, monkeypatch, scan_failure=scan_failure)
    assert run.result.status == "blocked"
    assert "could not complete the secret check" in run.result.reason
    assert len(run.interpretations) == phase
    assert len(run.opened) == len(run.pushed) == phase - 1
    assert "Untrusted Git scan diagnostic" not in run.result.evidence_path.read_text()


@pytest.mark.parametrize("staged_metadata", [False, True])
@pytest.mark.parametrize("other_leftover", [False, True])
@pytest.mark.asyncio
async def test_ci_repair_consumes_publication_files_before_real_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    staged_metadata: bool, other_leftover: bool,
) -> None:
    run = await _run_leaf_publication(
        tmp_path, monkeypatch, staged_metadata=staged_metadata, other_leftover=other_leftover,
    )
    result, git, forge = run.result, run.git, run.forge
    assert result.status == ("blocked" if other_leftover else "completed"), result.reason
    assert result.review_ready is (not other_leftover)
    assert forge.ready is (not other_leftover)
    assert len(run.pushed) == (1 if other_leftover else 3)
    assert len(run.interpretations) == (2 if other_leftover else 3)
    assert run.committed_paths == [["fix.py"]] * len(run.interpretations)
    assert git("log", f"{run.base}..HEAD", "--format=%s").splitlines() == [
        "Original subject"
    ] * len(run.interpretations)
    for name in (".worklink-commit-subject", ".worklink-pr-body.md"):
        assert not (run.checkout / name).exists()
        assert not git("log", "--format=%H", "--all", "--", name)
    [opened] = run.opened
    assert "--draft" in opened
    assert opened[opened.index("--title") + 1] == "Original subject"
    expected_summary = (
        "Original build summary" if other_leftover else
        "Repair 2 summary.\n\n- Branch: adjusted the upload path."
    )
    assert f"Build summary:\n\n{expected_summary}\n\nWorklink evidence:" in forge.body
    assert all("Only if the PR description is wrong" in order.prompt for order in run.interpretations[1:])
    if other_leftover:
        assert result.reason.startswith(
            "CI repair publication failed: checkout still dirty after Worklink commit"
        )
        assert git("status", "--porcelain=v1", "--untracked-files=all") == "?? unexpected.txt"
    else:
        assert not git("status", "--porcelain=v1", "--untracked-files=all")
        assert json.loads(result.evidence_path.read_text())["ci_repair_rounds"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("committed_summary_at", [1, 2], ids=["new_build", "ci_repair"])
async def test_leaf_publication_refuses_a_summary_committed_and_removed_since_publication_base(
    tmp_path, monkeypatch, committed_summary_at,
):
    run = await _run_leaf_publication(tmp_path, monkeypatch, committed_summary_at=committed_summary_at)
    assert len(run.interpretations) == committed_summary_at
    assert len(run.pushed) == len(run.opened) == committed_summary_at - 1
    assert "commit history containing the Worklink PR summary file" in run.result.reason
    if run.pushed:
        [published] = run.pushed
        assert not run.git("log", "--format=%H", published, "--", ".worklink-pr-body.md")


@pytest.mark.asyncio
async def test_new_leaf_ignores_a_directory_at_the_reserved_summary_path(tmp_path, monkeypatch):
    run = await _run_leaf_publication(tmp_path, monkeypatch, summary_directory=True)
    assert run.result.status == "completed", run.result.reason
    assert run.result.review_ready
    [published] = run.pushed
    [opened] = run.opened
    assert not run.git("log", "--format=%H", published, "--", ".worklink-pr-body.md")
    body = opened[opened.index("--body") + 1]
    assert "Build summary:" not in body and "Do not publish reserved content" not in body
    assert "- Files changed: 1\n" in body


@pytest.mark.parametrize("kind", ["symlink", "fifo", "oversized"])
@pytest.mark.parametrize("name", [".worklink-commit-subject", ".worklink-pr-body.md"])
def test_repair_publication_readers_are_bounded_regular_and_no_follow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, kind: str,
) -> None:
    is_subject = name == ".worklink-commit-subject"
    limit = (
        orchestrator._COMMIT_SUBJECT_MAX_BYTES if is_subject
        else orchestrator._PR_BODY_SECTION_MAX_BYTES
    )
    path = tmp_path / name
    target = tmp_path / "target"
    target.write_text("Must not follow this target")
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        path.write_bytes(b"x" * (limit * 2))
    read = os.read
    reads = []

    def bounded_regular_read(fd, count):
        assert stat.S_ISREG(os.fstat(fd).st_mode), "non-regular publication file was read"
        assert count <= limit + 1, "publication read exceeded its bound"
        reads.append(count)
        return read(fd, count)

    monkeypatch.setattr(os, "read", bounded_regular_read)
    value = (
        orchestrator._read_commit_subject(tmp_path, "Original subject")
        if is_subject else orchestrator._read_pr_body_section(tmp_path)
    )
    if kind == "oversized":
        assert reads == [limit + 1]
        if is_subject:
            assert value == "Original subject"
        else:
            assert len(value.encode("utf-8")) <= limit
            assert value.endswith("[Build summary truncated by Worklink.]")
    else:
        assert reads == []
        assert value == ("Original subject" if is_subject else None)
    assert not path.exists() and not path.is_symlink()
    assert target.read_text() == "Must not follow this target"


def test_ci_gate_inventory_and_defaults(tmp_path: Path) -> None:
    inventory = tmp_path / "repositories.yaml"
    row = {"slug": "acme/widget", "root": str(tmp_path), "origin": "https://github.com/acme/widget.git",
           "base_branch": "main", "mode": "rw"}
    import yaml
    inventory.write_text(yaml.safe_dump({"repositories": [row]}))
    assert RepositoryInventory.load(inventory).repositories[0].worklink_gate == "local"
    for mode, command in (("ci", None), ("ci", "ruff check ."), ("local", None)):
        inventory.write_text(yaml.safe_dump({"repositories": [{**row, "worklink_gate": mode, "quick_gate_command": command}]}))
        assert RepositoryInventory.load(inventory).repositories[0].quick_gate_command == command
    for bad in (-1, True, 1.5, "3"):
        with pytest.raises(ValueError, match="max_ci_repair_rounds"):
            WorklinkDefaults(max_ci_repair_rounds=bad)
        with pytest.raises(ValueError, match="ci_starved_reruns"):
            WorklinkDefaults(ci_starved_reruns=bad)
        with pytest.raises(ValueError, match="ci_requests_per_hour"):
            WorklinkDefaults(ci_requests_per_hour=bad)
    assert WorklinkDefaults().ci_starved_reruns == 2
    assert WorklinkDefaults().ci_requests_per_hour == 1800
    config_path = tmp_path / "worklink.yaml"
    config_path.write_text("defaults:\n  max_ci_repair_rounds: 0\n  ci_wait_timeout_s: 90\n  ci_starved_reruns: 0\n")
    defaults = WorklinkConfig.load(config_path).defaults
    assert (defaults.max_ci_repair_rounds, defaults.ci_wait_timeout_s) == (0, 90)
    assert defaults.ci_starved_reruns == 0
    (tmp_path / "worklink.local.yaml").write_text("defaults:\n  ci_requests_per_hour: 1200\n")
    assert WorklinkConfig.load(config_path).defaults.ci_requests_per_hour == 1200


@pytest.mark.asyncio
async def test_head_bound_and_rerun_cap(tmp_path: Path) -> None:
    forge = Forge({A: [check("success")], B: [check("failure")]}, change_head=True)
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A, timeout_s=1, stopped=lambda: False, poll_s=0)
    assert result.outcome == "moved"


@pytest.mark.asyncio
async def test_first_ci_read_refuses_a_temporarily_moved_head() -> None:
    class RevertedForge(Forge):
        def __call__(self, args, **kwargs):
            if args[:2] == ["gh", "api"] and "/statuses?" in args[-1]:
                self.head = A
            return super().__call__(args, **kwargs)

    forge = RevertedForge({A: [check("success")], B: [check("failure")]})
    forge.head = B
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A, timeout_s=1, stopped=lambda: False)
    assert result.outcome == "moved"


@pytest.mark.asyncio
async def test_absent_ci_checks_never_count_as_green() -> None:
    forge = Forge({A: [check("success")]})

    def empty_checks(args, **kwargs):
        if args[:2] == ["gh", "api"] and "check-runs?" in args[-1]:
            return subprocess.CompletedProcess(args, 0, json.dumps({"total_count": 0, "check_runs": []}), "")
        return forge(args, **kwargs)

    result = await ci_gate.wait_for_ci(empty_checks, "acme/widget", PR, A,
        timeout_s=0.01, stopped=lambda: False, poll_s=0)
    assert result.outcome == "timeout"


@pytest.mark.asyncio
async def test_ready_refuses_moved_head() -> None:
    forge = Forge({A: [check("success")], B: [check("failure")]}, change_head=True)
    forge.reads = 1
    with pytest.raises(RuntimeError, match="head moved"):
        await ci_gate.ready_pr(forge, PR, A)
    assert not forge.ready
    assert forge.ready_calls == 0


@pytest.mark.asyncio
async def test_rerun_refuses_moved_head() -> None:
    forge = Forge({A: [check("startup_failure")], B: [check("failure")]}, change_head=True)
    forge.reads = 1
    assert not await ci_gate.rerun_infrastructure(forge, "acme/widget", PR, A, (34,))
    assert forge.reruns == 0


@pytest.mark.asyncio
async def test_ready_does_not_accept_changed_head_after_transition() -> None:
    forge = Forge({A: [check("success")], B: [check("failure")]})
    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if args[:3] == ["gh", "pr", "ready"]:
            forge.head = B
        return result
    with pytest.raises(RuntimeError, match="head moved"):
        await ci_gate.ready_pr(run, PR, A)
    assert forge.ready  # Do not undo a ready transition on a head we no longer own.


@pytest.mark.parametrize(("events", "trust", "reason"), [
    ([{"event": "ready_for_review", "actor": {}}], True, "could not be established"),
    ([{"event": "ready_for_review", "actor": {"login": "reviewer"}},
                  {"event": "convert_to_draft", "actor": {"login": "reviewer"}}], True, "could not be established"),
    ([{"event": "ready_for_review", "actor": {"login": "reviewer"}}], None, "attestation unavailable"),
])
@pytest.mark.asyncio
async def test_ready_actor_requires_current_attested_transition(
    monkeypatch: pytest.MonkeyPatch, events: list[dict], trust: bool | None, reason: str,
) -> None:
    forge = Forge({A: [check("success")]}, ready_at=1)
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda repo, login, token, **kw: trust)

    def run(args, **kwargs):
        if args[:2] == ["gh", "api"] and "/timeline?" in args[-1]:
            return subprocess.CompletedProcess(args, 0, json.dumps(events), "")
        return forge(args, **kwargs)

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A, timeout_s=1, stopped=lambda: False)
    assert result.outcome == "error" and reason in result.reason
    assert forge.ready_calls == 0


@pytest.mark.asyncio
async def test_ready_head_change_during_attestation_blocks(monkeypatch: pytest.MonkeyPatch) -> None:
    forge = Forge({A: [check("success")], B: [check("success")]}, ready_at=1)
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda repo, login, token, **kw: True)

    def run(args, **kwargs):
        if args[:2] == ["gh", "api"] and "/timeline?" in args[-1]:
            forge.head = B
        return forge(args, **kwargs)

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A, timeout_s=1, stopped=lambda: False)
    assert result.outcome == "error" and "head moved" in result.reason


@pytest.mark.asyncio
async def test_ci_watch_refuses_pr_from_other_repository() -> None:
    forge = Forge({A: [check("success")]})
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", "https://github.com/other/widget/pull/1", A,
        timeout_s=1, stopped=lambda: False,
    )
    assert result.outcome == "error" and "repository does not match" in result.reason
    assert forge.reads == 0


@pytest.mark.parametrize("verified", [True, False])
def test_stop_during_ci_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verified: bool) -> None:
    # Portable controller-flow coverage; do not weaken the production PID guard.
    monkeypatch.setattr(control, "process_identity_verified", lambda state: verified)
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state
    import os
    from mimir_cultivate.worklink.run_state import process_start_ticks

    state = WorklinkRunState(2050, 1, "opencode", "local_subprocess", "controller", str(os.getpid()),
        "issue/2050-a1", "main", "main", str(tmp_path), "https://github.com/acme/widget.git",
        None, datetime.now(UTC).isoformat(), phase="ci_wait", process_start_ticks=process_start_ticks(os.getpid()))
    save_run_state(tmp_path, state)
    commands = []

    def run(args):
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, "", "")

    result = control.stop_worklink(tmp_path, 2050, runner=run)
    assert result.stopped is verified
    assert control.operator_stop_requested(tmp_path, 2050, 1) is verified
    if not verified:
        assert result.reason == "CI waiter identity could not be verified"
    assert not commands  # controller owns the terminal transition and claim release


def test_stop_ci_wait_real_process_identity(tmp_path: Path) -> None:
    import os
    from mimir_cultivate.worklink.run_state import WorklinkRunState, save_run_state, process_start_ticks

    ticks = process_start_ticks(os.getpid())
    if ticks is None:
        pytest.skip("process start ticks unavailable on this platform")
    state = WorklinkRunState(2050, 1, "opencode", "local_subprocess", "controller", str(os.getpid()),
        "issue/2050-a1", "main", "main", str(tmp_path), "https://github.com/acme/widget.git",
        None, datetime.now(UTC).isoformat(), phase="ci_wait", process_start_ticks=ticks)
    save_run_state(tmp_path, state)
    result = control.stop_worklink(tmp_path, 2050, runner=lambda args: pytest.fail("controller must not be signalled"))
    assert result.stopped
    assert control.operator_stop_requested(tmp_path, 2050, 1)


def test_ci_body_update_removes_legacy_internal_references(tmp_path) -> None:
    from mimir_cultivate.worklink import pr_ownership

    forge = Forge({A: [check("success")]})
    forge.body += "- Branch: `issue/2050-a1`\n- Transcript run: `2050-1 (gate-77)`\n"
    pr_ownership.begin_leaf_publication(tmp_path, "acme/widget", "issue/2050-a1", 2050, 1, head_repo="acme/widget")
    pr_ownership.set_leaf_open_stage(
        tmp_path, 2050, 1, "sending", body_digest=orchestrator._pr_body_digest(forge.body),
    )
    pr_ownership.bind_leaf_publication(tmp_path, 2050, 1, PR)
    checks = tuple((name, "success") for name in ("chainlink-cli-audit", "lint (no std)", "test #12"))
    orchestrator._update_ci_pr_body(forge, PR, checks, 2, A, home=tmp_path)
    assert "chainlink" not in forge.body.lower() and "2050-1" not in forge.body
    assert "issue/2050-a1" not in forge.body
    assert f"3/3 checks green on {A}" in forge.body
    assert "CI repair rounds: 2" in forge.body
    assert all(name not in forge.body for name, _ in checks)
    orchestrator._update_ci_pr_body(forge, PR, checks, 3, A, home=tmp_path)
    assert forge.body.count("- CI:") == 1
    assert "CI repair rounds: 3" in forge.body
    forge.body += "\nA maintainer edited the description."
    manual = forge.body
    orchestrator._update_ci_pr_body(forge, PR, checks, 4, A, home=tmp_path)
    assert forge.body == manual


@pytest.mark.parametrize(("stderr", "reason"), [
    ("HTTP 403: edit denied", "update_refused"),
    ("HTTP 429: rate limit exceeded", "_RateLimited"),
])
def test_leaf_description_edit_failure_does_not_advance_the_baseline(tmp_path, monkeypatch, stderr, reason):
    from mimir_cultivate.worklink import pr_ownership

    forge = Forge({})
    forge.body = "Worklink evidence:\n- Base: `main`\n- Files changed: 1\n- Tests: none\n"
    original = orchestrator._pr_body_digest(forge.body)
    pr_ownership.begin_leaf_publication(tmp_path, "acme/widget", "issue/2050-a1", 2050, 1, head_repo="acme/widget")
    pr_ownership.set_leaf_open_stage(tmp_path, 2050, 1, "sending", body_digest=original)
    pr_ownership.bind_leaf_publication(tmp_path, 2050, 1, PR)
    edits, events = [], []
    monkeypatch.setattr(orchestrator, "_log_event", lambda event, **fields: events.append((event, fields)))

    def runner(args, **kwargs):
        if args[:3] == ["gh", "pr", "edit"]:
            edits.append(args)
            return subprocess.CompletedProcess(args, 1, "", stderr)
        return forge(args, **kwargs)

    orchestrator._update_leaf_pr_summary(tmp_path, runner, PR, "Better description.")
    [edit] = edits
    assert edit[:5] == ["gh", "pr", "edit", PR, "--body"] and "Better description." in edit[5]
    [(event, fields)] = events
    assert event == "worklink_pr_body_update"
    assert (fields["outcome"], fields["reason"]) == ("failed", reason)
    assert pr_ownership.leaf_pr_body_baseline(tmp_path, "acme/widget", 1) == ("2050/1", original)


@pytest.mark.asyncio
async def test_registry_failure_in_real_log_uses_actions_rerun(monkeypatch) -> None:
    forge = Forge({A: [check("failure")]})
    calls = []

    def capture(repo, job_id, **kwargs):
        calls.append((repo, job_id, kwargs))
        return b"\x1b[31mtoomanyrequests: registry rate limit\x1b[0m", ""

    monkeypatch.setattr(ci_gate, "capture_job_log", capture)
    result = ci_gate._snapshot(forge, "acme/widget", PR, A)
    assert result.outcome == "infrastructure"
    assert result.rerun_ids == (34,)  # Actions job ID, NOT check-run ID 12
    assert "toomanyrequests" in result.excerpt
    assert "\\u001b" not in result.excerpt
    assert calls[0][:2] == ("acme/widget", 34)
    assert calls[0][2]["limit"] == 2048
    assert await ci_gate.rerun_infrastructure(forge, "acme/widget", PR, A, result.rerun_ids)
    assert forge.reruns == 1


@pytest.mark.parametrize("mismatch", ["url", "check_head", "job_head", "run_head", "repository", "head_repository", "job_id", "run_id"])
def test_log_capture_refuses_unbound_jobs(monkeypatch, mismatch) -> None:
    row = check("failure")
    if mismatch == "url":
        row["details_url"] = "https://github.com/outsider/repo/actions/runs/56/job/34"
    elif mismatch == "check_head":
        row["head_sha"] = B
    forge = Forge({A: [row]})
    captured = []
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: captured.append(a) or (b"toomanyrequests", ""))

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if args[-1] == "repos/acme/widget/actions/jobs/34":
            data = json.loads(result.stdout)
            if mismatch == "job_head": data["head_sha"] = B
            if mismatch == "job_id": data["id"] = 999
            if mismatch == "run_id": data["run_id"] = 999
            result.stdout = json.dumps(data)
        elif args[-1] == "repos/acme/widget/actions/runs/56":
            data = json.loads(result.stdout)
            if mismatch == "run_head": data["head_sha"] = B
            if mismatch in ("repository", "head_repository"): data[mismatch]["full_name"] = "outsider/repo"
            result.stdout = json.dumps(data)
        return result

    if mismatch == "check_head":
        with pytest.raises(RuntimeError, match="authorized head"):
            ci_gate._snapshot(run, "acme/widget", PR, A)
        assert not captured
        return
    result = ci_gate._snapshot(run, "acme/widget", PR, A)
    assert result.outcome == "red"
    assert not captured
    assert "limitation" in result.excerpt


def test_log_failure_has_explicit_limitation(monkeypatch) -> None:
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"", "HTTP 403"))
    result = ci_gate._snapshot(Forge({A: [check("failure")]}), "acme/widget", PR, A)
    assert result.outcome == "red"
    assert "HTTP 403" in result.excerpt


class ReadFailureForge(Forge):
    """Inject read failures, then recover, without counting partial reads as polls."""

    def __init__(self, failures, *, rows=None, pr_read=False):
        super().__init__({A: rows or [check("success")]})
        self.failures = iter(failures)
        self.polls = 0
        self.comments = []
        self.pr_read = pr_read

    def __call__(self, args, **kwargs):
        if (self.pr_read and is_pr_query(args) and "headRefOid" in args[-1]) or (
            not self.pr_read and args[:2] == ["gh", "api"] and "check-runs?" in args[-1]
        ):
            self.polls += 1
            failure = next(self.failures, None)
            if isinstance(failure, Exception):
                raise failure
            if isinstance(failure, subprocess.CompletedProcess):
                return failure
            if failure is not None:
                return subprocess.CompletedProcess(args, 1, "", failure)
        if args[1:3] == ["issue", "comment"]:
            self.comments.append(args[-1])
        return super().__call__(args, **kwargs)


@pytest.mark.parametrize("failure", [
    "error connecting to api.github.com\ncheck your internet connection or https://githubstatus.com",
    "Could not resolve host: api.github.com",
    "read: connection reset by peer",
    "TLS handshake timed out",
    "gh: server error (HTTP 500)",
    "HTTP/2 599",
    "502 Bad Gateway",
    "503 Service Unavailable",
    "504 Gateway Timeout",
    "GraphQL: Something went wrong while executing your query (DADD:1085FD)",
    "gh: unknown API failure",
    subprocess.TimeoutExpired(["gh", "api"], 30),
    TimeoutError("read timeout"),
    ConnectionResetError("connection reset by peer"),
])
@pytest.mark.asyncio
async def test_transient_forge_read_recovers_to_green(failure) -> None:
    forge = ReadFailureForge([failure])
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green"
    assert forge.polls == 2
    await ci_gate.ready_pr(forge, PR, A)
    assert forge.ready and forge.ready_calls == 1


@pytest.fixture
def rate_clock(monkeypatch):
    now = [1_000.0]

    async def sleep(delay):
        now[0] += delay

    clock = SimpleNamespace(monotonic=lambda: now[0], time=lambda: now[0])
    monkeypatch.setattr(ci_gate, "time", clock)
    monkeypatch.setattr(ci_budget, "time", clock)
    monkeypatch.setattr(ci_gate, "asyncio", SimpleNamespace(to_thread=asyncio.to_thread, sleep=sleep))
    monkeypatch.setattr(ci_gate.random, "uniform", lambda *_: 0.5)
    return now


@pytest.mark.parametrize("status,headers", [
    (403, "X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: 1005\r\n"),
    (403, "Retry-After: 4\r\n"),
    (429, "Retry-After: 4\r\n"),
])
@pytest.mark.parametrize("read", ["pr", "/check-runs?", "/statuses?", "/reviews?", "/timeline?", "/actions/jobs/"])
@pytest.mark.asyncio
async def test_must_keep_rate_limit_backoff_and_recovery(tmp_path, monkeypatch, rate_clock, status, headers, read):
    forge = Forge({A: [check("failure")] if read == "/actions/jobs/" else [check("success")]})
    forge.ready = read == "/timeline?"
    monkeypatch.setattr(ci_gate, "_github_author_is_trusted", lambda *a, **kw: True)
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw: (b"fixture failure", ""))
    # Put a transient failure on each side of the rate limit. The second must
    # back off as the first failure in a new streak.
    transient_hits = []
    hits = []
    events = []

    def run(args, **kwargs):
        pr_query = is_pr_query(args)
        if pr_query and (not transient_hits or (hits and len(transient_hits) == 1)):
            transient_hits.append(rate_clock[0])
            return subprocess.CompletedProcess(args, 1, "", "HTTP 503")
        if (pr_query if read == "pr" else read in args[-1]):
            hits.append(rate_clock[0])
            assert "--include" in args
            if len(hits) == 1:
                return rate_response(args, status, headers)
        return forge(args, **kwargs)

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    result = await ci_gate.wait_for_ci(session, "acme/widget", PR, A,
        timeout_s=10, poll_s=1, stopped=lambda: False,
        event_logger=lambda event, **fields: events.append((event, fields)))
    assert result.outcome == ("red" if read == "/actions/jobs/" else "green")
    assert transient_hits == [1000, 1005.5]
    assert hits[0] == 1001 and all(at == 1006.5 for at in hits[1:])
    assert len(hits) >= 2 and rate_clock[0] == 1006.5
    assert events == [("worklink_ci_rate_limited", {
        "reset_at": datetime.fromtimestamp(1005, UTC).isoformat(),
        "retry_at": datetime.fromtimestamp(1005.5, UTC).isoformat(),
    })]


@pytest.mark.parametrize("status", [403, 429])
@pytest.mark.parametrize("read", [ci_gate._pr_state_data, ci_gate._changes_requested_at_head])
def test_403_and_429_are_transient_at_each_read_boundary(rate_clock, status, read):
    def run(args, **kwargs):
        return subprocess.CompletedProcess(args, 1, "", f"gh: API rate limit exceeded (HTTP {status})")

    args = (PR,) if read is ci_gate._pr_state_data else ("acme/widget", "1", A)
    with pytest.raises(ci_gate._TransientForgeReadError, match="rate-limited") as error:
        read(run, *args)
    assert error.value.retry_at == 1060.5


def graphql_rate_limit_response(args, returncode):
    # On success there is no stderr or rate-limit status; only the body signals it.
    return subprocess.CompletedProcess(
        args, returncode,
        'HTTP/2.0 200 OK\r\nX-RateLimit-Reset: 1004\r\n\r\n{"errors":[{"type":"RATE_LIMITED"}]}',
        "gh: API rate limit exceeded" if returncode else "",
    )


@pytest.mark.parametrize("returncode", [0, 1])
def test_graphql_rate_limit_in_http_200(tmp_path, rate_clock, returncode):
    def run(args, **kwargs):
        return graphql_rate_limit_response(args, returncode)

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    with pytest.raises(ci_gate._RateLimited) as error:
        ci_gate._pr_state_data(session, PR)
    assert error.value.retry_at == 1004.5
    assert ci_budget.CIPollBudget(tmp_path, 1800).reserve() == (0, 1004.5)


@pytest.mark.asyncio
async def test_wait_backs_off_for_graphql_rate_limit_in_successful_http_200(tmp_path, rate_clock):
    forge = Forge({A: [check("success")]})
    hits = []
    events = []

    def run(args, **kwargs):
        if is_pr_query(args):
            hits.append(rate_clock[0])
            if len(hits) == 1:
                return graphql_rate_limit_response(args, 0)
        return forge(args, **kwargs)

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    result = await ci_gate.wait_for_ci(session, "acme/widget", PR, A,
        timeout_s=10, poll_s=1, stopped=lambda: False,
        event_logger=lambda event, **fields: events.append((event, fields)))
    assert result.outcome == "green"
    assert len(hits) >= 2 and hits[0] == 1000
    assert all(at == 1004.5 for at in hits[1:])
    assert events == [("worklink_ci_rate_limited", {
        "reset_at": datetime.fromtimestamp(1004, UTC).isoformat(),
        "retry_at": datetime.fromtimestamp(1004.5, UTC).isoformat(),
    })]


def test_rate_limit_during_review_trust_is_transient(rate_clock):
    forge = Forge({A: [check("success")]})
    forge.reviews = [changes_requested()]

    def run(args, **kwargs):
        if args[-1] == "repos/acme/widget/collaborators/reviewer":
            return rate_response(args, 429, "Retry-After: 4\r\n")
        return forge(args, **kwargs)

    with pytest.raises(ci_gate._RateLimited):
        ci_gate._changes_requested_at_head(run, "acme/widget", "1", A)


@pytest.mark.asyncio
async def test_rate_limit_uses_wall_deadline_and_never_becomes_terminal(rate_clock):
    attempts = []

    def run(args, **kwargs):
        attempts.append(rate_clock[0])
        return rate_response(args, 403, "Retry-After: 1\r\n")

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A, timeout_s=16,
                                      stopped=lambda: False)
    assert result.outcome == "timeout"
    assert "rate-limited" in result.reason
    assert len(attempts) == 11  # More than the ordinary transient failure cap.
    assert rate_clock[0] == 1016


@pytest.mark.asyncio
async def test_rate_limited_starved_rerun_preflight_keeps_its_allowance(rate_clock):
    forge = StarvationForge({A: [check("cancelled")]})
    forge.recover = True
    reruns = ci_gate.StarvedReruns()
    job_reads = 0
    persisted = []

    def run(args, **kwargs):
        nonlocal job_reads
        if args[-1] == "repos/acme/widget/actions/jobs/100":
            job_reads += 1
            if job_reads == 2:
                return rate_response(args, 429, "Retry-After: 4\r\n")
        if args[-1].endswith("/100/rerun"):
            assert rate_clock[0] == 1004.5
            assert persisted == [{100}]  # Durable reservation before POST.
        return forge(args, **kwargs)

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A, timeout_s=10, poll_s=0,
        stopped=lambda: False, ci_starved_reruns=1, starved_reruns=reruns,
        save_starved_reruns=lambda: persisted.append(set(reruns.rerun_jobs)))
    assert result.outcome == "green"
    assert forge.posts == [100] and job_reads == 5


@pytest.mark.asyncio
async def test_rate_limit_as_terminal_mutation_fails(monkeypatch, rate_clock):
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "wait_for_ci", "await back_off_rate_limit(exc)\n            continue",
           'return CIResult("error", str(exc))')
    with pytest.raises(AssertionError, match="timeout"):
        await test_rate_limit_uses_wall_deadline_and_never_becomes_terminal(rate_clock)


@pytest.mark.asyncio
async def test_concurrent_waits_share_request_budget(tmp_path, monkeypatch):
    requests = []
    forge = Forge({A: [check("success")]})
    forge.head = B  # A moved head consumes only the first request.
    count = 8
    arrived = 0
    now = [1000.0]
    all_waiting_or_admitted = asyncio.Event()
    advance_clock = threading.Event()
    lock = threading.Lock()
    loop = asyncio.get_running_loop()

    def arrive():
        nonlocal arrived
        with lock:
            arrived += 1
            if arrived == count:
                loop.call_soon_threadsafe(all_waiting_or_admitted.set)

    def run(args, **kwargs):
        requests.append(args)
        arrive()
        return forge(args, **kwargs)

    def sleep(_delay):
        arrive()
        assert advance_clock.wait(10)

    clock = SimpleNamespace(monotonic=lambda: now[0], time=lambda: now[0], sleep=sleep)
    monkeypatch.setattr(ci_gate, "time", clock)
    monkeypatch.setattr(ci_budget, "time", clock)
    # Independent controller/reaper instances use the same on-disk bucket.
    sessions = [ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 40)) for _ in range(count)]
    waits = asyncio.gather(*(ci_gate.wait_for_ci(session, "acme/widget", PR, A,
        timeout_s=1, stopped=lambda: False, poll_s=0) for session in sessions))
    try:
        await asyncio.wait_for(all_waiting_or_admitted.wait(), 10)
    finally:
        now[0] += 1
        advance_clock.set()
        results = await waits
    assert len(requests) == 4
    assert sorted(row.outcome for row in results) == ["moved"] * 4 + ["timeout"] * 4


@pytest.mark.asyncio
async def test_dropping_shared_budget_mutation_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(ci_budget.CIPollBudget, "reserve", lambda *a, **kw: (0, 0))
    with pytest.raises(AssertionError):
        await test_concurrent_waits_share_request_budget(tmp_path, monkeypatch)


def test_budget_refills_at_configured_rate_and_spaces_active_waits(tmp_path, monkeypatch, rate_clock):
    from mimir_cultivate.worklink import run_state

    budget = ci_budget.CIPollBudget(tmp_path, 1800)
    active = [SimpleNamespace(phase="ci_wait")]
    monkeypatch.setattr(run_state, "list_run_states", lambda home: active)
    monkeypatch.setattr(run_state, "process_is_alive", lambda state: True)
    interval = budget.interval(10)
    active *= 7
    assert budget.interval(10) == pytest.approx(7 * interval)
    for _ in range(30):
        assert budget.reserve() == (0, 0)
    delay, cooldown = budget.reserve()
    assert not cooldown and delay == pytest.approx(3600 / (1800 - 30))
    rate_clock[0] += delay + 0.001
    assert ci_budget.CIPollBudget(tmp_path, 1800).reserve() == (0, 0)
    assert budget.reserve()[0] > 2


def test_validated_etag_reuses_each_page_and_refunds_the_request(tmp_path, rate_clock):
    endpoints = []
    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        path = args[-1]
        if not any(fragment in path for fragment in ("/reviews?", "/check-runs?", "/statuses?")):
            return forge(args, **kwargs)
        second = path.endswith("&page=2")
        etag = f'"{path}"'
        if path in endpoints and not second:
            assert f"If-None-Match: {etag}" in args
            return subprocess.CompletedProcess(args, 1, "HTTP/2.0 304 Not Modified\n\r\n", "gh: HTTP 304")
        endpoints.append(path)
        if "/check-runs?" in path:
            data, link = {"total_count": 1, "check_runs": [check("success")]}, ""
        elif "/statuses?" in path:
            data, link = [], ""
        elif not second:
            data, link = [], 'Link: <https://api.github.com/example?page=2>; rel="next"\r\n'
        else:
            if endpoints.count(path) == 2:
                assert f"If-None-Match: {etag}" in args
            # The second page has changed even though the first is 304.
            data, link = ([] if endpoints.count(path) == 1
                          else [{"state": "COMMENTED", "user": {"login": "reviewer"}}]), ""
        return subprocess.CompletedProcess(args, 0, f"HTTP/2.0 200 OK\nETag: {etag}\r\n{link}\r\n{json.dumps(data)}", "")

    budget = ci_budget.CIPollBudget(tmp_path, 1800)
    session = ci_gate.CIReadSession(run, budget)
    for _ in range(2):
        assert ci_gate._snapshot(session, "acme/widget", PR, A).outcome == "green"
    assert endpoints.count("repos/acme/widget/pulls/1/reviews?per_page=100&page=2") == 2
    assert json.loads(budget.path.read_text())["tokens"] == budget.capacity - 9  # 6 initial + 3 changed or unconditional.


def test_review_at_pagination_boundary_cannot_be_hidden_by_a_304(tmp_path, rate_clock):
    reviews = "repos/acme/widget/pulls/1/reviews?per_page=100"
    first_page = [{"state": "COMMENTED"}] * 100
    attempts = []

    def run(args, **kwargs):
        attempts.append(args[-1])
        if args[-1] == reviews:
            if any(arg.startswith("If-None-Match:") for arg in args):
                return subprocess.CompletedProcess(args, 1, "HTTP/2.0 304 Not Modified\n\r\n", "")
            if len(attempts) == 1:
                return subprocess.CompletedProcess(args, 0,
                    f'HTTP/2.0 200 OK\nETag: "unchanged"\r\n\r\n{json.dumps(first_page)}', "")
            return api_page(args, first_page, next_page=True)
        if args[-1] == reviews + "&page=2":
            return api_page(args, [changes_requested()])
        assert args[-1] == "repos/acme/widget/collaborators/reviewer"
        return subprocess.CompletedProcess(args, 0, "HTTP/2.0 204 No Content\n\r\n", "")

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    assert not ci_gate._changes_requested_at_head(session, "acme/widget", "1", A)
    assert ci_gate._changes_requested_at_head(session, "acme/widget", "1", A)


def test_full_last_page_cache_mutation_hides_review(tmp_path, monkeypatch, rate_clock):
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "_pages", "if not full_last_page and re.fullmatch", "if re.fullmatch")
    with pytest.raises(AssertionError):
        test_review_at_pagination_boundary_cannot_be_hidden_by_a_304(tmp_path, rate_clock)


def test_unsolicited_304_cannot_supply_ci_evidence(tmp_path, rate_clock):
    def run(args, **kwargs):
        assert not any(arg.startswith("If-None-Match:") for arg in args)
        return subprocess.CompletedProcess(args, 1, "HTTP/2.0 304 Not Modified\n\r\n", "")

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    with pytest.raises(ci_gate._TransientForgeReadError, match="without a matching conditional request"):
        ci_gate._pages(session, f"repos/acme/widget/commits/{A}/statuses?per_page=100", conditional=True)
    # Removing the guard would only crash on unpacking None; there is no
    # permissive cached verdict available for an unsolicited 304.


def test_wildcard_etag_cannot_hide_changed_checks(tmp_path, rate_clock):
    endpoint = f"repos/acme/widget/commits/{A}/check-runs?per_page=100"
    calls = []

    def run(args, **kwargs):
        if "If-None-Match: *" in args:
            return subprocess.CompletedProcess(args, 1, "HTTP/2.0 304 Not Modified\n\r\n", "")
        calls.append(args)
        data = {"check_runs": [check("success" if len(calls) == 1 else "failure")]}
        return subprocess.CompletedProcess(args, 0, f"HTTP/2.0 200 OK\nETag: *\r\n\r\n{json.dumps(data)}", "")

    session = ci_gate.CIReadSession(run, ci_budget.CIPollBudget(tmp_path, 1800))
    assert ci_gate._pages(session, endpoint, conditional=True) == [{"check_runs": [check("success")]}]
    assert ci_gate._pages(session, endpoint, conditional=True) == [{"check_runs": [check("failure")]}]


def test_etag_validation_mutation_hides_changed_checks(tmp_path, monkeypatch, rate_clock):
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "_pages",
           """not full_last_page and re.fullmatch(r'(?:W/)?"[^"\\r\\n]+"', etag)""",
           "not full_last_page and etag")
    with pytest.raises(AssertionError):
        test_wildcard_etag_cannot_hide_changed_checks(tmp_path, rate_clock)


def test_attested_job_log_rate_limit_and_headers(tmp_path, monkeypatch, rate_clock):
    from mimir_cultivate.ci import capture_job_log

    monkeypatch.setattr(ci_gate, "capture_job_log", capture_job_log)
    forge = Forge({A: [check("failure")]})
    requests = iter([
        (1, b"HTTP/2.0 429 Too Many Requests\nRetry-After: 4\r\n\r\n{}", b"gh: HTTP 429"),
        (0, b"HTTP/2.0 200 OK\nX-Example: do not include\r\n\r\nfixture log", b""),
    ])

    def run(args, **kwargs):
        assert "--include" in args and args[-1].endswith("/actions/jobs/34/logs")
        code, stdout, stderr = next(requests)
        kwargs["stdout"].write(stdout)
        kwargs["stderr"].write(stderr)
        return subprocess.CompletedProcess(args, code, None, None)

    monkeypatch.setattr("mimir_cultivate.ci.subprocess.run", run)
    session = ci_gate.CIReadSession(forge, ci_budget.CIPollBudget(tmp_path, 1800))
    with pytest.raises(ci_gate._RateLimited):
        ci_gate._snapshot(session, "acme/widget", PR, A)
    rate_clock[0] = 1004.5
    result = ci_gate._snapshot(session, "acme/widget", PR, A)
    assert result.outcome == "red" and "fixture log" in result.excerpt
    assert "X-Example" not in result.excerpt


def test_malformed_log_headers_are_not_included_in_evidence(tmp_path, monkeypatch, rate_clock):
    from mimir_cultivate.ci import capture_job_log

    def run(args, **kwargs):
        kwargs["stdout"].write(b"HTTP/2.0 200 OK\nX-Example: unparsed header\nfixture log")
        return subprocess.CompletedProcess(args, 0, None, None)

    monkeypatch.setattr(ci_gate, "capture_job_log", capture_job_log)
    monkeypatch.setattr("mimir_cultivate.ci.subprocess.run", run)
    session = ci_gate.CIReadSession(Forge({A: [check("failure")]}), ci_budget.CIPollBudget(tmp_path, 1800))
    result = ci_gate._snapshot(session, "acme/widget", PR, A)
    assert result.outcome == "red"
    assert "CI log limitation" in result.excerpt and "X-Example" not in result.excerpt


def test_malformed_log_headers_guard_mutation_fails(tmp_path, monkeypatch, rate_clock):
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "_job_log", "if status is None:", "if False:")
    with pytest.raises(AssertionError):
        test_malformed_log_headers_are_not_included_in_evidence(tmp_path, monkeypatch, rate_clock)


@pytest.mark.parametrize("failure", [
    "gh: Resource not accessible by integration (HTTP 403)",
    "gh: Bad credentials (HTTP 401)",
    "gh: Not Found (HTTP 404)",
    "gh: Forbidden (HTTP 403); upstream connection timed out (503)",
    "gh: Not Found; error connecting to api.github.com",
    RuntimeError("PR head moved; connection timed out"),
    ValueError("invalid JSON: 502"),
])
@pytest.mark.asyncio
async def test_must_keep_permanent_forge_read_fails_immediately(failure) -> None:
    forge = ReadFailureForge([failure])
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "error"
    assert forge.polls == 1
    assert "CI was not observed" in result.reason
    assert PR in result.reason and A in result.reason
    assert forge.ready_calls == 0


@pytest.mark.parametrize("failure", [
    RuntimeError, ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError,
    pytest.param(ci_gate._CIMergeHandoff, id="merge_handoff"),
])
@pytest.mark.asyncio
async def test_must_keep_non_transient_wait_errors_and_merge_handoff(monkeypatch, failure) -> None:
    handoff = "pr_closed_or_merged" if failure is ci_gate._CIMergeHandoff else None
    error = failure(handoff, "CI PR is closed or merged") if handoff else failure("permanent error")

    def snapshot(*args, **kwargs):
        raise error

    monkeypatch.setattr(ci_gate, "_snapshot", snapshot)
    result = await ci_gate.wait_for_ci(
        None, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "error"
    assert result.merge_handoff == handoff
    assert "operator action required: restore valid CI evidence" in result.reason


@pytest.mark.asyncio
async def test_invalid_forge_json_retries_are_bounded() -> None:
    reads = []

    def invalid_json(args, **kwargs):
        reads.append(args)
        return subprocess.CompletedProcess(args, 0, "502 Bad Gateway", "")

    result = await ci_gate.wait_for_ci(
        invalid_json, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "timeout"
    assert len(reads) == 10
    assert "10 consecutive transient forge read failures" in result.reason
    assert "malformed" in result.reason


@pytest.mark.parametrize("response", [
    "not JSON",
    json.dumps({"errors": [{"message": "GraphQL query failed"}], "data": None}),
    json.dumps({}),
    json.dumps({"total_count": 1, "check_runs": "truncated"}),
    json.dumps({"total_count": 2, "check_runs": [check("success")]}),
    json.dumps({"total_count": 1, "check_runs": [{**check("success"), "name": None}]}),
])
@pytest.mark.asyncio
async def test_malformed_forge_read_recovers_to_green(response) -> None:
    forge = ReadFailureForge([subprocess.CompletedProcess([], 0, response, "")])
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green" and forge.polls == 2


@pytest.mark.parametrize("partial_data", [False, True])
@pytest.mark.asyncio
async def test_graphql_errors_exit_zero_retries_to_green(monkeypatch, partial_data) -> None:
    # Exit zero alone does not establish
    # success, even if an errors payload also contains usable partial fields.
    partial = {"state": "OPEN", "isDraft": True, "headRefOid": A,
               "mergeable": "MERGEABLE", "mergeStateStatus": "CLEAN"}
    payload = {"data": {"repository": {"pullRequest": partial}} if partial_data else None,
               "errors": [{"message": "GraphQL query failed"}]}
    if partial_data:
        payload.update(partial)
    forge = ReadFailureForge([
        subprocess.CompletedProcess([], 0, json.dumps(payload), ""),
    ], pr_read=True)
    observed = []
    real_result = ci_gate.CIResult

    def record_result(*args, **kwargs):
        result = real_result(*args, **kwargs)
        observed.append(result)
        return result

    # Observe real pending results without replacing the read or retry logic.
    monkeypatch.setattr(ci_gate, "CIResult", record_result)
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green"
    assert forge.polls == 3  # Failed GraphQL read, then two fresh head reads.
    pending_errors = [row for row in observed if "GraphQL" in row.reason]
    assert len(pending_errors) == 1
    assert pending_errors[0].outcome == "pending"
    assert "CI GraphQL response contains errors" in pending_errors[0].reason
    assert "GraphQL query failed" in pending_errors[0].reason
    assert "1 consecutive transient forge read failures" in pending_errors[0].reason
    assert not any(row.outcome == "error" for row in observed)
    assert not forge.comments and forge.ready_calls == 0


@pytest.mark.asyncio
async def test_graphql_errors_exit_zero_retries_are_bounded() -> None:
    payload = {"data": None, "errors": [{"message": "GraphQL query failed"}]}
    response = subprocess.CompletedProcess([], 0, json.dumps(payload), "")
    forge = ReadFailureForge([response] * 10, pr_read=True)
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "timeout" and forge.polls == 10
    assert "10 consecutive transient forge read failures" in result.reason
    assert "CI GraphQL response contains errors" in result.reason
    assert "GraphQL query failed" in result.reason
    assert not forge.comments and forge.ready_calls == 0


@pytest.mark.parametrize(("field", "value"), [
    ("state", None), ("state", []), ("isDraft", None), ("headRefOid", None),
    ("mergeable", None), ("mergeable", []), ("mergeStateStatus", None), ("mergeStateStatus", {}),
])
@pytest.mark.asyncio
async def test_malformed_pr_read_recovers_to_green(field, value) -> None:
    data = {"state": "OPEN", "isDraft": True, "headRefOid": A,
            "mergeable": "MERGEABLE", "mergeStateStatus": "CLEAN"}
    data[field] = value
    forge = ReadFailureForge([subprocess.CompletedProcess([], 0, json.dumps(data), "")], pr_read=True)
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green"
    assert forge.polls == 3  # One bad read, then two fresh head-bound reads.


@pytest.mark.parametrize(("conclusion", "outcome"), [
    ("failure", "red"), ("cancelled", "infrastructure"),
])
@pytest.mark.asyncio
async def test_read_retry_preserves_real_ci_failure(conclusion, outcome) -> None:
    forge = ReadFailureForge(["GraphQL: unavailable"], rows=[check(conclusion)])
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == outcome
    assert result.checks == (("candidate (linux)", conclusion),)
    assert forge.polls == 2 and forge.ready_calls == 0


@pytest.mark.asyncio
async def test_transient_retry_exhaustion_parks_for_reobservation() -> None:
    # Recover on poll 11: deleting the bound must fail, not hang this test.
    forge = ReadFailureForge(["Could not resolve host: api.github.com"] * 10)
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "timeout"
    assert forge.polls == 10
    assert "10 consecutive transient forge read failures" in result.reason
    assert "CI was not observed" in result.reason
    assert PR in result.reason and A in result.reason
    assert "operator action required" not in result.reason
    assert forge.ready_calls == 0


@pytest.mark.asyncio
async def test_successful_pending_poll_resets_transient_failure_count() -> None:
    pending = {**check("success"), "status": "in_progress", "conclusion": None}
    forge = ReadFailureForge(
        ["HTTP 503"] * 9 + [None] + ["HTTP 503"] * 9 + [None],
        rows=[pending, check("success")],
    )
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green"
    assert forge.polls == 20


@pytest.mark.asyncio
async def test_must_keep_ci_state_changed_repolls_and_resets_transient_count(monkeypatch) -> None:
    failures = [ci_gate._TransientForgeReadError("temporary")] * (ci_gate._MAX_TRANSIENT_FAILURES - 1)
    outcomes = iter([*failures, ci_gate._CIStateChanged("checks changed"), *failures,
                     ci_gate.CIResult("green", "CI green")])

    def snapshot(*args, **kwargs):
        outcome = next(outcomes)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(ci_gate, "_snapshot", snapshot)
    result = await ci_gate.wait_for_ci(
        None, "acme/widget", PR, A, timeout_s=60, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "green"


@pytest.mark.parametrize("stop", [False, True])
@pytest.mark.asyncio
async def test_must_keep_transient_backoff_absolute_deadline_and_stop(monkeypatch, stop) -> None:
    class Clock:
        now = 0

        def monotonic(self):
            return self.now

        async def sleep(self, delay):
            sleeps.append(delay)
            self.now += delay

    clock = Clock()
    sleeps = []
    monkeypatch.setattr(ci_gate, "time", clock)
    monkeypatch.setattr(ci_gate, "asyncio", SimpleNamespace(to_thread=asyncio.to_thread, sleep=clock.sleep))
    forge = ReadFailureForge(["HTTP 503"] * 10)
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=25,
        stopped=lambda: stop and bool(sleeps), poll_s=10,
    )
    assert result.outcome == ("stopped" if stop else "timeout")
    assert sleeps == ([10] if stop else [10, 15])
    assert forge.polls == (1 if stop else 2)
    if not stop:
        assert "2 consecutive transient forge read failures" in result.reason
        assert "HTTP 503" in result.reason
        assert clock.now == 25
        assert "CI was not observed" in result.reason
        assert PR in result.reason and A in result.reason


@pytest.mark.parametrize("scenario", ["recovers", "retry_exhaustion", "deadline_in_read"])
@pytest.mark.asyncio
async def test_forge_read_failure_publication_and_comment(
    tmp_path, monkeypatch, propagation_clock, scenario,
) -> None:
    from mimir_cultivate.worklink import dispatch_failures

    recover = scenario == "recovers"
    deadline = scenario == "deadline_in_read"
    started = datetime.now(UTC)

    class WallClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return started

    last_error = "GraphQL: Something went wrong while executing your query (DADD:1085FD)"
    failure_count = 1 if recover or deadline else 10

    class TimedForge(ReadFailureForge):
        def __call__(self, args, **kwargs):
            if deadline and is_pr_query(args) and not self.polls:
                propagation_clock[0] += kwargs["timeout"] + 1
            return super().__call__(args, **kwargs)

    forge = TimedForge([last_error] * failure_count, pr_read=True)
    notices = []
    monkeypatch.setattr(orchestrator, "datetime", WallClock)
    monkeypatch.setattr(dispatch_failures, "record_leaf_transition_best_effort",
        lambda *args, **kwargs: notices.append(kwargs))
    sleep = ci_gate.asyncio.sleep

    async def owned_wait(delay):
        assert load_run_state(tmp_path, 2050).phase == "ci_wait"
        assert forge.labels == {"worklink:in-progress"}
        assert "2050" in forge.locks
        assert not notices
        await sleep(delay)

    monkeypatch.setattr(ci_gate, "asyncio",
        SimpleNamespace(to_thread=ci_gate.asyncio.to_thread, sleep=owned_wait))
    claim = ClaimRecord(2050, 1, "agent", started)
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path, runner=forge)
    lease = CheckoutLease(2050, 1, tmp_path, tmp_path, "issue/2050-a1", "main")
    worker = orchestrator.WorklinkRunner(home=tmp_path, repo=tmp_path)

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = "https://github.com/acme/widget.git"
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None

    class Backend:
        name = "opencode"

        async def interpret(self, order, result):
            return RawResult(0, None, "success", None, builder_complete=True)

    async def observe_evidence(**kwargs):
        return validate_evidence(WorklinkEvidence(
            issue=2050, attempt=1, backend="opencode", branch=lease.branch, checkout=str(tmp_path),
            started_at=started.isoformat(), finished_at=started.isoformat(), files_changed=["fix.py"],
            diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0), pr_url=None, status="completed",
            builder_complete=True,
            gate_mode="ci", diff_observed=True,
        ))

    # Exercise the real wait and finalization, but neither wait ten seconds in
    # tests nor run an actual builder, git publication, or tracker CLI.
    async def wait_without_delay(*args, **kwargs):
        assert load_run_state(tmp_path, 2050).phase == "ci_wait"
        return await ci_gate.wait_for_ci(*args, **kwargs, poll_s=0)

    opened = []
    monkeypatch.setattr(orchestrator, "wait_for_ci", wait_without_delay)
    monkeypatch.setattr(orchestrator, "observe_evidence", observe_evidence)
    monkeypatch.setattr(orchestrator, "_with_outside_checkout_detection", lambda value, **kw: value)
    monkeypatch.setattr(orchestrator, "_commit_checkout_changes", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_ensure_clean_checkout", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_git_push", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_with_head_sha", lambda value, *a, **kw:
        replace(value, evidence=replace(value.evidence, head_sha=A)))
    monkeypatch.setattr(orchestrator, "_open_pr", lambda *a, **kw: opened.append(kw["draft"]) or PR)
    monkeypatch.setattr(orchestrator, "_cleanup_checkout_after_transition", lambda *a, **kw: None)
    forge.comments = [claim.to_comment()]
    initial_budget = claims.attempt_budget(forge.comments)
    result = await worker._finalize(
        issue=orchestrator.IssueContext(2050, "Fix", "body", set()),
        claims=claims, claim_record=claim, attempt=1,
        config=WorklinkConfig(defaults=WorklinkDefaults(ci_wait_timeout_s=25 if deadline else 60)),
        backend=Backend(), compute=None, compute_result=ComputeResult(0, "", ""),
        order=WorkOrder(issue_id=2050, checkout=tmp_path, prompt="fix", rules=None, timeout_s=5),
        lease=lease, spec=Spec(backend_config={"test_env": {}}), started=started,
        test_cmd=None, root_dirty_before=(), runner=forge, gate_mode="ci",
        terminal_release=orchestrator._TerminalClaimRelease(
            claims, home=tmp_path, issue_id=2050, attempt=1,
        ),
    )
    assert result.status == ("completed" if recover else "ci_waiting"), result.reason
    assert result.review_ready is recover
    assert opened == [True]
    assert forge.ready is recover
    assert forge.ready_calls == (1 if recover else 0)
    assert not notices
    evidence = json.loads(result.evidence_path.read_text())
    assert evidence["pr_url"] == PR and evidence["head_sha"] == A
    if not recover:
        assert forge.labels == {"worklink:ci-waiting"}
        assert not forge.locks
        assert claims.attempt_budget(forge.comments) == initial_budget
        from mimir_cultivate.worklink.ci_recovery import checkpoint_path, load_checkpoint, reconcile_checkpoint

        _, retained_claim, held = load_checkpoint(checkpoint_path(tmp_path, 2050), authority_home=tmp_path)
        assert retained_claim == claim
        assert held.status == "ci_waiting" and held.head_sha == A
        reason = evidence["failure_reason"]
        assert f"{failure_count} consecutive transient forge read failures" in reason
        assert last_error in reason and PR in reason and A in reason
        assert evidence["blocked_reason"] is None
        assert any(reason in text for text in forge.comments if text.startswith("CI waiting:"))
        if deadline:
            assert propagation_clock[0] == 1026
        forge.heads[A] = [{**check("success"), "status": "in_progress", "conclusion": None}]
        monkeypatch.setattr(orchestrator, "_runner_for_home", lambda *args: forge)
        followup = await reconcile_checkpoint(tmp_path, 2050)
        assert followup.status == "ci_waiting" and followup.attempt == claim.attempt
        assert forge.current[A] == 1
        assert opened == [True] and not forge.ready and not forge.locks
        assert claims.attempt_budget(forge.comments) == initial_budget


@pytest.mark.asyncio
async def test_graphql_retry_removal_mutation_fails(tmp_path, monkeypatch, propagation_clock) -> None:
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "wait_for_ci",
        "transient_failures >= _MAX_TRANSIENT_FAILURES", "transient_failures >= 1")
    with pytest.raises(AssertionError):
        await test_forge_read_failure_publication_and_comment(tmp_path, monkeypatch, propagation_clock, "recovers")


@pytest.mark.asyncio
async def test_permanent_forge_guard_mutation_fails(monkeypatch) -> None:
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "_response",
           "if status not in (401, 403, 404) and not _PERMANENT_FORGE_READ.search(detail):", "if True:")
    with pytest.raises(AssertionError):
        await test_must_keep_permanent_forge_read_fails_immediately("gh: Forbidden (HTTP 403)")


@pytest.mark.asyncio
async def test_must_keep_forge_read_backoff_cap_and_reset(monkeypatch) -> None:
    from types import SimpleNamespace
    import asyncio

    now, sleeps = [0], []

    async def sleep(delay):
        sleeps.append(delay)
        now[0] += delay

    monkeypatch.setattr(ci_gate, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(ci_gate, "asyncio", SimpleNamespace(to_thread=asyncio.to_thread, sleep=sleep))
    pending = {**check("success"), "status": "in_progress", "conclusion": None}
    forge = ReadFailureForge(["HTTP 503"] * 5 + [None, "GraphQL: unavailable", None],
        rows=[pending, check("success")])
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, A, timeout_s=1000, stopped=lambda: False, poll_s=10,
    )
    assert result.outcome == "green"
    assert sleeps == [10, 20, 40, 60, 60, 10, 10]


@pytest.mark.asyncio
async def test_transient_read_that_crosses_deadline_parks_as_timeout(monkeypatch, propagation_clock) -> None:
    timeouts = []

    async def unexpected_backoff(delay):
        raise AssertionError("expired wait must park without sleeping")

    def run(args, **kwargs):
        timeouts.append(kwargs["timeout"])
        propagation_clock[0] += kwargs["timeout"]
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    monkeypatch.setattr(ci_gate.asyncio, "sleep", unexpected_backoff)
    result = await ci_gate.wait_for_ci(
        run, "acme/widget", PR, A, timeout_s=5, stopped=lambda: False,
    )
    assert result.outcome == "timeout"
    assert timeouts == [5]
    assert propagation_clock[0] == 1005
    assert "1 consecutive transient forge read failures" in result.reason
    assert "timed out" in result.reason


@pytest.mark.parametrize("boundary", ["deadline", "retry_exhaustion"])
@pytest.mark.asyncio
async def test_stop_during_final_transient_read_takes_precedence(boundary, propagation_clock) -> None:
    final_read = 1 if boundary == "deadline" else 10
    reads = 0
    stop_requested = False

    def run(args, **kwargs):
        nonlocal reads, stop_requested
        reads += 1
        if reads == final_read:
            if boundary == "deadline":
                propagation_clock[0] += kwargs["timeout"] + 1
            stop_requested = True
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    result = await ci_gate.wait_for_ci(
        run, "acme/widget", PR, A, timeout_s=5, poll_s=0, stopped=lambda: stop_requested,
    )
    assert reads == final_read
    assert result.outcome == "stopped"
    assert result.reason == "stopped by operator"


@pytest.mark.asyncio
async def test_transient_deadline_parks_with_last_observed_runner_starvation(monkeypatch, propagation_clock) -> None:
    starved = ci_gate.StarvedCheck("macOS", 12, 34, 180)
    checks = (("macOS", "cancelled"), ("Linux", "in_progress"))
    pending = ci_gate.CIResult("pending", "Linux still running", checks, starved=(starved,))
    snapshots = iter([pending, None])

    def snapshot(*args, **kwargs):
        if result := next(snapshots):
            return result
        propagation_clock[0] += 5
        raise ci_gate._TransientForgeReadError("timed out")

    monkeypatch.setattr(ci_gate, "_snapshot", snapshot)
    result = await ci_gate.wait_for_ci(
        None, "acme/widget", PR, A, timeout_s=5, stopped=lambda: False, poll_s=0,
    )
    assert result.outcome == "runner_starved"
    assert result.checks == checks and result.starved == (starved,)


@pytest.mark.parametrize(("boundary", "condition"), [
    ("deadline", "transient_failures >= _MAX_TRANSIENT_FAILURES"),
    ("retry_exhaustion", "remaining <= 0"),
])
@pytest.mark.asyncio
async def test_transient_park_boundary_mutations_fail(monkeypatch, propagation_clock, boundary, condition) -> None:
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "wait_for_ci",
           "transient_failures >= _MAX_TRANSIENT_FAILURES or remaining <= 0", condition)
    with pytest.raises(AssertionError):
        if boundary == "deadline":
            await test_transient_read_that_crosses_deadline_parks_as_timeout(monkeypatch, propagation_clock)
        else:
            await test_transient_retry_exhaustion_parks_for_reobservation()


@pytest.mark.parametrize("scenario", ["retry_exhaustion", "deadline_in_read"])
@pytest.mark.asyncio
async def test_transient_park_to_error_mutation_fails(tmp_path, monkeypatch, propagation_clock, scenario) -> None:
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "wait_for_ci",
           "                return timed_out()\n            no_checks_since = None",
           "                return CIResult('error', reason, latest.checks)\n            no_checks_since = None")
    with pytest.raises(AssertionError):
        await test_forge_read_failure_publication_and_comment(tmp_path, monkeypatch, propagation_clock, scenario)


@pytest.mark.asyncio
async def test_transient_starvation_retention_mutation_fails(monkeypatch, propagation_clock) -> None:
    from test_ci_live_guards import mutate

    mutate(monkeypatch, ci_gate, "wait_for_ci",
           'CIResult("pending", reason, latest.checks, starved=latest.starved)',
           'CIResult("pending", reason, latest.checks)')
    with pytest.raises(AssertionError):
        await test_transient_deadline_parks_with_last_observed_runner_starvation(monkeypatch, propagation_clock)


@pytest.fixture
def propagation_clock(monkeypatch):
    import asyncio
    from types import SimpleNamespace

    now = [1000.0]

    async def sleep(delay):
        now[0] += delay

    # Replace only the CI gate's clock/sleep, not the event loop's clock.
    monkeypatch.setattr(ci_gate, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(ci_gate, "asyncio", SimpleNamespace(to_thread=asyncio.to_thread, sleep=sleep))
    return now


@pytest.mark.parametrize("infrastructure_rerun", [False, True])
@pytest.mark.asyncio
async def test_repair_push_propagates_before_green_and_ready(
    tmp_path, monkeypatch, infrastructure_rerun,
) -> None:
    forges = []

    class LaggingForge(Forge):
        lag_reads = 0

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            forges.append(self)

        def __call__(self, args, **kwargs):
            result = super().__call__(args, **kwargs)
            if args[-1] == "repos/acme/widget/actions/jobs/34/rerun":
                self.heads[B] = [{**check("success"), "head_sha": B}]
            if is_pr_query(args) and "headRefOid" in args[-1] and self.head == B:
                if self.lag_reads == 0:
                    data = json.loads(result.stdout)
                    data["headRefOid"] = A
                    result.stdout = json.dumps(data)
                self.lag_reads += 1
            return result

    wait = ci_gate.wait_for_ci
    observed_previous = []

    async def fast_wait(*args, **kwargs):
        observed_previous.append(kwargs.get("previous_sha"))
        result = await wait(*args, **kwargs, poll_s=0)
        if infrastructure_rerun and args[3] == B and kwargs.get("previous_sha") is not None:
            assert result.outcome == "green"
            forges[0].heads[B] = [{**check("failure"), "head_sha": B}]
            return ci_gate.CIResult("infrastructure", "registry unavailable", rerun_ids=(34,))
        return result

    monkeypatch.setattr(orchestrator, "wait_for_ci", fast_wait)
    monkeypatch.setitem(globals(), "Forge", LaggingForge)
    # Reuse the full publication/repair fixture and its completed/ready assertions.
    await test_ci_publication_scenarios(tmp_path, monkeypatch, "repair")
    assert observed_previous == ([None, A, None] if infrastructure_rerun else [None, A])
    assert forges[0].lag_reads >= 3
    assert forges[0].ready_calls == 1
    assert forges[0].current[B] == (3 if infrastructure_rerun else 2)
    assert forges[0].reruns == int(infrastructure_rerun)


@pytest.mark.parametrize("head_read", [1, 2, 3])
@pytest.mark.parametrize("observed", [A, "c" * 40])
def test_propagation_head_checks_remain_exact(
    monkeypatch, propagation_clock, head_read, observed,
) -> None:
    forge = Forge({B: [{**check("failure"), "head_sha": B}]})
    forge.head = B

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if is_pr_query(args) and forge.reads == head_read:
            data = json.loads(result.stdout)
            data["headRefOid"] = observed
            result.stdout = json.dumps(data)
        return result

    result = ci_gate._snapshot(
        run, "acme/widget", PR, B, previous_sha=A, settle_deadline=1120,
    )
    assert result.outcome == ("pending" if observed == A else "moved")
    assert forge.reads == head_read


@pytest.mark.asyncio
async def test_unknown_head_moves_immediately_during_propagation(propagation_clock) -> None:
    forge = Forge({B: [check("success")]})
    forge.head = "c" * 40
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, B, previous_sha=A,
        timeout_s=300, stopped=lambda: False,
    )
    assert result.outcome == "moved"
    assert forge.reads == 1
    assert propagation_clock[0] == 1000
    assert forge.current[B] == 0


@pytest.mark.asyncio
async def test_previous_head_moves_at_settle_window_bound(propagation_clock) -> None:
    forge = Forge({A: [check("success")], B: [check("success")]})
    result = await ci_gate.wait_for_ci(
        forge, "acme/widget", PR, B, previous_sha=A,
        timeout_s=300, stopped=lambda: False, poll_s=10,
    )
    assert result.outcome == "moved"
    assert propagation_clock[0] == 1120
    assert forge.reads == 13
    assert forge.current == {A: 0, B: 0}
    assert not forge.ready


@pytest.mark.parametrize("head_read", [1, 2, 3])
def test_settle_deadline_is_checked_on_every_head_read(propagation_clock, head_read) -> None:
    forge = Forge({B: [{**check("failure"), "head_sha": B}]})
    forge.head = B

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if is_pr_query(args) and forge.reads == head_read:
            propagation_clock[0] = 1120
            data = json.loads(result.stdout)
            data["headRefOid"] = A
            result.stdout = json.dumps(data)
        return result

    result = ci_gate._snapshot(run, "acme/widget", PR, B, previous_sha=A, settle_deadline=1120)
    assert result.outcome == "moved"
    assert forge.reads == head_read


@pytest.mark.asyncio
async def test_foreign_move_before_repair_push_is_not_overwritten(tmp_path, monkeypatch) -> None:
    forges = []

    class MovedBeforePushForge(Forge):
        repair_pushes = 0

        def __setattr__(self, name, value):
            if name == "head" and value == B:
                self.repair_pushes += 1
            super().__setattr__(name, value)

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            forges.append(self)

        def __call__(self, args, **kwargs):
            # Wait and effect-time repair verification each read three times;
            # the seventh read is the pre-push authorized-head check.
            if is_pr_query(args) and "headRefOid" in args[-1] and self.reads == 6:
                self.head = "c" * 40
            return super().__call__(args, **kwargs)

    monkeypatch.setitem(globals(), "Forge", MovedBeforePushForge)
    await test_ci_publication_scenarios(tmp_path, monkeypatch, "exhausted")
    assert forges[0].repair_pushes == 0
    assert forges[0].head == "c" * 40  # The repair push would have set B.
    assert forges[0].current[B] == 0
    assert forges[0].ready_calls == 0


class MixedChecksForge(Forge):
    """Keep macOS queued on the old head, alongside the primary Linux check."""

    def __call__(self, args, **kwargs):
        result = super().__call__(args, **kwargs)
        if args[:2] == ["gh", "api"] and f"/commits/{A}/check-runs?" in args[-1]:
            page = json.loads(result.stdout)
            page["check_runs"].append({
                **check("success"), "id": 13, "name": "candidate (macos)",
                "status": "queued", "conclusion": None, "details_url": None,
            })
            page["total_count"] += 1
            result.stdout = json.dumps(page)
        return result


@pytest.mark.parametrize("conclusion", ["failure", "timed_out", "startup_failure"])
def test_completed_failure_is_observed_while_other_checks_are_queued(monkeypatch, conclusion) -> None:
    captured = []
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda repo, job_id, **kw:
        captured.append(job_id) or (b"test failed in job log", ""))
    forge = MixedChecksForge({A: [check(conclusion)]})
    result = ci_gate._snapshot(forge, "acme/widget", PR, A)
    assert result.outcome == ("infrastructure" if conclusion == "startup_failure" else "red")
    assert result.rerun_ids == ((34,) if conclusion == "startup_failure" else ())
    assert result.checks == (("candidate (linux)", conclusion), ("candidate (macos)", "queued"))
    assert captured == [34]
    assert "test failed in job log" in result.excerpt
    assert "limitation" not in result.excerpt  # No attempt to fetch the queued job's log.
    assert forge.current[A] == 1


@pytest.mark.parametrize("conclusion", ["success", "neutral", "skipped", "cancelled"])
def test_queued_checks_prevent_green_or_cancelled_repair(monkeypatch, conclusion) -> None:
    monkeypatch.setattr(ci_gate, "capture_job_log", lambda *a, **kw:
        pytest.fail("pending CI must not fetch failure logs"))
    result = ci_gate._snapshot(MixedChecksForge({A: [check(conclusion)]}), "acme/widget", PR, A)
    assert result.outcome == "pending"
    assert not result.excerpt and not result.rerun_ids


@pytest.mark.parametrize("status", ["queued", "in_progress"])
@pytest.mark.parametrize("conclusion", ["failure", "timed_out", "startup_failure"])
def test_unfinished_failure_conclusions_do_not_trigger_early_repair(status, conclusion) -> None:
    forge = MixedChecksForge({A: [{**check(conclusion), "status": status}]})
    result = ci_gate._snapshot(forge, "acme/widget", PR, A)
    assert result.outcome == "pending"
    assert not result.excerpt and not result.rerun_ids


def test_pending_commit_status_prevents_green() -> None:
    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if args[:2] == ["gh", "api"] and "/statuses?" in args[-1]:
            result.stdout = json.dumps([{"context": "external-ci", "state": "pending"}])
        return result

    result = ci_gate._snapshot(run, "acme/widget", PR, A)
    assert result.outcome == "pending"


@pytest.mark.parametrize("conclusion", ["success", "neutral", "skipped"])
def test_all_completed_passing_checks_are_green(conclusion) -> None:
    forge = MixedChecksForge({A: [check(conclusion)]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if args[:2] == ["gh", "api"] and "check-runs?" in args[-1]:
            page = json.loads(result.stdout)
            page["check_runs"][-1].update(status="completed", conclusion="success")
            result.stdout = json.dumps(page)
        return result

    result = ci_gate._snapshot(run, "acme/widget", PR, A)
    assert result.outcome == "green"
    assert len(result.checks) == 2


@pytest.mark.parametrize("scenario", ["infrastructure", "registry"])
@pytest.mark.asyncio
async def test_queued_checks_preserve_infrastructure_rerun_once(tmp_path, monkeypatch, scenario) -> None:
    monkeypatch.setitem(globals(), "Forge", MixedChecksForge)
    await test_ci_publication_scenarios(tmp_path, monkeypatch, scenario)


@pytest.mark.asyncio
async def test_early_red_repairs_once_then_waits_for_new_head(tmp_path, monkeypatch) -> None:
    forges = []

    class RepairForge(MixedChecksForge):
        lag_reads = 0

        def __init__(self, heads, **kwargs):
            # The repaired head must also wait for its own pending checks.
            heads[B] = [
                {**check("success"), "head_sha": B, "status": "in_progress", "conclusion": None},
                {**check("success"), "head_sha": B},
            ]
            super().__init__(heads, **kwargs)
            forges.append(self)

        def __call__(self, args, **kwargs):
            result = super().__call__(args, **kwargs)
            if is_pr_query(args) and "headRefOid" in args[-1] and self.head == B:
                if self.lag_reads == 0:
                    data = json.loads(result.stdout)
                    data["headRefOid"] = A
                    result.stdout = json.dumps(data)
                self.lag_reads += 1
            return result

    observed = []

    async def fast_wait(*args, **kwargs):
        result = await ci_gate.wait_for_ci(*args, **kwargs, poll_s=0)
        observed.append((args[3], kwargs.get("previous_sha"), result.outcome))
        return result

    monkeypatch.setitem(globals(), "Forge", RepairForge)
    monkeypatch.setattr(orchestrator, "wait_for_ci", fast_wait)
    # Reuse the existing real finalization assertions: one repair, failed-job
    # excerpts in its prompt, one ready transition, and successful publication.
    await test_ci_publication_scenarios(tmp_path, monkeypatch, "repair")
    assert observed == [(A, None, "red"), (B, A, "green")]
    assert forges[0].current == {A: 2, B: 3}
    assert forges[0].lag_reads >= 5


@pytest.mark.parametrize("head_read", [1, 2])
@pytest.mark.parametrize("mergeable", ["CONFLICTING", "UNKNOWN"])
def test_mergeability_is_read_at_entry_and_during_poll(head_read, mergeable) -> None:
    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        if is_pr_query(args) and forge.reads + 1 == head_read:
            assert {"mergeable", "mergeStateStatus"} <= set(args[-1].split())
            forge.mergeable = mergeable
            forge.merge_state = "DIRTY" if mergeable == "CONFLICTING" else "UNKNOWN"
        return forge(args, **kwargs)

    result = ci_gate._snapshot(run, "acme/widget", PR, A)
    assert result.outcome == ("conflicting" if mergeable == "CONFLICTING" else "pending")
    assert forge.reads == head_read


@pytest.mark.asyncio
async def test_unknown_mergeability_retries_without_repair(propagation_clock) -> None:
    forge = Forge({A: [check("success")]})
    forge.mergeable = forge.merge_state = "UNKNOWN"

    def run(args, **kwargs):
        if forge.reads >= 1:
            forge.mergeable, forge.merge_state = "MERGEABLE", "CLEAN"
        return forge(args, **kwargs)

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=1000, stopped=lambda: False)
    assert result.outcome == "green"
    assert forge.current[A] == 1
    assert propagation_clock[0] == 1010


@pytest.mark.asyncio
async def test_conflicting_at_entry_never_spends_ci_wait(propagation_clock) -> None:
    forge = Forge({})
    forge.mergeable, forge.merge_state = "CONFLICTING", "DIRTY"
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=1, stopped=lambda: False)
    assert result.outcome == "conflicting"
    assert propagation_clock[0] == 1000 and forge.reads == 1


@pytest.mark.parametrize("observed", [B, "c" * 40])
def test_conflict_mergeability_cannot_authorize_another_head(propagation_clock, observed) -> None:
    forge = Forge({})
    forge.head = observed
    forge.mergeable, forge.merge_state = "CONFLICTING", "DIRTY"
    result = ci_gate._snapshot(forge, "acme/widget", PR, A,
        previous_sha=B, settle_deadline=1120)
    assert result.outcome == ("pending" if observed == B else "moved")


@pytest.mark.parametrize("bad_field", ["mergeable", "mergeStateStatus"])
@pytest.mark.asyncio
async def test_mergeability_missing_fails_closed(bad_field, propagation_clock) -> None:
    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if is_pr_query(args):
            data = json.loads(result.stdout)
            data.pop(bad_field)
            result.stdout = json.dumps(data)
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=1000, stopped=lambda: False)
    assert result.outcome == "timeout"
    assert "mergeability is unavailable" in result.reason
    assert forge.current[A] == 0 and forge.ready_calls == 0


@pytest.mark.asyncio
async def test_no_checks_grace_reports_workflow_recovery(propagation_clock) -> None:
    forge = Forge({A: [check("success")]})

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if "check-runs?" in args[-1]:
            result.stdout = json.dumps({"total_count": 0, "check_runs": []})
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60)
    assert result.outcome == "no_workflows"
    assert result.reason == (
        f"no workflows triggered for this head ({A}); check the workflow triggers and the PR state"
    )
    assert "timeout" not in result.reason and "timed out" not in result.reason
    assert propagation_clock[0] == 1600
    assert not forge.ready_calls


class WorkflowRunsForge(Forge):
    """Actions runs exist before the first runner creates a check."""

    def __init__(self, *, head=A, event="pull_request", status="queued", checks_at=float("inf"), clock):
        super().__init__({A: [check("success")]})
        self.workflow = {"id": 56, "head_sha": head, "event": event, "status": status}
        self.checks_at = checks_at
        self.clock = clock
        self.run_reads = 0

    def __call__(self, args, **kwargs):
        if args[:2] == ["gh", "api"] and "/actions/runs?" in args[-1]:
            assert args[-1] == f"repos/acme/widget/actions/runs?head_sha={A}&per_page=100"
            self.run_reads += 1
            return api_page(args, {"total_count": 1, "workflow_runs": [self.workflow]})
        result = super().__call__(args, **kwargs)
        if "check-runs?" in args[-1] and self.clock[0] < self.checks_at:
            result.stdout = json.dumps({"total_count": 0, "check_runs": []})
        return result


@pytest.mark.parametrize("status", ["queued", "waiting", "pending", "requested", "in_progress", "completed"])
@pytest.mark.parametrize("event", ["pull_request", "pull_request_target"])
@pytest.mark.asyncio
async def test_workflow_run_without_checks_waits_then_goes_green(propagation_clock, status, event) -> None:
    forge = WorkflowRunsForge(status=status, event=event, checks_at=1720, clock=propagation_clock)
    snapshot = ci_gate._snapshot(forge, "acme/widget", PR, A)
    assert snapshot.outcome == "pending"
    assert not snapshot.checks
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60)
    assert result.outcome == "green"
    assert result.checks == (("candidate (linux)", "success"),)
    assert propagation_clock[0] == 1720  # Beyond the no-checks grace window.
    assert forge.run_reads == 13
    assert not forge.ready_calls


@pytest.mark.asyncio
async def test_workflow_run_wait_keeps_absolute_deadline(propagation_clock) -> None:
    forge = WorkflowRunsForge(clock=propagation_clock)
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=900, stopped=lambda: False, poll_s=60)
    assert result.outcome == "timeout"
    assert "workflow runs exist" in result.reason
    assert propagation_clock[0] == 1900
    assert not forge.reruns


@pytest.mark.asyncio
async def test_workflow_run_then_cancelled_job_uses_runner_starved_path(propagation_clock) -> None:
    queued = WorkflowRunsForge(clock=propagation_clock)
    starved = StarvationForge({A: [check("cancelled")]})

    def run(args, **kwargs):
        return (queued if propagation_clock[0] < 1720 else starved)(args, **kwargs)

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60, ci_starved_reruns=0)
    assert result.outcome == "runner_starved"
    assert result.starved[0].run_id == 56
    assert propagation_clock[0] == 1720
    assert not starved.reruns


@pytest.mark.parametrize(("head", "event"), [(B, "pull_request"), (A, "push"), (A, "workflow_dispatch")])
@pytest.mark.asyncio
async def test_unrelated_workflow_run_does_not_suppress_no_workflows(propagation_clock, head, event) -> None:
    forge = WorkflowRunsForge(head=head, event=event, clock=propagation_clock)
    assert ci_gate._snapshot(forge, "acme/widget", PR, A).outcome == "no_checks"
    result = await ci_gate.wait_for_ci(forge, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60)
    assert result.outcome == "no_workflows"
    assert propagation_clock[0] == 1600


def test_workflow_runs_pagination_and_live_head_binding(propagation_clock) -> None:
    forge = WorkflowRunsForge(clock=propagation_clock)

    def run(args, **kwargs):
        if "/actions/runs?" in args[-1]:
            first = not args[-1].endswith("&page=2")
            return api_page(args, {"total_count": 2, "workflow_runs": [
                {**forge.workflow, "head_sha": B} if first else forge.workflow,
            ]}, next_page=first)
        return forge(args, **kwargs)

    assert ci_gate._snapshot(run, "acme/widget", PR, A).outcome == "pending"
    forge.head = A

    def moving(args, **kwargs):
        result = run(args, **kwargs)
        if "/actions/runs?" in args[-1]:
            forge.head = B
        return result

    assert ci_gate._snapshot(moving, "acme/widget", PR, A).outcome == "moved"


@pytest.mark.parametrize("failure", [
    "timeout", "http502", "json", "empty", "page", "row", "incomplete", "changing",
])
@pytest.mark.asyncio
async def test_workflow_run_read_failure_retries_to_green(propagation_clock, failure) -> None:
    forge = WorkflowRunsForge(checks_at=1720, clock=propagation_clock)

    def run(args, **kwargs):
        if failure == "changing" and args[-1].endswith("&page=2"):
            return api_page(args, {"total_count": 2, "workflow_runs": []})
        result = forge(args, **kwargs)
        if "/actions/runs?" in args[-1] and forge.run_reads == 1:
            if failure == "timeout":
                raise subprocess.TimeoutExpired(args, kwargs["timeout"])
            if failure == "http502":
                return subprocess.CompletedProcess(args, 1, "", "HTTP 502 Bad Gateway")
            if failure == "changing":
                return api_page(args, {"total_count": 1, "workflow_runs": []}, next_page=True)
            result.stdout = {
                "json": "{", "empty": "[]", "page": "{}",
                "row": '{"total_count":1,"workflow_runs":[{}]}',
                "incomplete": '{"total_count":1,"workflow_runs":[]}',
            }[failure]
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60, no_checks_grace_s=0)
    assert result.outcome == "green"
    assert propagation_clock[0] == 1720


@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.asyncio
async def test_workflow_run_read_failures_use_existing_retry_bound(propagation_clock, permanent) -> None:
    forge = WorkflowRunsForge(clock=propagation_clock)

    def run(args, **kwargs):
        result = forge(args, **kwargs)
        if "/actions/runs?" in args[-1]:
            result.returncode, result.stderr = 1, "HTTP 403 Forbidden" if permanent else "HTTP 502 Bad Gateway"
        return result

    result = await ci_gate.wait_for_ci(run, "acme/widget", PR, A,
        timeout_s=10800, stopped=lambda: False, poll_s=60)
    assert result.outcome == ("error" if permanent else "timeout")
    assert forge.run_reads == (1 if permanent else 10)
    assert ("operator action required" in result.reason) is permanent


@pytest.mark.asyncio
async def test_workflow_runs_query_mutation_fails_liveness(monkeypatch, propagation_clock) -> None:
    import inspect

    source = inspect.getsource(ci_gate._snapshot)
    needle = "_head_has_workflow_runs(run, repo, sha) if not checks and not statuses else False"
    assert needle in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace(needle, "False", 1), "<dropped-workflow-runs>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_snapshot", namespace["_snapshot"])
    with pytest.raises(AssertionError):
        await test_workflow_run_without_checks_waits_then_goes_green(propagation_clock, "queued", "pull_request")


@pytest.mark.parametrize(("needle", "replacement", "head", "event"), [
    ('row["head_sha"] == sha and ', "", B, "pull_request"),
    ('and row["event"] in {"pull_request", "pull_request_target"}', "", A, "push"),
])
@pytest.mark.asyncio
async def test_workflow_run_identity_mutations_fail(monkeypatch, propagation_clock, needle, replacement, head, event) -> None:
    import inspect

    source = inspect.getsource(ci_gate._head_has_workflow_runs)
    assert needle in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace(needle, replacement, 1), "<unbound-workflow-run>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_head_has_workflow_runs", namespace["_head_has_workflow_runs"])
    with pytest.raises(AssertionError):
        await test_unrelated_workflow_run_does_not_suppress_no_workflows(propagation_clock, head, event)


@pytest.mark.parametrize("slot_full", [False, True])
@pytest.mark.parametrize("private", [False, True])
@pytest.mark.parametrize("budget", [0, 1])
@pytest.mark.asyncio
async def test_conflicting_base_ci_wait_liveness(tmp_path, monkeypatch, propagation_clock, private, budget, slot_full) -> None:
    fast_budget(monkeypatch)
    """A real conflicting base advance while waiting must reach ready in this attempt.

    With every local repair slot taken, a live conflicting head stays in the
    slot wait (#2304 + #2312 integration): it neither drops back into another
    CI wait nor starts the repair before admission.
    """
    import sys
    from mimir_cultivate.worklink.safe_git import ControllerGitPublication

    remote, checkout = tmp_path / "remote", tmp_path / "checkout"
    branch = "issue/2050-a1"
    token = "ghp_" + "ExistingIssueMergeFixture" * 2
    remote.mkdir()

    def git(path, *args, check=True):
        return subprocess.run(["git", "-C", str(path), *args],
            capture_output=True, text=True, check=check, timeout=30)

    git(remote, "init", "-q", "-b", "main")
    for key, value in (("user.name", "Test"), ("user.email", "test@example.com"), ("commit.gpgsign", "false")):
        git(remote, "config", key, value)
    (remote / "fix.py").write_text('value = "original"\n')
    (remote / "fixture.txt").write_text(f"{token}\noriginal\n")
    for name in ("removed.txt", "restored.txt"):
        (remote / name).write_text("original\n")
    git(remote, "add", ".")
    git(remote, "commit", "-qm", "Initial base")
    initial = git(remote, "rev-parse", "HEAD").stdout.strip()
    subprocess.run(["git", "clone", "-q", str(remote), str(checkout)], check=True)
    git(checkout, "switch", "-qc", "issue/2050-a1")
    for key, value in (("user.name", "Test"), ("user.email", "test@example.com"),
                       ("commit.gpgsign", "false"), ("remote.origin.url", "https://github.com/acme/widget.git")):
        git(checkout, "config", key, value)
    retained = None
    pushed, prompts, focused, outcomes = [], [], [], []

    def record_push(result):
        result.check_returncode()
        forge.head = git(remote, "rev-parse", f"refs/heads/{branch}").stdout.strip()
        pushed.append(forge.head)
        if len(pushed) > 1:
            forge.mergeable, forge.merge_state = "MERGEABLE", "CLEAN"

    if private:
        fd = os.open(checkout, os.O_RDONLY | os.O_DIRECTORY)
        try:
            retained = ControllerGitPublication.capture(fd, checkout, branch, tmp_path / "metadata")
        finally:
            os.close(fd)

    class Publication:
        push_url = "https://github.com/acme/widget.git"

        @property
        def initial_head(self):
            return retained.initial_head

        def reclaim_checkout(self):
            return retained.reclaim_checkout()

        def recovery_state(self):
            return retained.recovery_state()

        def run(self, *args, **kwargs):
            if args[0] in {"fetch", "push"}:
                assert self.push_url in args
                args = tuple(str(remote) if arg == self.push_url else arg for arg in args)
            result = retained.run(*args, **kwargs)
            if args[0] == "push":
                record_push(result)
            return result

    publication = Publication() if private else None

    def current(*args):
        result = publication.run(*args) if publication else git(checkout, *args, check=False)
        assert result.returncode == 0, result.stderr
        return result.stdout.strip()

    forge = Forge({})
    report_tracker_receipts(monkeypatch, forge)
    live = [initial]

    def advance_base():
        if live[0] == initial:
            (remote / "fix.py").write_text('value = "base"\n')
            git(remote, "mv", "fixture.txt", "renamed.txt")
            for name in ("removed.txt", "restored.txt"):  # The leaf deletes both.
                (remote / name).write_text("base\n")
            git(remote, "commit", "-qam", "Conflicting sibling")
            live[0] = git(remote, "rev-parse", "HEAD").stdout.strip()
            forge.mergeable, forge.merge_state = "CONFLICTING", "DIRTY"

    def runner(args, **kwargs):
        if args[0] == "git":
            if args[3] == "push":
                result = git(checkout, *[str(remote) if arg == "origin" else arg for arg in args[3:]], check=False)
                record_push(result)
                return result
            args = [str(remote) if arg == "https://github.com/acme/widget.git" and "fetch" in args else arg
                    for arg in args]
            return subprocess.run(
                args, capture_output=True, text=kwargs.get("text", True), timeout=30, input=kwargs.get("input"),
            )
        if args[:2] == ["gh", "api"] and "/git/ref/heads/" in args[-1]:
            return subprocess.CompletedProcess(args, 0, json.dumps({
                "ref": "refs/heads/main", "object": {"type": "commit", "sha": live[0]},
            }), "")
        if args[:2] == ["gh", "api"] and "check-runs?" in args[-1]:
            # There can be no CI on the conflicting head; only the integrated
            # descendant receives a successful hosted check.
            rows = [] if len(pushed) == 1 else [{**check("success"), "head_sha": forge.head}]
            return subprocess.CompletedProcess(args, 0,
                json.dumps({"total_count": len(rows), "check_runs": rows}), "")
        if args[:2] == ["gh", "api"] and "/statuses?" in args[-1]:
            return subprocess.CompletedProcess(args, 0, "[]", "")
        return forge(args, **kwargs)

    async def wait(*args, **kwargs):
        sleep = ci_gate.asyncio.sleep

        async def poll(delay):
            advance_base()
            await sleep(delay)

        with monkeypatch.context() as patch:
            patch.setattr(ci_gate.asyncio, "sleep", poll)
            result = await ci_gate.wait_for_ci(*args, **kwargs)
        outcomes.append(result.outcome)
        return result

    @dataclass(frozen=True)
    class Spec:
        repo_url: str = "https://github.com/acme/widget.git"
        base_ref: str = "main"
        timeout_s: int = 5
        backend_config: dict | None = None
        factory_credential_settings: tuple = ()
        builder_lease_credit: bool = False

    class Backend:
        name = "opencode"

        def work_spec(self, order, **kwargs):
            prompts.append(order.prompt)
            assert "Base-integration repair round 1" in order.prompt
            assert live[0] in order.prompt and pushed[0] in order.prompt
            assert "Do not rebase" in order.prompt
            assert current("rev-parse", "MERGE_HEAD") == live[0]
            assert "<<<<<<<" in (checkout / "fix.py").read_text()
            assert {"DU removed.txt", "DU restored.txt"} <= set(current("status", "--porcelain").splitlines())
            return Spec(backend_config={"test_env": {}})

        async def interpret(self, order, result):
            value = "base+leaf" if prompts else "leaf"
            (checkout / "fix.py").write_text(f'value = "{value}"\n')
            (checkout / "removed.txt").unlink()
            if prompts:
                (checkout / "restored.txt").write_text("resolved\n")
            else:
                (checkout / "restored.txt").unlink()
            if prompts:
                (checkout / "renamed.txt").write_text(f"{token}\nresolved\n")
                result = subprocess.run([sys.executable, "-c",
                    "import runpy; assert runpy.run_path('fix.py')['value'] == 'base+leaf'"],
                    cwd=checkout, capture_output=True, timeout=30)
                assert result.returncode == 0
                focused.append(result.returncode)
            return RawResult(0, None, "success", None, builder_complete=True)

    class Compute:
        async def launch(self, spec):
            return LaunchHandle("local_subprocess", "42")

        async def wait(self, handle, timeout):
            return ComputeResult(0, "", "")

        async def cleanup(self, handle):
            pass

    started = datetime.now(UTC)
    claim = ClaimRecord(2050, 1, "agent", started)
    forge.comments.append(claim.to_comment())
    claims = ChainlinkClaims(agent_id="agent", home_path=tmp_path, runner=runner)
    admissions: list[bool] = []
    if slot_full:
        # The shared arbiter admits CI repairs since #2379 (68233241b).
        acquire = orchestrator.acquire_ordinary_ci_slot

        def contended(home, slot_claims, record, *, cap):
            # The first admission finds every slot taken; the next one is free.
            admitted = acquire(home, slot_claims, record, cap=0 if not admissions else cap)
            admissions.append(admitted)
            assert admitted or not prompts, "repair started before local admission"
            return admitted

        monkeypatch.setattr(orchestrator, "acquire_ordinary_ci_slot", contended)

    async def observe(**kwargs):
        return validate_evidence(WorklinkEvidence(
            issue=2050, attempt=1, backend="opencode", branch="issue/2050-a1", checkout=str(checkout),
            started_at=started.isoformat(), finished_at=started.isoformat(), files_changed=["fix.py"],
            diff_stat="1 file", commands=[], tests=TestResult("focused tests", exit_code=0), pr_url=None, status="completed",
            builder_complete=True,
            gate_mode="ci", diff_observed=True,
        ))

    monkeypatch.setattr(orchestrator, "observe_evidence", observe)
    monkeypatch.setattr(orchestrator, "wait_for_ci", wait)
    monkeypatch.setattr(orchestrator, "_open_pr", lambda *a, **kw: PR)
    monkeypatch.setattr(orchestrator, "_with_outside_checkout_detection", lambda value, **kw: value)
    monkeypatch.setattr(orchestrator, "_persist_run_state", lambda *a, **kw: None)
    monkeypatch.setattr(orchestrator, "_cleanup_checkout_after_transition", lambda *a, **kw: None)
    try:
        result = await orchestrator.WorklinkRunner(home=tmp_path, repo=checkout)._finalize(
            issue=orchestrator.IssueContext(2050, "Integrate base", "body", set()),
            claims=claims, claim_record=claim, attempt=1,
            config=WorklinkConfig(defaults=WorklinkDefaults(max_ci_repair_rounds=budget, ci_wait_timeout_s=10800)),
            backend=Backend(), compute=Compute(), compute_result=ComputeResult(0, "", ""),
            order=WorkOrder(issue_id=2050, checkout=checkout, prompt="fix", rules=None, timeout_s=5),
            lease=CheckoutLease(2050, 1, checkout, checkout, "issue/2050-a1", "main", initial),
            spec=Spec(backend_config={"test_env": {}}), started=started,
            test_cmd=None, root_dirty_before=(), runner=runner, publication=publication, gate_mode="ci",
            terminal_release=orchestrator._TerminalClaimRelease(claims, home=tmp_path, issue_id=2050, attempt=1),
        )
        assert result.status == ("completed" if budget else "blocked"), result.reason
        assert result.review_ready is bool(budget)
        assert outcomes == (["conflicting", "green"] if budget else ["conflicting"])
        if slot_full:
            assert admissions == ([False, True] if budget else [])
        assert propagation_clock[0] == 1010  # one poll, not the three-hour CI deadline
        assert len(pushed) == 1 + budget and len(prompts) == budget and len(focused) == budget
        assert forge.ready_calls == budget
        evidence = json.loads(result.evidence_path.read_text())
        assert evidence["ci_repair_rounds"] == budget and evidence["attempt"] == 1
        if budget:
            assert current("rev-list", "--parents", "-n", "1", "HEAD").split()[1:] == [pushed[0], live[0]]
            assert current("show", "HEAD:fix.py") == 'value = "base+leaf"'
            assert git(remote, "show", f"{pushed[-1]}:renamed.txt").stdout == f"{token}\nresolved\n"
            assert git(remote, "show", f"{pushed[-1]}:restored.txt").stdout == "resolved\n"
            assert not git(remote, "ls-tree", pushed[-1], "removed.txt").stdout
        else:
            assert "budget exhausted" in result.reason
    finally:
        if retained:
            retained.close()


@pytest.mark.parametrize("case", [
    "pr_head", "pr_base", "local_head", "dirty", "ref_identity", "object_type", "missing_tip",
    "fetched_tip", "moving_base", "base_advanced", "effect_head", "effect_base",
    "fetch_failure", "merge_failure", None,
])
def test_base_integration_live_binding_fails_closed(case) -> None:
    """No stale ref, missing attestation or different head can start the merge."""
    calls, reads = [], []
    forge = Forge({})

    def run(args, **kwargs):
        calls.append(args)
        if args[0] == "git":
            operation = args[3]
            output, code = "", 0
            if operation == "rev-parse":
                output = (B if case == "local_head" else A) if args[-1] == "HEAD" else (
                    A if case == "fetched_tip" else B
                )
                if case == "base_advanced" and args[-1] != "HEAD" and len(reads) >= 3:
                    output = "c" * 40
            elif operation == "status" and case == "dirty":
                output = " M fix.py"
            elif operation == "fetch" and case == "fetch_failure":
                code = 1
            elif operation == "merge" and case == "merge_failure":
                code = 128
            return subprocess.CompletedProcess(args, code, output, "")
        if "/git/ref/heads/" in args[-1]:
            reads.append(args)
            data = {"ref": "refs/heads/main", "object": {"type": "commit", "sha": B}}
            if case == "ref_identity":
                data["ref"] = "refs/heads/other"
            elif case == "object_type":
                data["object"]["type"] = "tag"
            elif case == "missing_tip":
                data["object"].pop("sha")
            elif case == "moving_base" and len(reads) % 2 == 0:
                data["object"]["sha"] = "c" * 40
            elif case == "base_advanced" and len(reads) >= 2:
                data["object"]["sha"] = "c" * 40
            return subprocess.CompletedProcess(args, 0, json.dumps(data), "")
        result = forge(args, **kwargs)
        data = json.loads(result.stdout)
        if forge.reads == 1:
            if case == "pr_head":
                data["headRefOid"] = B
            if case == "pr_base":
                data["baseRefName"] = "other"
        elif case == "effect_head":
            data["headRefOid"] = B
        elif case == "effect_base":
            data["baseRefName"] = "other"
        result.stdout = json.dumps(data)
        return result

    error = None
    try:
        tip = orchestrator._prepare_ci_base_integration(
            Path("/checkout"), "main", "acme/widget", PR, A, runner=run,
        )
    except orchestrator.WorklinkError as exc:
        error = str(exc)
    if case in {None, "base_advanced"}:
        assert error is None
        assert tip == ("c" * 40 if case == "base_advanced" else B)
        merge = next(args for args in calls if args[0] == "git" and args[3] == "merge")
        assert merge[4:] == ["--no-ff", "--no-commit", tip]
        assert len(reads) == (4 if case == "base_advanced" else 2)
    else:
        assert error is not None, f"{case} must refuse base integration"
        merges = [args for args in calls if args[0] == "git" and args[3] == "merge"]
        assert len(merges) == (1 if case == "merge_failure" else 0)
        assert len(reads) <= 6


@pytest.mark.parametrize("missing", [A, B, None])
def test_base_integration_preserves_authorized_head_and_live_base(missing) -> None:
    checked = []

    def run(args):
        checked.append(args[-2])
        return subprocess.CompletedProcess(args, int(args[-2] == missing), "", "")

    error = None
    try:
        orchestrator._verify_ci_base_integration(Path("/checkout"), A, B, runner=run)
    except orchestrator.WorklinkError as exc:
        error = str(exc)
    assert (error is not None) is (missing is not None)
    if missing is None:
        assert checked == [A, B]


@pytest.mark.asyncio
async def test_ignoring_conflicting_mutation_fails_liveness(tmp_path, monkeypatch, propagation_clock) -> None:
    import inspect

    source = inspect.getsource(ci_gate._snapshot)
    needle = 'if mergeable == "CONFLICTING":'
    assert needle in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace(needle, "if False:", 1), "<ignored-conflict>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_snapshot", namespace["_snapshot"])
    wait = ci_gate.wait_for_ci

    async def short_wait(*args, **kwargs):
        # A few pending polls distinguish this mutant; no need to spend the
        # fixture's entire three-hour virtual budget on requests.
        return await wait(*args, **{**kwargs, "timeout_s": 30})

    monkeypatch.setattr(ci_gate, "wait_for_ci", short_wait)
    with pytest.raises(AssertionError):
        await test_conflicting_base_ci_wait_liveness(tmp_path, monkeypatch, propagation_clock, True, 1, False)


@pytest.mark.asyncio
async def test_unknown_as_conflict_mutation_fails(monkeypatch, propagation_clock) -> None:
    import inspect

    source = inspect.getsource(ci_gate._snapshot)
    needle = 'if mergeable == "CONFLICTING":'
    assert needle in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace(needle, 'if mergeable in {"CONFLICTING", "UNKNOWN"}:', 1),
                 "<unknown-is-conflict>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_snapshot", namespace["_snapshot"])
    with pytest.raises(AssertionError):
        await test_unknown_mergeability_retries_without_repair(propagation_clock)


@pytest.mark.parametrize(("needle", "replacement", "case"), [
    ('pr.get("headRefOid") != sha', "False", "pr_head"),
    ('pr.get("baseRefName") != base', "False", "pr_base"),
    ('checked("rev-parse", "HEAD") != sha', "False", "local_head"),
    ('if checked("status", "--porcelain=v1", "--untracked-files=all"):', "if False:", "dirty"),
    ('data.get("ref") != f"refs/heads/{base}"', "False", "ref_identity"),
    ('obj.get("type") != "commit"', "False", "object_type"),
    ('fetched == tip and live_tip() == tip', 'live_tip() == tip', "fetched_tip"),
    ('fetched == tip and live_tip() == tip', 'fetched == tip', "moving_base"),
    ('pr.get("headRefOid") != sha', "False", "effect_head"),
    ('pr.get("baseRefName") != base', "False", "effect_base"),
    ('if result.returncode != 0:', "if False:", "fetch_failure"),
    ('if merged.returncode != 0:', "if False:", "merge_failure"),
])
def test_base_integration_binding_mutations_fail(monkeypatch, needle, replacement, case) -> None:
    import inspect

    source = inspect.getsource(orchestrator._prepare_ci_base_integration)
    assert needle in source
    namespace = dict(vars(orchestrator))
    exec(compile(source.replace(needle, replacement, 1), "<unbound-base-integration>", "exec"), namespace)
    monkeypatch.setattr(orchestrator, "_prepare_ci_base_integration", namespace["_prepare_ci_base_integration"])
    with pytest.raises(AssertionError):
        test_base_integration_live_binding_fails_closed(case)


@pytest.mark.parametrize(("replacement", "missing"), [("(base,)", A), ("(sha,)", B)])
def test_base_integration_ancestry_mutations_fail(monkeypatch, replacement, missing) -> None:
    import inspect

    source = inspect.getsource(orchestrator._verify_ci_base_integration)
    assert "(sha, base)" in source
    namespace = dict(vars(orchestrator))
    exec(compile(source.replace("(sha, base)", replacement, 1), "<dropped-integration-parent>", "exec"), namespace)
    monkeypatch.setattr(orchestrator, "_verify_ci_base_integration", namespace["_verify_ci_base_integration"])
    with pytest.raises(AssertionError):
        test_base_integration_preserves_authorized_head_and_live_base(missing)


@pytest.mark.asyncio
async def test_mergeability_head_binding_mutation_fails(monkeypatch, propagation_clock) -> None:
    import inspect

    source = inspect.getsource(ci_gate._snapshot)
    assert "if head == sha:" in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace("if head == sha:", "if True:", 1), "<unbound-mergeability>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_snapshot", namespace["_snapshot"])
    with pytest.raises(AssertionError):
        test_conflict_mergeability_cannot_authorize_another_head(propagation_clock, B)


@pytest.mark.parametrize("bad_field", ["mergeable", "mergeStateStatus"])
@pytest.mark.asyncio
async def test_missing_mergeability_trusted_mutation_fails(monkeypatch, bad_field, propagation_clock) -> None:
    import inspect

    source = inspect.getsource(ci_gate._snapshot)
    needle = 'raise _TransientForgeReadError("CI PR mergeability is unavailable")'
    assert needle in source
    namespace = dict(vars(ci_gate))
    exec(compile(source.replace(needle, "pass", 1), "<trusted-missing-mergeability>", "exec"), namespace)
    monkeypatch.setattr(ci_gate, "_snapshot", namespace["_snapshot"])
    with pytest.raises(AssertionError):
        await test_mergeability_missing_fails_closed(bad_field, propagation_clock)
