# Binding guards

## CI-state family

**Authorized** facts remain exact. **Consumed** facts are re-derived for that
exact head at each decision boundary. Historical CI in events/evidence is
diagnostic, never permission to approve, publish, repair or rerun.

| Guard | Bound fact | Capture / verification | Refusal | Recovery | Class |
| --- | --- | --- | --- | --- | --- |
| CI wait | Complete current checks and latest status per context | `worklink/ci_gate.py:_snapshot`, every poll, bracketed by PR-head reads | `pending`, `timeout` | Next CI poll; deadline parks as `ci_waiting` for the reaper | consumed |
| CI pagination race | Check collection count | `_snapshot`, paginated reads | `CI check count changed while reading` | Next poll reads the whole collection again; malformed/incomplete stable responses fail closed | consumed |
| Cancellation/starvation classification | Job execution, runner acquisition and current conclusion | `_actions_job_evidence`, `_runner_starved`, live job/run APIs | `runner_starved`, `CI job changed while reading` | Bounded infrastructure reruns; state races retry next poll, exhausted starvation parks for reaper | consumed |
| Actions identity | Repository, job/run IDs and immutable head | `_actions_job_evidence` before classification, logs or rerun | `Actions job/run repository or immutable head binding unavailable` | Operator action required: restore verified Actions identity | authorized |
| Starvation/pending hold | Current CI, not the checkpoint's old conclusion | `ci_recovery.py` records exact claim/head/attempt; scheduled reaper calls `resume_for_home` and `resume_starved_ci` | `ci_runner_starved`, `ci_waiting` | Next reaper tick: pending/starved/infrastructure stays parked, green continues to review-ready, real red enters normal same-attempt repair, moved head refuses under existing rules | consumed |
| Continuation ownership | Exact latest claim, checkout, attempt, publication and original head | `load_checkpoint`, `resume_starved_ci`; issue lock, current labels/stop/release records, safe publication capture | `CI continuation revoked`, `CI repair checkout head changed` | Operator action required: reconcile exact ownership or restore authorized checkout | authorized |
| Continuation admission | Current issue lock/reservation availability | `resume_starved_ci`, live lock table and claim result | `CI continuation already owned`, `CI issue lock is held`, `CI issue reservation unavailable` | Next reaper tick retries after ordinary owner completion | consumed |
| Rerun allowance | Spent per-head/per-check allowance | `StarvedReruns`; holds resume passively, never reset the old head's allowance | `CI runner starvation exhausted`, infrastructure rerun exhausted | Reaper observes CI without more reruns; new repaired head gets normal allowance | authorized |
| Infrastructure rerun | Job still terminal and failing | `rerun_infrastructure`, live job/run/head immediately before POST | Boolean refusal, reported as rerun unavailable | Next ordinary poll/reaper observes current CI; no speculative code repair for cancellation/setup alone | consumed |
| Ready effect | Complete green CI at exact pushed head | `ready_pr`, after body update, before ready mutation, head checked again | `CI no longer green before ready` | Next CI poll; transient read outage parks for reaper | consumed |
| CI repair entry | CI still red after local capacity wait | `_finalize`, live snapshot during queue wait and after admission | Non-red restarts observation without spending repair round | Next CI poll processes green/pending/infrastructure; green does not need a local slot | consumed |
| Approval blocker | Complete passing checks/statuses at requested head | `review_checks.approval_blocker`, pure validation of caller's live reads | `CI checks not green`, malformed/incomplete/head diagnostics | Next ordinary review event reads CI again | consumed |
| Forge approval | CI green at the reviewed head | `submit_review`, live checks/status and final PR-head read before POST | `approval refused` | Next ordinary review event retries live CI; moved reviewed head needs new review | consumed |
| CLI approval | CI green at reviewed head | `claim_review_submission`, fresh reads after matching-review discovery | Approval CI refusal | Next ordinary review event retries live CI | consumed |
| Forge ready | Green CI at the authorized head | `mark_pull_request_ready`, before and after reviews, final PR-head read | `ci_not_green_at_head`, `ci_unavailable` | Next ordinary PR event reads live CI without reminting authority | consumed |
| CI remediation | Real completed failure still exists at authorized head | `remediation_checkout_preflight`, including server-discovered/already-reminted scopes; final PR-head read | `checks are no longer failing`, `head moved` | Next ordinary CI event rechecks; cancellation/setup alone does not start repair; moved head follows existing authorization rules | consumed |
| CI-watch emission | Live run status/conclusion and exact run/head/repository | `github-ci-watch/scripts/poller.py:_live_run`, before and again after log enrichment, immediately before emission | Pending/unavailable live run suppresses alert and retains cursor gap | Next ordinary poll observes completion; recovered success suppresses stale failure, pending then failure emits | consumed |
| Reviewed / approved head | Content actually reviewed | Scope head, `revalidate_review_head_for_context`, review `commit_id`, review submission guard | Reviewed head no longer current | Operator action required: review new content; never slide an approval | authorized |
| Expected push head | Expected pre-push head (`expectedHeadOid` where supported) | Repository push boundary and Worklink pre-push head check (unchanged) | Remote head mismatch | Operator action required: reconcile push target | authorized |
| Attested content | Exact PR/actor/content identity | Trust verdict, content readers, ready-actor attestation (unchanged) | Content withheld / attestation unavailable | Operator action required: restore valid attestation | authorized |

### Recovery trigger

The ordinary `worklink-reaper` runs every **30 minutes** by default, configured
by `MIMIR_WORKLINK_REAPER_CRON`; explicitly disabling it disables this trigger.
It adopts legacy starved labels from latest exact-claim publication evidence
**before** pruning checkouts, then probes checkpoints against live CI. It does
not dispatch a new attempt. Holds protect checkouts from TTL pruning and keep
competing PR remediation out. Repair count and pushed head survive controller
exit. Parked probes never reset/spend rerun budgets; only real red enters the
normal local-slot/repair pipeline. This intentionally prefers passive recovery
over replaying an unproven legacy rerun allowance.

The per-issue resource lock still rejects symlinks, foreign owners, wrong modes,
hardlinks and contention. Directory traversal opens existing ancestors before
creating missing components and uses search-only descriptors on Linux, so an
unprivileged controller can lock its own state below non-readable ancestors.

Focused liveness/refusal and executable mutation tests are in
`test_worklink_ci_gate.py`, `test_ci_recovery.py`, `test_ci_live_guards.py`, `test_review_checks.py`,
`test_forge_ready.py` and `test_repo_tool_wiring.py`. Mutants run in memory and
are restored by pytest monkeypatch; they do not leave weakened source on disk.
Lock symlinks are rejected by the no-follow open before the inode-integrity
predicate is reachable; mutating that later predicate cannot discriminate a
symlink fixture. Its owner/mode/hardlink mutants exercise reachable refusals.
