# Binding guards

Authorized facts remain exact. Consumed facts are freshly derived for each
ordinary event/heartbeat and checked again before their effect. Re-derivation
does not transfer a checkout lease, reviewed/approved head, push expectation, or
attestation to different authority.

## Checkout recovery and PR leases

`authorized` facts remain exact: possession of a bundle is not authority to admit
its bytes, switch PR identity, review another head, or push. `consumed` facts are
observations re-derived for the current operation. Re-derivation is not permission
to skip effect-time verification.

| Guard | Bound fact | Capture | Refusal code/detail | Recovery | Class |
| --- | --- | --- | --- | --- | --- |
| `_read_recovery_record` path checks | Real bundle, sidecar and configured recovery root, no redirects | Reclaim path; rechecked when reading | `recovery_bundle_unverified` / path redirected | Operator repairs the path; list, inspect, explicit `restore --unverified <id>` or rebuild | **authorized**, kept exact |
| Reclaim manifest provenance | Producer/version, bundle id, home path and home UUID, lease root | `_record_reclaimed_bundle` before deleting source | `recovery_bundle_unverified` / provenance mismatch | Operator inspects heads and uses isolated unverified restore, or rebuilds | **authorized**, kept exact |
| Bundle digest and advertised refs | Attested bundle bytes, work tip and publication tip | SHA256 and refs at reclaim; digest on read and exact imported tips | `recovery_bundle_unverified` or advertised head mismatch | Operator inspects artifact; no automatic trust fallback | **authorized**, kept exact |
| Consumption marker | Bundle was already applied | Atomic manifest write after attested restore | `consumed` | Do not reapply; explicit operator inspection/rebuild | **authorized**, kept exact |
| Same-PR identity | Repository, canonical origin, principal, source root, PR number, destination branch | Lease metadata and server-issued current scope | Identity mismatch / `branch_mismatch` | Operator selects correct PR/branch or rebuilds | **authorized**, kept exact |
| Scope authority | Provenance, event type, operations, head repository/remote, base and all other non-head scope fields | Recorded action scope, validated against its scope id | `scope_authority_mismatch` / `scope_mismatch` | Operator inspects bundle or rebuilds under current authority | **authorized**, kept exact |
| Remediation resume scope head | Current publication observation embedded in composite scope id | Old scope at lease creation; new server-issued scope at resume | Incompatible scope refuses; compatible head movement is re-derived | Next ordinary remediation event admits an ancestral candidate without operator action | **consumed**, re-derived and verified; only `pr_ci_failure` and `pr_changes_requested_stale` |
| Current publication anchor | Current published head, not reclaim-time scope head | Current scope at resume; fetched again immediately before lease mutation | `scoped_head_stale` | Re-scope on next ordinary PR event; rewritten/non-descendant work then requires operator rebuild | **consumed**, re-derived and live-verified |
| Publication-history continuity | Original published tip must remain ancestor of current publication | Publication ref in bundle; current scope/fetch | `published_history_rewritten` | Operator rebuilds on current published history | **authorized**, ancestor constraint retained |
| Descendant admission | Recovered tip descends from current publication and current lease tip | Imported private refs and live checkout | `work_not_descendant` / `lease_head_not_ancestor` | Operator rebuilds/reconciles; never overwrite divergence | **authorized**, retained and verified |
| Target eligibility | Live identity/expiry, correct branch/origin, clean self-contained checkout, no pending tests | Current on-disk lease, Git state and test reservation at effect | Target identity mismatch, dirty/inactive/alternate refusal, `repo_test_pending` | Repair lease/checkout; obtain fresh lease; pending tests use `repo_test_result` | **consumed**, re-derived and verified |
| Candidate selection | No ambiguous distinct work tips | All current eligible artifacts | `multiple_candidates` | Operator selects `recovery restore <id>` explicitly | **consumed**, re-derived |
| Unverified discovery | Display hints are not provenance | Read-only `git bundle list-heads`, safe sidecar hints, surviving lease identity | `recovery_bundle_unverified` | Agent sees branch/head and `operator action required: mimir cultivate pr-lease recovery restore --unverified <id> or rebuild` | **consumed** inventory, never admission |
| Unverified operator boundary | Real/effective root uid, outside any agent turn | OS identity and current turn at command entry and export | Unavailable to agents | Host/container root operator runs explicit command outside agent turn | **authorized**, kept exact; no TTY/env/flag proof |
| Unverified export integrity | Displayed heads and SHA256 equal imported commit and artifact | Preview before import, compared after import | Bundle changed after inspection | Operator inspects retained objects and rebuilds/restores explicitly | **authorized**, kept exact |
| Unverified export live publication | Work descends from freshly fetched published head; second fetch is unchanged | Canonical current PR lease origin/ref; two operation-time fetches | `work_not_descendant` / published head moved | Operator rebuilds on current head; no automatic retry claim | **consumed**, re-derived and effect-time verified |
| Unverified audit and isolation | PR comment plus event before checkout; no invented clean lineage | Explicit operator command | Comment/event failure prevents checkout | Operator repairs audit transport; inspects retained private objects | **authorized**, retained; root-only checkout is not a lease |
| Normal lease attestation | Producing-turn lineage, author trust, actual content/head | Existing ordinary admission after verified restore | `lineage_commit_mismatch`, `no_author_trust`, `pr_head_moved` (the trust check found another head), `github_unreachable` (GitHub did not answer the trust check), existing attestation codes | Operator rebuilds/reconciles; unverified export never grants agent attestation | **authorized**, unchanged |

Reviewed head, approval head and `expectedHeadOid` are **authorized** facts.
This family does not change their capture, equality checks or effect-time guards.
Base-binding policy belongs to its separate audit family and is unchanged here.

Unverified creation time is the bundle filesystem mtime (UTC), the available
legacy timestamp, not proven provenance. New reclaim manifests record their
creation time explicitly. PR/branch hints can be missing or conflicting; neither
case permits guessing a restore target.

### Mutation evidence

`tests/test_pr_lease_recovery_mutations.py` compiles permissive function variants
in memory, requires the corresponding ordinary regression test to fail, and
restores every function through `monkeypatch`. It covers snapshot regressions,
provenance/integrity, scope authority, imported tips, publication continuity,
selection, live fetches, root/turn identity, reservation, path and audit guards,
and author/lineage attestation.

Some checks overlap intentionally. Removing the local-tip ancestry diagnostic
alone still refuses via `git merge --ff-only`; removing the missing-publication
diagnostic still fails importing the absent publication ref. These are not
permissive mutations. PR identity is checked both by individual fields and by
reconstructed scope equality: the matrix removes both copies of the relevant
boundary for a discriminating permissive alternative. The two operator entry
checks call the same identity guard; that guard is mutated, not just one call.

## Worklink CI mergeability

| Guard | Bound fact | Capture | Refusal code/detail | Recovery | Class |
| --- | --- | --- | --- | --- | --- |
| CI gate live mergeability | `mergeable` / `mergeStateStatus` belong to the authorized pushed head, not a previous or foreign head | Entry and every CI poll, in the same PR read as `headRefOid`; re-read after collecting checks | `conflicting`; missing metadata fails closed; foreign head is `moved` | Same-attempt base-integration round immediately, sharing `max_ci_repair_rounds`; `UNKNOWN` only retries next poll | **consumed**, re-derived; expected push head remains **authorized**, exact |
| Base-integration target | Declared PR base's live branch tip equals fetched commit and a second live ref read | Resolve `git/ref/heads/<base>`, fetch the exact branch to a private integration ref, verify before `merge --no-ff --no-commit <sha>` | `base integration failed`; changed PR base/head, dirty checkout, unavailable or moving live base refuse | Re-derive a moving tip (three bounded fetch attempts); otherwise inspect/repair the base or forge transport | **consumed**, live-verified; PR identity/base and published head remain **authorized** |
| Integration publication continuity | Both authorized published head and verified integration base are ancestors of the candidate | After resolution, controller commit/re-observation, and live PR-head check; before push (repair work order requires focused tests) | `base integration did not preserve published head and verified live base` | Resolve using the pending merge; never rebase or rewrite published history | **authorized**, ancestor constraints retained |
| Absent-workflow grace | Repeated clean, head-bound observations contain neither checks nor statuses | Ten minutes of consecutive successful no-check observations; unknown mergeability/read failures reset grace | `no workflows triggered for this head (<sha>); check the workflow triggers and the PR state` (not a CI timeout) | Correct workflow triggers / PR state, then retry CI | **consumed**, re-derived |

`plugins/cultivate/tests/test_worklink_ci_gate.py` exercises a conflicting base
advance during CI wait with real Git, including controller-private publication
metadata, and proves the repaired merge head reaches review-ready in the same
attempt. Mutation checks require this liveness test to fail when conflicts are
ignored, and the unknown-retry test to fail when `UNKNOWN` starts repair. Further
mutations cover missing mergeability trusted as clean, head/base identity,
checkout cleanliness, both live-fetch equalities, effect-time head, Git failures,
and both ancestry constraints. SHA syntax/type validation is defense in depth:
removing it alone still refuses invalid tips through equality with Git's verified
commit object, so it is not a permissive mutation.

Approvals/reviews bound to heads, expected push-head guards, runner-starvation
handling, and poller conflict remediation for non-Worklink PRs are unchanged.

## Reminder / heartbeat

| Guard | Bound fact | Capture | Refusal / suppression code | Recovery | Class |
| --- | --- | --- | --- | --- | --- |
| `heartbeat_cached_scope_refusal` identity pins | Repository, PR, root, origin, head repository/remote/ref/SHA, base branch, principal, PR author | Server-discovered heartbeat scope, compared to turn-local cached/registry scope | `stale_scope` | Next heartbeat discovers fresh authority; retained checkout work: operator action required: publish or clean up that checkout | **authorized** — exact |
| `heartbeat_cached_scope_refusal` authority pins | Event, operations, checkout ref, provenance | Scope issuance and heartbeat rediscovery | `heartbeat_scope_incompatible` | Next heartbeat issues maintenance authority without reusing an incompatible grant | **authorized** — exact |
| Heartbeat base refresh (`_resolve_heartbeat_git_state`, `refresh_heartbeat_base`) | `observed_base_sha` | Live scope issuance/turn start; replace only an un-checked-out state | `base_advanced_since_event` at effect time | Next heartbeat resolves the live base; active checkout state/evidence is never re-pinned | **consumed** — re-derived and verified |
| `RepoGitTools._fetch_bound_base`, heartbeat/reminder merge/rebase | Issued base SHA equals fetched object and current base-branch tip | Scope issuance, immutable fetch, then branch-tip fetch immediately before merge/rebase | `unverified_base`, `base_advanced_since_event` | Moved tip: next ordinary reminder/heartbeat; mismatched immutable object: operator action required: repair Git transport/repository integrity | **consumed** — effect-time verification |
| `_check_own_changes_requested` cursor series | Base SHA, last reminder, attempts for repo/PR/head/base | Each live PR-list observation; per-repository cursor indexed by PR | Cadence debounce, `pr_changes_requested_gave_up` | A changed head/base starts a fresh series; unchanged delivered failures re-arm after 24 hours; refusal is uncharged | **consumed** — re-derived |
| `_review_recovery_state` reminder outcome matching | Outcome/pending/refusal belongs to the current repo/PR/head/base | Framework recovery event payload, compared to current PR observation | Old-base outcomes excluded; `exempt_hard_refusal` never charges | Fresh base excludes old charges, pending work and refusal reasons automatically | **consumed** — re-derived |
| Reminder refusal carry-over | Current series' latest refusal and self-clearing count | Framework-authored outcome, re-read on each reminder | `self_clearing` / `operator_gated` | Self-clearing: ordinary hourly reminders until `REVIEW_REQUEST_MAX_ATTEMPTS` refusals at unchanged head/base, then park until the 24-hour backstop; changed head/base starts fresh immediately. Unknown/policy faults: operator action required: resolve reported policy/configuration refusal (daily probe remains) | **consumed** — retry metadata, never authority |
| Heartbeat discovery admission | Configured repository, valid PR selector, trusted heartbeat metadata capability, configured own author | Each heartbeat discovery, including cached scopes | `heartbeat_repository_denied`, `heartbeat_pr_invalid`, `heartbeat_identity_missing`, `heartbeat_authority_denied`, `heartbeat_other_author` | Operator action required, named in each refusal: configure binding/identity/authority or select a valid open own PR | **authorized** — exact |
| Heartbeat provider observation | Requested open PR snapshot is available | Each discovery, not a cached refusal | `heartbeat_pr_unverified` | Next heartbeat retries live provider discovery | **consumed** — re-derived |

### Live-tip integration contract

Base binding itself belongs to #2301: resolve the base branch **live at issuance
or turn start**, not from an old PR-creation snapshot. This family's tests supply
fresh issuance snapshots / a resolved live Git tip; they do not implement that
other issue's provider lookup. Between heartbeats the base may advance normally.
After checkout, the turn-start base remains fixed and a subsequent race must
refuse before mutation, then recover on the next ordinary heartbeat/event.

Legacy reminder cursors without a base retain their quiet cadence migration,
but cannot carry a charged budget or unbound recovery outcomes into a newly
observed base series. Pending work and refused outcomes for an old base are not
evidence that the current-base reminder was delivered or failed.

Reviewed head, approval head, `expectedHeadOid`, and attested content are not
consumed retry metadata and are not relaxed by these changes.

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
