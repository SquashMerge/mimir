# Binding guards

Authorized facts remain exact. Consumed facts are freshly derived for each
ordinary event/heartbeat and checked again before their effect. Re-derivation
does not transfer a checkout lease, reviewed/approved head, push expectation, or
attestation to different authority.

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
