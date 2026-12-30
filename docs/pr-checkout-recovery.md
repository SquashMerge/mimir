# Retained PR checkout recovery

> **Prerequisite:** PR checkout leases, recovery bundles, and PR-write
> retirement are supplied by the optional **Cultivate** plugin
> (`mimir cultivate pr-lease` / `mimir cultivate pr-retirement`). See
> [Plugins](plugins.md#reclaimed-pr-checkout-recovery).

Each authorized PR event receives a server-issued checkout grant consumed when
acquiring the lease; after attestation, `repo_checkout` can return only that
turn's recorded checkout.

## Resume or reclaim

- **Unchanged scoped base:** ordinary resume requires fresh remote-head
  verification, matching checkout identity, author attestation, and clean lease
  lineage (unattested or operator commits are never silently adopted).
- **Changed scoped base with unpublished ancestral commits:** Worklink reclaims
  immediately rather than re-pinning retained history onto the new base (even if
  the new base is a descendant). Unpublished history is preserved in a verified
  recovery bundle, a home-bound lease/lineage manifest, and a checkout archive
  (including Git metadata, staged, dirty, untracked, and ignored files) before
  retiring the old checkout and acquiring a fresh lease.
- **Divergent PR history:** follows the divergent-history reconciliation path
  with preservation and redundant-patch checks.
- **Unsafe or uncertain state:** refuses rather than extending authority. Active
  turns/jobs, mismatched identity, remote-head races, or failed preservation
  block retirement and direct the operator to stop the owner and inspect
  `mimir cultivate pr-lease recovery list`.

Reclamation never grants attestation. Incompatible bundles appear under
`preserved_prior_work` for explicit review rather than automatic adoption.

### Operator recovery commands

Run with the agent's `MIMIR_HOME` and `MIMIR_PR_CHECKOUT_LEASE_ROOT`:

```bash
mimir cultivate pr-lease recovery list
mimir cultivate pr-lease recovery restore <bundle-id>
mimir cultivate pr-lease recovery discard <bundle-id|lease>
# Root operator only, outside an agent turn (exports untrusted checkout, never an agent lease):
mimir cultivate pr-lease recovery restore --unverified <bundle-id>
```

- `list` prints JSON describing each bundle's ID, repository, PR, branch, head,
  and verification/availability status.
- `restore <bundle-id>` fast-forward restores one verified bundle into a
  matching idle live lease.
- `restore --unverified <bundle-id>` (real and effective root UID outside an
  agent turn) exports to `.recovery/operator-<bundle-id>` with an audit PR
  comment and durable `.recovery/operator-events.jsonl` record.
- `discard <bundle-id|lease>` (as the lease-root owner) marks work superseded
  while keeping the bundle available for manual inspection/restore. Stop any
  owning turn or job before discarding a lease.

### Disk retention

The Worklink reaper deletes recovery bundles older than
`MIMIR_PR_CHECKOUT_RECOVERY_RETENTION_DAYS` (default 14 days), along with their
manifests and checkout/worktree archives. For a recorded bundle, GitHub must
confirm that the exact PR is closed or merged. An open PR, an unavailable PR
state, or an unreadable manifest keeps the bundle. Bundles with no manifest
expire by age alone. A restore in progress holds the lease-root lock and
prevents deletion. Operator-exported checkouts and the operator audit journal
are separate from bundle retention. If the Worklink reaper isn't installed, the
PR checkout lease reaper performs bundle cleanup on its existing schedule.

The Worklink reaper also removes abandoned `pr-remediation-…/<PR>-<attempt>`
checkouts past `defaults.reaper_ttl_s` (default one day). It checks the
durable repair ledger, including parked CI owners, and requires the executor
to confirm the checkout has no unreleased session of the running OpenCode
daemon. A session record from an earlier daemon only counts until the session's
deadline: that session can no longer continue. If ownership, the record or the
running daemon's generation can't be read, or the ledger is missing, the
checkout stays.

When a sweep removes data, `worklink_pr_storage_pruned` reports
`recovery_bundles`, `repair_checkouts`, and the estimated allocated `freed_bytes`.
Failed deletions are retried on the next sweep.

## Legacy PR-write retirement (`MIMIR_PR_WRITE_RETIREMENT`)

When `MIMIR_PR_WRITE_RETIREMENT` is enabled, legacy PR write leases, recovery
bundles, draft archives, and reclamation wakes are retired:

```bash
mimir cultivate pr-retirement list       # read-only JSON inventory and marker status
mimir cultivate pr-retirement migrate    # with flag set: archive leases/bundles under <lease-root>/.retired/<epoch>/
mimir cultivate pr-retirement rollback   # with flag unset: restore legacy PR writes in a fresh epoch
```

`migrate` refuses while a legacy writer holds the lease root, converts each
lease into a verified bundle plus tar archive, and logs one operator notice per
PR. Clean unpublished work is preserved rather than auto-imported into Worklink.

The retirement marker binds both the lease root and
`<home>/state/pr-lease-drafts` by path and by a mode-0600 32-byte hex identity
token (`.pr-write-retirement-identity-token`) created exclusively by `migrate`
(never by startup). Comparing tokens rather than inodes avoids false failures
when virtiofs renumbers inodes across VM restarts; missing/mismatched tokens
(`root_recreated`), symlink/wrong-mode/wrong-owner tokens (`root_untrusted`), or
missing root records (`marker_invalid`) fail closed at startup.

## Wake after reclamation

Expiry and base-change reclamation write a pending wake into the home-bound
recovery manifest **before** deleting the checkout. The lease reaper drains
pending wakes on every sweep (including after restart) for verified bundles
whose source checkout is gone, queueing a PR-specific heartbeat-authority
maintenance event. The manifest supplies only a repository/PR hint — never old
grants or local-head authority; normal live-snapshot and own-PR scope checks
still apply.
