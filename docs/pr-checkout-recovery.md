# Retained PR checkout recovery

A freshly authorized PR event receives its own checkout grant. The host consumes that grant
before acquiring the checkout; after successful attestation, `repo_checkout`
can return only the exact checkout recorded by the host for that turn.

## Resume or reclaim

* **Unchanged scoped base:** ordinary resume remains subject to fresh remote-head
  verification, checkout identity, author attestation and `_lease_has_clean_lineage`.
  Operator commits and unattested producing-turn commits are not silently adopted.
* **Changed scoped base, with unpublished ancestral commits:** reclaim immediately
  instead of re-pinning the retained history's verified base. This applies even
  when the new base is a descendant: an earlier merge of the old base cannot be
  treated as a merge of the new base. Preserve history in a verified recovery
  bundle, its original lease/lineage manifest, and a checkout archive (including
  Git metadata, staged, dirty, untracked and ignored files). Only then retire
  the old checkout and acquire a fresh checkout against the new scope.
* **Divergent PR history:** keep the existing divergent-history reconciliation
  path, including its preservation and redundant-patch checks.
* **Unsafe or uncertain recovery:** refuse rather than extend authority. Active
  turns/jobs, mismatched identity, remote-head races and failed preservation do
  not authorize retirement. Refusals identify the retained PR, local HEAD,
  expiry and checkout, and direct the operator to stop its owner, preserve the
  checkout, and inspect `mimir cultivate pr-lease recovery list`.

Reclamation is not attestation. An incompatible old bundle is surfaced in
`preserved_prior_work`, not automatically adopted into the fresh checkout.
Review it with `mimir cultivate pr-lease recovery list`; restore reviewed work
explicitly or rebuild the repair on the live base. Unverified exports remain
root-operator-only. The live-base binding is not relaxed.

## Retirement (`MIMIR_PR_WRITE_RETIREMENT`)

When PR writes are retired, this machinery is no longer used. No new write lease, recovery bundle, draft archive or wake is created, and pending wakes are not sent.

Before starting retired, run `mimir cultivate pr-retirement migrate` with the flag set. It refuses while a legacy writer holds the lease root. It then moves each lease, bundle (with its manifest and pending wake) and draft archive under `<lease root>/.retired/<epoch>/`:
- leases become a verified bundle plus a tar archive;
- one operator notice is logged per PR.

Clean but unpublished candidates are preserved, not adopted into Worklink orders. Rebuild that work from fresh feedback. `mimir cultivate pr-retirement list` shows the inventory without changing it.

`mimir cultivate pr-retirement rollback`, run with the flag unset, restores this path in a fresh epoch. Artifacts and leases from earlier epochs are never revived.

The retirement marker binds the lease root and `<home>/state/pr-lease-drafts` by path and by a private identity token stored in each root (`.pr-write-retirement-identity-token`). The token is 32 random bytes as hex, created no-follow and exclusively with mode 0600, and is never replaced. Startup compares tokens, not inode numbers, so a host-mount inode renumbering (virtiofs after a VM restart or container recreate) does not refuse startup. Startup refuses before any producer when:
- a root's token is missing or different (`root_recreated`);
- the token file is a symlink, not a regular file, not owned by the controller, or not mode 0600 (`root_untrusted`).

Startup never creates a token; only `migrate` does. Markers written before identity tokens record each root by path, device and inode. They follow this migration rule:
- startup and `rollback` accept such a root only while its path, device and inode still match exactly;
- otherwise they refuse with `root_unproven`. The remedy is `mimir cultivate pr-retirement migrate`;
- where the recorded identity still matches, `migrate` mints each root's token and records it in place, then proceeds as usual. A retired marker keeps its state and epoch;
- where it does not match, the root cannot be proven to be the recorded one and is never adopted in place. `migrate` treats the marker as rolled back: it preserves the whole current inventory in a fresh epoch bound by token, and records the old epoch in `previous_epochs`. Run `rollback` afterwards to restore legacy writes.

A root already recorded by token keeps its record. When `migrate` binds a root, it reuses a controller-private token already there, such as one left by an interrupted run, and mints one only where none exists.

## Wake after reclamation

Expiry and immediate base-change reclamation record a pending wake in the
home-bound recovery manifest **before** deleting the checkout. The lease reaper
drains this outbox on every sweep, including after restart when no new leases
expired. It only processes verified bundles whose source checkout is gone.

The manifest supplies a repository/PR hint, never executable content, old grants
or local-head authority. A fresh live snapshot, configured repository, own-PR
identity and live base must authorize a new scope. The scheduler queues a
PR-specific heartbeat-authority maintenance event. Failed lookup or rejected
enqueue leaves the wake pending for the next sweep; successful enqueue
acknowledges it. Delivery is at least once if the process dies between enqueue
and acknowledgement. Ordinary checkout and publication checks still apply.
