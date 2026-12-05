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
