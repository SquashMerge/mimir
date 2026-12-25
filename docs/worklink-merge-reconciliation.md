# Worklink merge reconciliation

> **Prerequisite:** Merge reconciliation is part of the optional **Cultivate**
> plugin (`MIMIR_PLUGINS=cultivate`). See
> [Code-building pipeline](code-building-pipeline.md).

Worklink's scheduled reaper sweep recovers stale leaf claims, cleans terminal
build outputs, and closes Chainlink leaves whose pull requests have merged. On a
Cultivate home with `worklink.yaml`, it runs every **30 minutes by default**
(`MIMIR_WORKLINK_REAPER_CRON`, default `*/30 * * * *`; set to another cron
expression to override, or empty to disable). Homes without `worklink.yaml` do
not register it. Reconciliation does not depend on webhooks: every sweep reads
live Chainlink and GitHub state plus any unfinished durable intent.

## Qualification

Association and merge qualification are grounded in **controller publication
evidence** under `<MIMIR_HOME>/state/worklink/evidence/<issue>-<attempt>.json`
— the PR body is display-only and never vetoes or establishes a merge
association on its own:

- **Repository identity:** the home must declare `repositories.yaml`, select
  that repository in `worklink.yaml` with `mode: rw`, and point `WORKLINK_REPO`
  (or `worklink_base`) at the exact configured Git root. Local Git top-level,
  origin, PR URL/number, and PR base repository must all match. A qualifying
  merged PR into any branch of the declared repository completes its leaf.
- **Ordinary leaves (`worklink:review`):** an open non-epic leaf carrying
  `worklink:review` (and no competing lifecycle labels) qualifies when its
  latest active evidence records `status: "completed"`, a canonical `pr_url`,
  and `review_ready` not `false`, and GitHub reports the PR `merged: true` with
  a valid `merged_at` timestamp and `merge_commit_sha`.
- **CI-gated handoffs (`gate_mode: "ci"`):** an open non-epic leaf carrying
  `worklink:blocked` or `worklink:in-progress` (and not `worklink:ready`) can
  also qualify when the merged PR matches the recorded CI handoff PR URL and
  exact published `head_sha` (or any valid head SHA after a terminal CI yield
  released the PR for remediation).
- **Epics (`worklink:epic`):** epics do not auto-close as leaves, but when an
  epic has completed merged-PR evidence, an `External:` tracker reference in its
  description, and `tracker.close_on_merge` enabled in `worklink.yaml`,
  reconciliation queues an external tracker closure request (`_request_epic_closure`).
- **Closed-unmerged PRs:** active completed evidence is archived to
  `.json.closed-unmerged` only when the association is unique and the file's
  SHA-256 digest is unchanged.

## Durable action and recovery

Local closers serialize on `state/worklink/merge-closure.lock` and record intent
and refusals under the `merge_reconciliations` namespace of
`state/pollers/worklink-ready-queue/dispatch_failures.json`. Every external
mutation writes a durable start record first:

1. Post one deterministic audit comment naming the PR URL, merge timestamp,
   merge commit, completion base, and intent key.
2. Read a fresh issue snapshot confirming that exact marker is present, then
   submit the Chainlink close.
3. Verify the issue is closed before removing `worklink:review`, and verify
   label removal before recording a finalized tombstone (preventing repeated
   sweeps from re-closing an operator-reopened issue).

Uncertain states never retry blindly: an absent audit marker after submission is
not reposted automatically, and an open or unreadable issue after close
submission is not re-closed automatically. In Python API usage,
`reconcile_merged_leaves(..., dry_run=True)` inspects without taking locks or
writing tracker, ledger, receipt, or archive state (`dry_run` is a Python API
parameter, not a `mimir worklink` CLI flag).

## Human reconciliation

Every refusal and uncertain outcome writes a durable notice. The default
Cultivate `chainlink-orchestrator` poller (`worklink-ready-queue`) delivers
these notices before reading Worklink queues so a tracker outage does not hide
refusals; notices explicitly request human inspection and prohibit automatic
close, audit repost, or intent reset. Receipts stay on disk until the ledger
durably records delivery, and tombstones deduplicate future sweeps. Without the
poller, inspect `dispatch_failures.json` directly; a malformed or unflushable
ledger halts mutation and receipt pruning until repaired.
