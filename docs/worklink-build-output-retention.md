# Retained attempt build outputs

Worklink retains source and recovery evidence for autopsy. It reclaims rebuildable
outputs when Worklink reconciles a leaf closure or archives a factory run, and
on reaper ticks for closures made outside Worklink or missed by immediate cleanup.
This sweep does **not** wait for `reaper_ttl_s` and does not change checkout,
preserved-ref, or factory-record retention.

Each repository in `$MIMIR_HOME/repositories.yaml` can override the output anchors:

```yaml
repositories:
  - slug: owner/repository
    root: /workspace/repository
    mode: rw
    origin: https://github.com/owner/repository.git
    base_branch: main
    build_output_dirs: [target, node_modules, custom-build]
```

Omitting `build_output_dirs` uses `[target, node_modules]`, the same default
anchors as project formatting. An empty list disables removal for that
repository. Names must be literal top-level relative names without slashes,
`..`, or glob characters (at most 128 names). `.git`, `.factory`, `.factory-runtime`,
`.factory-sandboxes`, `.worklink`, `evidence`, and `checkout` are protected.
Other dot-prefixed names such as `.generated` are permitted. Only configure
directories that can be rebuilt.

For the default Rust `target`, cleanup considers these paths relative to the
attempt's checkout (the `checkout/` child on newer attempts):

| Location | Path |
| --- | --- |
| Checkout root | `target/` |
| Factory sandbox | `.factory-sandboxes/<run>/target/` |
| Slice worktree | `.factory/worktrees/<run>/<slice>/target/` |
| Older slice worktree layout | `.factory/<run>/worktrees/<slice>/target/` |
| Sandboxed slice worktree | `.factory-sandboxes/<run>/.factory/worktrees/<run>/<slice>/target/` |
| Older sandboxed slice layout | `.factory-sandboxes/<run>/.factory/<run>/worktrees/<slice>/target/` |

The same paths apply to other configured output names, such as `node_modules`.

## Safety and preservation

Removal requires terminal evidence (`completed`, `merged`, `closed`, `blocked`,
`failed`, or `stopped`); publication alone, with CI pending, is not terminal.
A closed issue, an exact operator-stop marker, a terminal Worklink label, or
a quiescent factory record that is terminal or archived can also establish the
outcome. Unknown ownership or unreadable retirement evidence fails closed.

For published attempts, controller-recorded CI completion is sufficient. Older
local-gate publications without that observation are checked read-only at the
forge: the published head must match and every check/status must be finished.
Queued, running, missing, malformed, or unreadable checks retain the outputs.
Merged/closed PRs are terminal regardless of remaining CI. Forge reads never
resume a run or modify a PR.

Cleanup holds the factory checkout, claim, and per-issue recovery interlocks.
It skips in-progress and CI-waiting issues, open issues in review, and all
retained claims (including blocked issues). It also skips live/resumable run
states, parked factory runs, and CI checkpoints, including paths reused by
another attempt. Factory drivers must be verified dead with specialist reaping
complete. PR leases and the base repository are not attempt candidates.

Git must confirm each selected directory is ignored, and neither HEAD nor the
checkout index may track anything beneath it. Preservation selects tracked and
non-ignored untracked files, so these outputs are **not preservation inputs**:
cleanup does not need a completed snapshot or consume a preservation retry.
Source, `.git`, evidence, dispatch specs, the factory control plane and its
archives, and recovery bundles stay.

Symlinked directories and symlinked checkout ancestors are refused. Deletion is
fd-relative using symlink-safe `rmtree`; symlinks inside outputs are unlinked,
and cleanup refuses mount boundaries. Worker checkouts use an authenticated
executor operation with exact checkout paths and owner and inode checks.
Git queries use controller-private metadata, never worker Git configuration.
Linked worktrees are checked against their own HEAD and index. Unsupported or
unreadable Git metadata fails closed.

## Deployment and visibility

Slice cleanup requires a matching executor that supports build-output cleanup
(introduced in `worklink-executor-v34-factory-build-outputs`): **rebuild the
executor image and restart with the controller update**. A stale executor refuses
the operation, rather than falling back to controller deletion.

Set a workspace free-space floor in `$MIMIR_HOME/worklink.yaml`, for example:

```yaml
defaults:
  workspace_min_free_gib: 200
```

At the start of each reaper tick, Worklink checks available space on the
checkout volumes. Below the floor it writes `worklink_workspace_disk_pressure`
and alerts the configured operator channel (`MIMIR_OPERATOR_ALERT_CHANNEL`).
The default `0` disables disk alerts. The sweep runs on every reaper tick
regardless of free space, using the same terminal-state rules.

`mimir worklink config-describe` reports per configured repository:

- total allocated bytes in recognized ended retained attempts;
- allocated bytes in ignored, untracked configured build-output directories;
- unavailable ownership or checkout reads, rather than silently treating errors as zero.

The diagnostic is read-only; active, resumable, locked, and unknown-outcome
checkouts are excluded. Totals count hardlinks once within an attempt tree;
objects shared across different attempts can appear in each attempt's usage.
`worklink_build_outputs_removed` events contain `issue_id`, `attempt`, `checkout`,
`directories`, and `bytes_freed`. Freed bytes exclude hardlinks whose peers survive
outside the deleted outputs. Refusals/errors are recorded as
`worklink_build_outputs_cleanup_failed`.

After deployment, compare these figures and workspace disk use before/after a
reaper tick, then verify a subsequent ended attempt retains source and evidence
but no ignored `target/`. Live deployment and Docker runs are operator checks,
not local builder tests.
