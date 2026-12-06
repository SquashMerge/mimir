# Retained attempt build outputs

Worklink retains source and recovery evidence for autopsy, but removes rebuildable
outputs after a leaf/factory run ends and during the scheduled attempt-reaper sweep.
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

Omitting `build_output_dirs` uses `[target, node_modules]` (the same default
anchors as project formatting). An empty list disables removal for that
repository. Names must be literal top-level relative names, without slashes,
`..`, or glob characters (at most 128 names). `.git`, `.factory-runtime`,
`.factory-sandboxes`, `.worklink`, `evidence`, and `checkout` are protected.
Other dot-prefixed names such as `.generated` are permitted. Only configure
directories that can be rebuilt.

## Safety and preservation

Removal requires terminal evidence (`completed`, `merged`, `closed`, `blocked`,
`failed`, or `stopped`); a published attempt waiting for CI is not terminal.
For legacy attempts without evidence, a closed issue or terminal Worklink label
can establish the outcome. An exact operator-stop marker or a quiescent,
terminal retained factory record also establishes the outcome. Unknown or corrupt
state fails closed.

The cleanup holds the factory checkout, claim, and per-issue recovery interlocks.
It skips live/resumable run states and CI checkpoints, including paths reused
by another attempt. Factory drivers must be verified dead with specialist
reaping complete. PR leases and the base repository are not attempt candidates.

Git must confirm that each selected directory is ignored, and neither HEAD nor
the checkout index may track anything beneath it. Preservation stages tracked
and non-ignored untracked files, so these outputs are **not preservation inputs**:
cleanup does not need to wait for a snapshot or consume a preservation retry.
Source, `.git`, evidence, dispatch specs, and factory runtime/sandbox anchors stay.

Symlinked directories and symlinked checkout ancestors are refused. Deletion is
fd-relative using symlink-safe `rmtree`; symlinks inside outputs are unlinked,
not followed. Worker checkouts use an authenticated executor operation with the
same pathname, owner, and inode containment checks as publication reclaim.
Git queries use controller-private metadata and never run checkout configuration
as root. Legacy controller-owned checkouts can be removed locally.

## Deployment and visibility

This adds executor protocol `worklink-executor-v29-build-outputs`: **rebuild the
executor image and restart with the controller update**. A stale executor refuses
the operation, rather than falling back to controller deletion.

`mimir worklink config-describe` reports, per configured repository:

- total retained-attempt allocated bytes;
- allocated bytes in ignored, untracked configured build-output directories;
- unavailable attempts/ownership reads, rather than silently counting them as zero.

The diagnostic is read-only; active/locked checkouts are excluded. Totals sum
per-attempt allocated usage: hardlinks are counted once within a tree, but shared
objects linked across different attempts can appear in each attempt's usage.
`worklink_build_outputs_removed` events contain
`issue_id`, `attempt`, `checkout`, `directories`, and `bytes_freed`. Freed bytes
exclude hardlinks with surviving peers outside the deleted tree.
`worklink_build_outputs_cleanup_failed` records per-attempt refusals/errors.

After deployment, the operator should compare these figures and workspace disk
use before/after the reaper tick, then verify a subsequent ended attempt retains
its source and evidence but no ignored `target/`. No live deployment or Docker
run is required for the focused acceptance tests.
