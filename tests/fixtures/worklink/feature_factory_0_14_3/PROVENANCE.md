# Retained factory runs across 0.14.3 → 0.15.0

The [0.15.0 release notes](https://github.com/jasoncarreira/feature-factory/blob/prime-agent-feature-factory-v0.15.0/CHANGELOG.md#0150)
identify the repair journal as the breaking run-state case: finish or discard
such a run on 0.14.3. The notes preserve the other commands, decisions and exact
strings. The two npm tarballs have byte-identical `state/schema.js`,
`core/contracts.js`, `state/session-lock.js` and `bin/snapshot.js`.

`resume.json` records three offline runs staged and parked with the published
0.14.3 CLI: pending Story, pending Brief, and a seeded slice awaiting dispatch.
Each `manifest` is its `run.json` and each `status` is its `status --json` after the
original owner published a snapshot and released the lock. With those same
sandboxes, the 0.15.0 CLI gave identical parked status, including `next` and the
snapshot. Worklink's adapter parsed status, acquired a fresh lock, and
resumed the run. The 0.15.0 `decide` recorded the decision while still parked,
invalidated the old snapshot, and a new `snapshot` made it current again.
Resume kept the decision, next action and historical park result, and refreshed
the staged workflow to 0.15.0. The fixture normalizes the scratch repository
prefix to `/fixture/repo`. No provider or publishing command ran.

To reproduce with Node 22+ and Cultivate installed, use a writable scratch
directory:

```sh
npm install --prefix "$SCRATCH/old" --no-audit --no-fund feature-factory@0.14.3
npm install --prefix "$SCRATCH/new" --legacy-peer-deps --no-audit --no-fund feature-factory@0.15.0 opencode2-feature-factory@0.15.0
uv run --no-sync python tests/fixtures/worklink/feature_factory_0_14_3/capture.py \
  "$SCRATCH/old/node_modules/feature-factory/bin/factory.js" \
  "$SCRATCH/new/node_modules/feature-factory/bin/factory.js" "$SCRATCH"
```
