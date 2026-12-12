# Feature-factory 0.15.1 retained runs and Step 5 (2026-12-11–12)

The [0.15.1 release notes](https://github.com/jasoncarreira/feature-factory/blob/4774493b21d01770be93ea42aa959d0d586e2703/CHANGELOG.md#0151)
move integration verification from merge to Step 5 and declare no
breaking manifest change. In [`resume.json`](resume.json) each run was
initialized, parked and snapshotted by the published 0.15.0 CLI. The installed
0.15.1 CLI and Worklink's real backend parsed the same status, claimed a fresh
lock, wrote a `decide` artifact, refreshed the snapshot, and resumed with the
same gates, slices, and next action. The resumed run staged the 0.15.1 workflow.
The captures cover story, brief and a seeded slice stage.

[`step5.json`](step5.json) comes from four runs of the published 0.15.1 CLI.
The script asserts that slice observation, the last merge and a merge replay
have not invoked the configured verify. Step 5 appends exactly one marker
and binds the verify to a head that includes an extra acceptance commit.
A green verify reaches Gate 3 and records a synthetic PR URL locally; exit
1 qualifies a remediation slice. A synthetic CI outage (exit 75) and an
actual verify timeout (null exit with a captured log) both refuse observation
as unavailable and cannot open a remediation slice. No forge call or full
suite runs. Scratch paths are normalized in these projections.

The `upgrade_pre_pr` case parks a 0.15.0 run with Gate 3 pending after its
merge-time verify and targeted tests passed. The 0.15.1 CLI resumes the same
run after `decide`; approval refuses the old observation. Re-observing Step 5
on the same head adds `repository_verify` and enables approval and PR recording.

```sh
npm install --prefix "$SCRATCH/old" --legacy-peer-deps --no-audit --no-fund --prefer-online feature-factory@0.15.0 opencode2-feature-factory@0.15.0
npm install --prefix "$SCRATCH/new" --legacy-peer-deps --no-audit --no-fund --prefer-online feature-factory@0.15.1 opencode2-feature-factory@0.15.1
uv run --no-sync python tests/fixtures/worklink/feature_factory_0_15_1/capture.py "$SCRATCH/old/node_modules/feature-factory/bin/factory.js" "$SCRATCH/new/node_modules/feature-factory/bin/factory.js" "$SCRATCH"
```
