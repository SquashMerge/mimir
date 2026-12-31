# WORKLINK — Chainlink worker orchestration (chainlink #380)

Mimir-native, toolchain-agnostic orchestration for durable work
decomposition and execution. Chainlink is the coordination surface and
source of truth; mimir plans; pluggable coding/maintenance CLIs build;
deterministic machinery connects them.

Worklink's executor, backends and factory integration are supplied by the
optional `mimir-cultivate` package (`mimir_cultivate.worklink`), installed from
the in-repo `plugins/cultivate` workspace member at the same commit as core.
Install it (`uv sync --all-packages`, or `--build-arg MIMIR_PLUGIN_SELECTION=cultivate`
and `--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` at image build) and select `cultivate` in `MIMIR_PLUGINS` to enable coding; core-only Mimir does not
load this provider or expose Worklink commands and tools. Historical rollout
notes below describe the original architecture, not the current package boundary.

## OpenCode 2 daemon operation

The image pins OpenCode **2.5.1** (published 2026-12-09). Keep operator-maintained
Dockerfiles in step with the pins in `plugins/cultivate/mimir_cultivate/docker/base.sh`,
including the mimirbot Dockerfile mirror. Rebuild and recreate the container;
an in-container npm update is not a persistent deployment upgrade. Preserve the
daemon volume. The managed factory pair is **0.15.1**. The generated daemon config
loads both the factory and OTel as exact npm package pins. Both also register
with an explicit deny-all `plugin.use` policy and exact package-name exceptions
in the headless compatibility probe. Git and URL plugins need exact sources
under the stricter policy. See `tests/fixtures/worklink/opencode_2_5_1/PROVENANCE.md`
for the registration, API and 2.4.4–2.5.1 release review.

The generated config also loads the installed `worklink.job-wait-shell` plugin
from a local `file:` URL. Its native shell hook passes OpenCode's resolved
foreground timeout and deadline to `worklink-job wait`. Commands in the same
shell call share that deadline. Each wait leaves time for the reply; if the
reserve is all that remains, it reports the current state and advises waiting
in a fresh shell call. A queued wait can last up to ten minutes and wakes when
the job starts or is refused. Waits for already-running jobs, or in shells
without a positive native timeout, are capped at 60 seconds. The image identity
check verifies deadline propagation through OpenCode's real shell.

The generated config declares no MCP servers and disables project config
discovery. There is no managed remote MCP connection for OpenCode to pool, so
it sets no `pool` field. If an operator provisions a stateful remote MCP server
for this daemon, set `pool: false` on that server to retain per-directory
connections with the 2026-07-28 protocol.

The headless image installs the factory pair separately with
`--legacy-peer-deps`, excluding its optional TUI's unbounded peer graph.
CLI and telemetry installation retain normal npm dependency resolution.
Operator-maintained Dockerfiles should mirror this install split as well as
the version pins. This does not configure or validate an interactive factory TUI.

Every five seconds the supervisor samples Linux `/proc` for defunct direct
children of worklink-owned `opencode` and `opencode-pty` binaries. Health exposes
`zombie_count` (total, or null if inspection is unavailable) and `zombie_parents`
(count, parent PID and binary basename); `mimir worklink status` displays both,
even without an active run. The supervisor emits structured
`worklink_daemon_zombies` JSON to the s6 service/container log when a parent's
count reaches 100, once per upward crossing. Dropping below 100 re-arms it;
an unavailable sample does not. PID reuse is distinguished by process start time.
This advisory signal never changes readiness, sends signals or reaps processes.
After redeploy, operators should verify that the pty count stays near zero over
a day of activity on trellisbot and mimirbot; builders do not validate deployment.

OpenCode 2.3.0 combines agent permissions then session permissions and uses the
last matching rule, with final deny before persisted project grants. An agent's
own `permissions` replace the host default list, rather than inheriting its broad
allow baseline. Since 0.14.1, the factory explicitly supplies that baseline before its own
narrower denies. Native source excerpts and a credential-free registration probe
are retained in `tests/fixtures/worklink/opencode_2_3_0/PROVENANCE.md`.

Current OpenCode execution uses `OpenCodeDaemonComputeBackend` and
`opencode_daemon` handles identified by `ses_...`, not per-build OpenCode PIDs.
The `local_subprocess` configuration name and autonomous opt-in remain for
compatibility; process-specific historical architecture notes below do not
describe daemon-session lifecycle. Each invocation creates one exclusive session,
sets a closed shell environment and submits one input. Reconnection observes the
same durable history/inbox without replaying admission. State comes from the
message history: the admitted input's `user` message starts the run and the
`idle` message after it gives the outcome. OpenCode 2.5.1's queued-input log probe
serves only a sequence watermark, consistent with the historical 2.2.7 live-provider
capture, so log events never decide state. A connected stream,
an idle before the input, an HTTP acknowledgment or a model turn alone is not
completion. Epic status remains
authoritative through node factory.js, with lock session equal to OpenCode
session ID. Evidence records `opencode_session_id` (null before session creation).
After an uncertain first send, the factory runner polls the owned session even
if the create helper timed out or exited during dispatch. A first-prompt HTTP
error on a leaf follows the same observation rule. Worklink waits 180 seconds
from dispatch before treating it as missing. Successful daemon reads must show
an unchanged log watermark, empty inbox and history, and no descendants, forms,
shells or jobs. Worklink removes that empty session before releasing the claim
as `session_not_admitted`, which credits the attempt within the existing retry
allowance. A prompt found in the inbox or history is supervised in the same session.
Removing the session is the fence: a prompt that arrives after the last read is
lost with it, and the work starts again in a new session. If a read or the removal
fails, the next poll repeats the whole check. A failure that lasts until 360
seconds after dispatch is reported. An epic usually reaches its startup deadline
(300 seconds by default) first; it then keeps its session and claim, because
nothing was proven, and the attempt counts.
Unverified cancellation retains checkout/controller state; it never kills or
vacuums the shared daemon. Historical active V1 handles must be safely parked
and recovered by an operator into a fresh session, never guessed PID resumption.

Worklink treats a leaf or epic's initial dispatch as never started only if it
is still `uncertain` or `dispatching` under the attempt lock, has no input ID,
no baseline messages and no operator resume, and at least 180 seconds have passed
since the persisted dispatch time (first cancellation if that time is missing).
Cancellation verifies job closure and, after the grace period, interrupts the
session before checking for an empty inbox and history, an unchanged log
watermark, and no child sessions or running shells. It rechecks the inbox and
history after the shell read so a prompt that landed during the read is adopted.
Release repeats cancellation, deletes the verified empty session in OpenCode to
refuse late prompts, and checks for running shells again before retiring the
attempt record. OpenCode has no conditional session deletion. Worklink is giving
up the order: if its prompt arrives after the final check but before deletion,
the prompt is deleted with the session and deletion stops any work it started.

On retry, only an explicit session 404 for such a record after grace can
replace the interrupt and history checks; the log watermark must still match
the baseline, and shell, job, and recorded process checks still apply.
Failed deletion or inconclusive checks keep the record. `--confirm-quiescent`
cannot override this requirement for daemon evidence. An `uncertain` record
with baseline messages may be released after grace once cancellation is
verified, without deleting its session. Newly created sessions currently have
no baseline messages.

Activation is runtime-selected trusted Cultivate **and** the root-owned image
marker `/opt/cultivate-docker/opencode-enabled` set to `1`. Unselected/core and
marker-0 images bypass daemon/login requirements; invalid markers or enabled
missing binaries fail closed. One independent s6 `worklink-opencode` longrun
executes plain `opencode serve --hostname 127.0.0.1 --port 4096` as worklink.
Root preparation clean-execs through s6-setuidgid with a closed environment;
the worklink supervisor never inherits the privileged interpreter's memory.
The daemon is independent of native login and Mimir/plugin-ready markers.
Root Mimir, both scaffold wrapper writers and both final workload templates
gate enabled workloads, leaving the daemon available when login is missing.

Setup seeds the daemon automatically from the agent's Codex device login, through
the authenticated credential API. The mimir controller reconciles both ways before
builds and epic launches and every 15 minutes; see [credentials](../credentials.md#type-c--oauth-refresh-flows)
for locking, preservation and the single-refresher contract (`expires: 0` disables
daemon refresh; codex-plus proactively refreshes within 20 minutes of JWT expiry). No separate
daemon login is required. Daemon state lives in private worklink-owned directories
under `/var/lib/mimir-worklink/daemon`, persisted in the `worklink-daemon` volume.
Keep that volume during recreation. Native DB migrations belong to OpenCode.
Read-only local health accepts `locally_unexpired` or `refreshable_unverified`,
warning for the latter; it does not prove provider validity or subscription.

Daemon credentials are only the generated private API password, normalized equal
bot `GH_TOKEN`/`GITHUB_TOKEN` and optional canonical publishing identity. Both token
aliases may be absent for native login; conflicting nonempty aliases refuse.
Epic admission still requires original agent GITHUB_TOKEN and env-only identity.
Builds intentionally share worklink uid and can read daemon API/native login/bot
credentials. Compose.env, MIMIR_HOME, `/home/mimir`, agent Codex, model/Saga,
tracker/alert/API secrets and OTLP headers remain mimir-private. This is an OS
boundary from mimir, not isolation between same-uid builds.

Apply changed credentials/identity/telemetry using the project's normal env and
interpolation options with `docker compose up -d --force-recreate <actual-agent-service>`.
Host env_file edits alone are not watched. Compose/s6 restart retains the current
container environment; daemon restart snapshots that already-effective input.
Agent/launch-snapshot mismatch reports sanitized `bot_token_stale`. Installed-bit
changes require rebuild+recreate. Setup `--no-start` writes configuration and
instructions/builds/provisions but starts/probes neither daemon nor workload.

The pinned OTEL plugin uses inline options only. Tracing off disables it. Any
sensitive OTLP carrier or credential-bearing endpoint disables it with
`disabled_sensitive_otlp` and a setup/health explanation. Headers never enter
daemon config/env, build env, transcripts or evidence. With tracing on and no
sensitive input, capture-off uses `logsEnabled:false`,
`disabledTraces:[session,llm,tool]`, `disabledMetrics:[]`,
`capturePromptInLogs:false` and `captureModelContext:false`: metrics only.
Capture-on enables logs/all traces and both content flags. Endpoint protocol is
`http/protobuf`; `service.name` derives from MIMIR_OTEL_SERVICE_NAME plus identity
(stable `worklink` if absent). Local daemon stderr is local container logging,
not exported build evidence. Agent Python telemetry remains unchanged.

Status: **Live and autonomous** (as of 2026-07-08; the original #380 slices
have all shipped, and the #832 substrate cleanup has retired the
`docker-sibling` broker and `ecs-runtask` compute paths). The production model
is **per-leaf execution**: Worklink claims a `worklink:ready` leaf, builds it
in an attempt branch via the sole coding backend, opencode (#830), observes
evidence, and opens one PR per leaf. **Integrated-epic mode
was removed (#830)** — the in-mimir distributed epic runner (decompose →
per-slice review → one integration branch → one draft PR) is gone. Epics are
now built by the external **opencode feature-factory**; `worklink:epic`
remains only as a marker the poller EXCLUDES from leaf dispatch (reserved for
the feature-factory), never a run path in mimir.

The **planner/decomposer contract** (the leaf template in §2.5) is enforced: a
leaf missing the required sections is auto-demoted to `worklink:blocked` with a
`WORKLINK_BLOCKED` reason before dispatch (re-plan → re-add `worklink:ready`).
Execution uses self-contained per-leaf attempt checkouts via the configured
compute backend (§5). Poller-dispatched OpenCode builds run as the distinct
`worklink` uid in the existing `/workspace/.worklink` checkout. The checkout is
group-writable and setgid, but there is deliberately no per-run pathname barrier:
this protects the source repository checkout from build writes, not one build
from another. It is also **not credential isolation** because the deployment's
virtiofs home mount ignores guest ownership; that separate prerequisite is
tracked in #1435. **The only Worklink compute substrate is
`local_subprocess`** (chainlink
#832 — `docker_sibling` and `ecs_runtask` were retired); autonomous dispatch
needs `defaults.allow_autonomous_local_subprocess: true` in `worklink.yaml` to
opt into the unsandboxed blast radius. The current mimirbot deployment runs
the local substrate with the opencode backend by operator config. A failed
attempt is retried up to the configured retry count and then marks the leaf
blocked. A leaf PR is never auto-merged into base — operator/reviewer approval
of each PR remains the merge boundary. The slice markers below are historical
rollout notes — the poller, the `worklink_run` tool path, and the leaf
template contract are all live now. Owner issue: chainlink #380; leaf issues
are subissues of #380.

## Operator quickstart (TL;DR)

You normally don't run anything by hand. You **file a leaf** that satisfies the
strict leaf template (§2.5) and label it `worklink:ready`; the poller claims it,
builds it via the coding backend, and opens one PR for you to review and merge.
For a whole feature/epic, use the external **opencode feature-factory** rather
than filing a `worklink:epic` in mimir (the in-mimir epic runner was removed,
#830). Everything below this section is the design/internals.

### Repair validation: declare builder-equivalent suites

GitHub poller PR review/CI repair turns get **exactly the declared `repo_test`
suites** in `$MIMIR_HOME/repositories.yaml` (plus the legacy `test_command`
default). They do not inherit a builder's `worklink.yaml` `bash_allowlist` or
get a general shell. To give repairs the verify lanes and CI dependency setup
that builders can run, the operator must declare those suites explicitly.
The `repo_test` tool description and remediation context list their names.
A review asking for `./tools/verify --lane checks` maps to `suite="checks"`;
lint maps to `suite="lint"`. An undeclared lane produces
`test_suite_unavailable`, naming the lane that could not run. For ordinary PR
remediation, publish the committed repair if every configured run passed and
the publication guards hold. The PR comment records the new head, local passes,
and lanes not run locally (no suite). Hosted CI supplies evidence for those
lanes before review readiness.

For example, a Rust repository whose schema tests invoke Node/ajv needs its
CI install in both the focused suite and the checks lane:

```yaml
repositories:
  - slug: squashmerge/trellis
    root: /workspace/trellis
    mode: rw
    origin: https://github.com/squashmerge/trellis.git
    base_branch: main
    test_command: ./tools/verify
    test_suites:
      - name: focused
        selector_suffixes: [".rs"]
        setup:
          - name: node-dependencies
            command: npm ci --prefix tests/mcp --ignore-scripts
        legs:
          - name: nextest
            command: cargo nextest run --locked
      - name: checks
        setup:
          - name: node-dependencies
            command: npm ci --prefix tests/mcp --ignore-scripts
        command: ./tools/verify --lane checks
      - name: lint
        command: ./tools/verify --lane lint
        timeout_s: 5400
```

This is the trellis two-leg stopgap (npm install, then checks) expressed with
selector-free setup, also fixing the selector-driven focused case. After release,
the operator moves `npm ci` out of the checks legs into `checks.setup` and adds
it to `focused.setup`; this is deployment configuration, not a trellis code change.
Repairs can then run `repo_test(..., suite="focused",
selectors=("src/lib.rs::mcp::catalog::test_name",))`, with the full Rust test
path from CI, and `repo_test(..., suite="checks")` / `suite="lint"` without
selectors. The default stays reserved for `test_command`; focused selectors
still map to package-qualified nextest filters.

With Rust setup's `--sccache`, the focused cargo leg above automatically inherits
deployment `RUSTC_WRAPPER` and `SCCACHE_DIR`; no per-leg cache env is needed.
The same applies to Rust setup steps. Classification is per step: either the
command is `cargo …` (absolute cargo paths included), or its declared `env`
contains `CARGO_HOME` or `RUSTUP_HOME`. For a Rust verify wrapper such as the
checks/lint lanes, use a named leg with e.g.
`env: {CARGO_HOME: /opt/rust/cargo, RUSTUP_HOME: /opt/rust/rustup}` to identify
the toolchain. Node-only setup remains unchanged. Explicit leg values win; inherited
defaults come only from deployment env and the wrapper must be setup's executable
`/usr/local/bin/sccache`, never a repository-controlled path. The wrapper uses
the persistent cache for its effective UID; each snapshot keeps its own target
directory. If a leg reports `cache: fallback`, inspect `cache_cause`. If a
focused run reports `test_timeout` in the compile phase before tests start,
read the sccache status in `hint` and re-run the same focused test: completed
compilations warm the persistent cache when active.
Do not classify this as a failed test or publish before scoped tests pass.

`setup` is optional (omitting it preserves existing behavior), with zero to four
entries using the leg `name`, `command`, and optional `env` format. Names are
unique within setup. Commands are shell-free argv, resolved like test legs;
environment overrides use the same allowlist and value validation as legs.
Setup cannot declare `default_paths` and never receives selectors or any leg's
fallback paths. Each step runs once, in order before all test legs, in one shared
runner-owned execution tree copied once from the issued disposable snapshot,
under the same lease policy. Installs and build outputs (including `node_modules`
and `target/`) persist across every leg of that call; separate calls never share
the tree. The issued snapshot stays controller-owned and is never populated from
runner writes. HOME, caches, identities, output capture and timeouts remain
per-leg. Closing the issued checkout removes its execution tree after worker
retirement, including on failure or cancellation. An executor startup/periodic
sweep reclaims interrupted calls only after controller and launch leases are
released. This requires the matching v30 executor image; rebuild/restart the
executor when upgrading. Each setup step has its own
1800-second bound; test legs share their suite's `timeout_s` (default 1800,
integer range 60–10800). Lease waiting and kill grace add on top as before.
Focused Rust selector runs retain their lease exemption, including setup.
A nonzero exit, timeout or output overflow stops setup and all remaining work:
`test_setup_failed` carries the failed command, exit code and bounded output,
never a test pass or full-suite evidence. No network permissions are added.

An operator may set `ci_gated: true` on a suite only after verifying hosted CI
covers the same lane and operator policy permits CI as the gate. `repo_test`
lists that coverage per suite and labels the local run advisory; an omitted or
false flag declares no parity. This trusted inventory setting is not a test
pass or publication authorization. A lane timeout reports `timeout_phase` and
the configured limit and recommends raising `timeout_s` or relying on hosted
CI only if operator guidance allows. See
[Repository Test Suites](../configuration.md#repository-test-suites) for the
configuration and trust implications.

### 0. Epics: use the opencode feature-factory (chainlink #833)

The in-mimir integrated-epic runner — brief → `work-decomposer` → `decompose-reviewer`
→ per-slice adversarial review → serial `--no-ff` integration branch →
`integration-validator` → one final draft PR — **was removed in #830** after the
epic #783 arc concluded (every failure was distribution tax in that layer).

Epics are built by `feature-factory@0.15.1` through the lockstep
`opencode2-feature-factory@0.15.1` adapter. OpenCode's `/feature` workflow owns
factory transitions. Worklink owns the outer Chainlink claim, isolated attempt
checkout, OpenCode process, restart record, status observation, repository tests,
and final PR identity verification.

Slice builders run targeted slice tests; by default the full repository
verification runs once per attempt in the factory's `observe` step, shared
rather than duplicated when both name the same shell-free executable command.

The factory accepts optional `.factory.json` keys `verify_unavailable_exit`
(integer 1–255, classified as unavailable rather than failed) and `verify_scope`
(`"slice"` by default, or `"integration"` for Step 5). Under integration scope,
the configured verify runs once at Step 5 on the integration head, after all
slices are merged. Merges, merge replays and base syncs do not run it. Step 5
runs targeted acceptance tests and records the configured verify separately
as `repository_verify`. A clean, completed failure can open a remediation slice.
An unavailable result (exit 75 for Mimir CI, or an execution with no exit
status) pauses the run without a local full-suite fallback. Gate 3, factory PR
recording and Worklink completion require a passing verify bound to the head's
committed `.factory.json` command and recorded integration worktree. Worklink's
independent final repository gate still runs after that check passes.

Factory publication has three commit upload paths:

| Upload | Owner and check |
| --- | --- |
| Qualification branch (`refs/heads/qualify/factory-<sha>`) | `scripts/ci_verify.sh` scans the exact commit before pushing it. It runs the shared scanner from the checkout with the Python environment created by `.factory.json` bootstrap. A match or unreadable local history is a verification failure (exit 1), eligible for repair. A push destination that cannot be read, or a scan that runs out of time, is an outage (exit 75). |
| Feature branch after a failed run with merged slices | Worklink's `_preserve_failed_factory_run` checks the exact commit before pushing. On a refusal the sandbox and its local commits are retained; the operator notice says where to find them. |
| Final PR feature branch (Step 6) | The external feature-factory pushes the recorded feature ref before `gh pr create` or a configured publishing command. This package-owned push has no independent Worklink secret check. The default PR creation uses the branch already pushed; an overridden publishing command can have additional effects. |

The first two paths use the push destination's advertised commits for the scan
boundary, rather than the sandbox's local `origin` or cached tracking refs. A
tip unavailable locally cannot exclude history, so qualification first
fetches branches that moved since the checkout was made. It writes no refs.
Preservation doesn't fetch: it can then check more history, and at worst keeps
the branch local.
A value may stay at a path where one of the commit's own parents already has it,
and a merge may carry it to another path. Refusal diagnostics omit
matched values, unsafe file names and commit text. Qualification branch cleanup
only deletes a ref; local attempt snapshots and Step 7's fetch into the
operator checkout do not upload commits to the forge.

For the rc30 deploy, update the operator Dockerfile mirror's `MIMIR_FACTORY_VERSION`
and `@opencode/cli` pins and park retained runs with a published snapshot. A run
parked on 0.15.0 keeps its gates, slices, lock and decision semantics on 0.15.1.
`factory resume` replaces the staged workflow with the installed version. If an
integration-scope run reached Gate 3 on 0.15.0 without Step 5 `repository_verify`,
refresh the Step 5 observation and Gate 3 before publication. After redeploy,
check `daemon_state=ready`, `daemon_version=2.5.1`, and the installed factory
`package.json` at 0.15.1.

Remove any retired `story-reader` profile from the deployment's `worklink.yaml`. The
[upstream release notes](https://github.com/jasoncarreira/feature-factory/blob/prime-agent-feature-factory-v0.15.0/CHANGELOG.md#0150)
identify `artifacts/post-merge-repairs.md` as the exception: the journal and
`factory reverify-repair` were retired. Worklink refuses recovery of a run
with that journal. Finish or discard the run on 0.14.3 first, using the prior
lockstep factory/adapter installation if already upgraded.

Local factory attempts use
`/workspace/.worklink/<repo>/<issue>-<attempt>/checkout` (#1618). The enclosing
attempt is controller-owned, initially `2700`; the privileged executor transfers
the private inner tree to `worklink:worklink` before spawning, then opens the
controller-owned boundary to group traversal (`2750`, never worker-writable).
The clone uses no hardlinks to the base. Factory Git needs no `safe.directory`
exception. Leaf checkout ownership is unchanged.

The worker-owned checkout, nested factory sandbox, and runtime session database
persist across recovery. Relaunch validates ownership without a privileged
recursive walk; retained Git checks and factory control commands run as the
worker without refreshing runtime auth. Pruning remains a controller operation
using group access: retained factory records prevent TTL pruning, and a deletion
denied by worker file modes is not reported as successful. Previously exposed
flat factory checkouts are refused for recovery and retained for offline
migration; they are never recursively chowned by root. Deploy controller and
executor together by rebuilding the executor image before enabling this layout.

- **Poller routing** (default on via `MIMIR_FACTORY_EPICS_ENABLED`):
  unless explicitly disabled, the ready-queue poller dispatches `worklink:epic` issues
  (those with both `worklink:ready` and `worklink:epic` labels) via
  `mimir worklink run-epic` instead of `mimir worklink run`, and the adapter
  starts or resumes the opencode feature-factory in the target repo. Only explicit
  `0`/`false`/`no`/`off` (case-insensitive) disables routing. Setup exposes
  `--factory-epics` (default) / `--no-factory-epics`, persists the choice in the
  manifest and preserves it on rerun; older manifests without a choice enable it.
  Disabled epics stay excluded from leaf dispatch and raise an operator notice
  naming ready, actionable, unlocked, unblocked epic IDs, deduped after delivery
  for the same set. Leaf caps and backoff are unchanged.
- **Launch**: The daemon receives command `feature` with exactly
  `--autonomous --max-retries 5 chainlink-<id>` in the verified epic sandbox.
  Cancellation through `mimir worklink stop` verifies owned inbox/execution
  quiescence; feature-factory has no cancel transition. The shared daemon is
  never terminated or vacuumed for a run.
- **Retry and staging**: `MIMIR_FACTORY_MAX_RETRIES` defaults to `5`, accepts
  exactly ASCII `[0-9]+` in range `1..9007199254740991`, and falls back to `5`
  for absent or invalid values. feature-factory stages the workflow inside
  the run directory; exact token `--auto` is never passed. Worklink's base
  selects the checkout start point and PR target; it is not factory `--base`,
  which is never passed.
- **First-dispatch identity**: Before initialization, Worklink requires nonblank
  effective checkout `git config --get user.name` and `git config --get user.email`.
  Only trusted captured Git settings enter the session environment.
- **Publication credential**: Worklink requires canonical
  `MIMIR_FACTORY_PUBLISHING_IDENTITY`. A legacy `.factory.json.publishing_identity`
  key refuses admission even with a valid environment identity; removal requires
  a reviewed repository edit. There is no repository fallback. For GitHub
  publication Worklink verifies the credential this process is already bound to,
  `GITHUB_TOKEN`, rather than selecting among candidates: `GH_TOKEN` is a
  child-only alias for `gh`, and verifying a second credential in a process that
  already verified one is refused by the forge identity memo before `/user` is
  ever reached. That token's owner is compared against the selected identity
  before dispatch, then both child aliases are normalized to it. `GH_TOKEN` and
  `GITHUB_TOKEN` set to different values fail dispatch as an operator ambiguity
  rather than one being preferred, and a missing `GITHUB_TOKEN` fails naming that
  variable - in both cases without disclosing values.
- **Controls**: Every control is `node <absolute feature-factory/bin/factory.js>`.
  Worklink admits the launcher only after package/adapter 0.15.1 verification and
  all 16 nonmutating structural command probes. Status is read with `status
  <run-id> --repo <sandbox> --json`; resume uses the retained session, while
  heartbeat uses the newly claimed session after recovery; lock actions use
  `lock <run-id> <claim|steal|release> --session <session> --repo <sandbox>`.
- **Status contract**: Factory status responses are bounded whole JSON payloads
  with required, typed known fields; additive top-level fields are ignored.
  `issue_key`, `pr_base`, `lock_session`, and `pr_url` are string-or-null;
  `park_snapshot` is string-or-null and may be absent in an older status, while
  `validator` and `terminal_result` are object-or-null. Binding a status to a
  Worklink record uses the run ID as identity; the issue key is optional display enrichment. A null PR base is
  allowed during recovery and ordinary running, parked, blocked, or partial
  observation, but a populated base must always match the record. Completed
  publication verification requires a non-null matching PR base before evidence
  collection or GitHub API calls.
- **State**: Worklink records live under
  `<MIMIR_HOME>/state/worklink/factory-runs/<numeric-run-id>.json`. They preserve
  the exact launcher, sandbox, session, process handle, strict latest status,
  observation time, and controller phase. Old repository `run.json` files are
  not read as Worklink authority. Cost is unknown and no cost schema is exposed.
- **Autonomy** (separate, hard opt-in): autonomous dispatch is gated by the
  capability-based `autonomous_compute_allowed` policy. The factory runs as a
  local subprocess (shared filesystem, no network isolation), so an
  autonomously-dispatched epic is *refused* unless the deployment sets, in
  `<MIMIR_HOME>/worklink.yaml`:

  ```yaml
  defaults:
    allow_autonomous_local_subprocess: true
  ```

  This knob is fail-closed — only `true` / `1` / `yes` / `on` enable it; a typo
  or unrecognized value stays OFF. The operator CLI `mimir worklink run-epic
  <id>`, invoked by hand, is unaffected (it never hits this gate). So an
  **autonomous** factory epic needs routing enabled (the default unless
  `MIMIR_FACTORY_EPICS_ENABLED` explicitly disables it) and
  `defaults.allow_autonomous_local_subprocess: true` (run-epic accepts the
  local-subprocess compute). The compute-policy guard is unchanged.
- **Concurrency and liveness**: Same-issue exclusivity comes only from the atomic
  Worklink claim. `MIMIR_FACTORY_MAX_CONCURRENT` is a separate factory cap with
  default/fallback `1`; leaf concurrency remains `2`. The 12-hour timeout is a
  process liveness backstop. The 900-second stale threshold is diagnostic only:
  a healthy model generation may be silent longer than that. The separate idle
  backstop is at least two hours (or eight stale windows, whichever is longer).
  A running manifest with no transition, readable sandbox progress, or live
  stderr transcript growth for that entire interval is parked if the OpenCode
  process is still alive. This is a conservative timeout, not proof of an exited
  agent loop. Worklink cancels and verifies the process group before recording
  `needs-human`, then retains the same attempt for recovery. A dead process
  still follows the existing failure path; ongoing transcript writes keep the
  driver active.
- **Supervision errors and reclamation**: A status command, parse/binding,
  record-write, heartbeat, or snapshot error during a live factory poll is a
  missed observation: the controller logs one scrubbed, bounded
  `worklink_factory_supervision_error` per episode, retains its previous status,
  and continues polling under the existing startup, idle and budget deadlines.
  Thirty consecutive failing polls create one non-terminal, agent-facing
  incident; they do not cancel the driver. Only verified driver death, explicit
  factory terminal/park, budget/idle park, operator stop, or a proven fresh
  foreign lock owner ends supervision. The executor supervisor intentionally
  tears down the driver if its controller socket closes; the controller must
  therefore keep supervising across errors. Attempt pruning retains a matching
  factory checkout while its process identity is unverifiable, its process is
  alive, or its last observed session heartbeat is current. After verified
  death, even a terminal or status-less record gets at least 900 seconds from
  its last durable observation before deletion (and resumable runs retain their
  longer observation window). If no valid stop time exists, the usual checkout
  mtime TTL applies.
- **Recovery**: A parked or interrupted run retains its sandbox. The parked report
  includes the `park_snapshot` path when the factory published a complete current
  diagnostic control-plane snapshot at `<operator root>/.factory/.parked/<run-id>`;
  Worklink never removes it. A null snapshot means the sandbox manifest is the only copy.
  The snapshot is not resumable: recovery uses the retained sandbox manifest. Recovery binds
  the retained identities, including resolving a factory clone through its local
  lease checkout, reads status, obtains a run-ID-first lock only when justified,
  rereads owner/history, and resumes with the retained session. It then releases
  that session's lock, verifies qualified status reports an absent, ownerless
  lock, and launches OpenCode in a fresh session with the unchanged bare run-ID
  request. Fresh and recovery launches preserve the bare run-id `/feature`
  request after the leading option prefix; controller context must not be appended
  because the adapter uses those bytes for run selection and story content.
  The adapter claims the lock through Step 0 and continues from `status.next`;
  Worklink persists the new owner on its first fresh-lock status and heartbeats
  that session. A failed or unverifiable release parks the run without launching,
  and an absent lock beyond the startup deadline fails supervision rather than
  waiting for idle parking. Idleness parks through the same `needs-human`
  recovery path and does not consume an attempt. `terminal_result` is opaque
  context; its `reason` never selects an
  action. `needs-human` and lock-refusal exits are parked and resumable, not
  terminal. A relaunch never archives, replaces, or removes a retained run.
- **Interrupted operator resume**: A `resume-session` send has its own 180-second
  grace period. Afterward, the operator can retry it or release the session if
  the tree is quiescent, its historical user inputs are unchanged, and the log
  watermark has not advanced since the send. A queued or delivered resume
  cannot be replayed. A failed read does not establish that the resume was
  lost. Release keeps the session history.
- **Operator base sync after deployment**: A retired epic driver cannot accept
  `resume-session` input. Use
  `mimir worklink rearm-session <issue> --attempt <attempt> --confirm-quiescent --sync-base`.
  This runs the guarded worker-side merge and `factory sync-base --merge-commit`
  first, then clears the incident and enables the normal ready-queue recovery.
  The fresh driver uses the same issue, attempt and factory run; no attempt
  budget is reset or granted. A live retained driver still uses
  `resume-session ... --sync-base`. Re-arm without the flag retains its existing
  fresh/reattach/continued behavior and does not sync.
  Sync failures leave dispatch disabled and retain the incident. Factory-owned
  state and any merge it already references are never reset after a factory
  verification refusal. A lost acknowledgement or interrupted sync fails closed:
  the same retired session cannot sync twice (`retained_resume_already_dispatched`).
  Once the fresh driver itself ends and is retired, another base sync is allowed.
- **Park alerts**: The server checks live `factory-runs/*.json` every five minutes,
  independently of the optional TTL reaper. A `parked` / `needs-human` record
  sends a fixed-field notice to `MIMIR_OPERATOR_ALERT_CHANNEL` only. It never
  sends an ntfy push: parks also reach the agent as stop notices, and a phone
  push is reserved for decisions the agent escalates. The notice names the Chainlink
  issue, run and attempt, and points to its `WORKLINK_BLOCKED` comment or
  `mimir worklink status <id>` for the decision; it never quotes the factory
  reason. `<home>/state/worklink/factory-park-alerts.json` remembers delivered
  sinks per run/attempt/terminal-result identity across server restarts. A new
  park alerts again; with neither destination configured, the server records
  one `worklink_factory_park_unrouted` event per park. No agent turn is started.
- **Agent stop notices**: Factory `needs-human` parks (including budget, idle and
  lock refusal), `blocked`, and `partial` endings also write durable milestones
  to the Worklink dispatch ledger. The ready-queue poller delivers each as an
  acknowledged prompt with the bounded terminal reason, retained factory record,
  park snapshot, sandbox, and `WORKLINK_BLOCKED` comment pointer. A distinct
  terminal result for the same attempt gets a new delivery key; a re-scan does
  not re-prompt. The agent reads the preserved record and requests an operator
  decision via `operator_alert` when needed; it does not resume the run or edit
  the issue. Stop notices are recorded for both autonomous and operator-launched
  runs; unlike `factory_start` and `factory_success`, they are not gated by
  `autonomous`. These prompts complement the independent operator park alerts.
- **Leaf decision notices**: A blocked leaf result, exhausted attempt budget
  (leaf or epic), invalid ready-leaf template, and stale leaf claim re-arm each
  record a best-effort milestone in the same dispatch ledger. The ready-queue
  poller delivers an acknowledged prompt with issue, attempt, bounded reason,
  and available evidence, transcript, checkout and branch pointers. Identical
  occurrences deduplicate; a new reason or attempt prompts again. Exhaustion
  notices also key on the honoured claim-reset generation; template notices
  key on the demotion timestamp persisted in the issue comment. Thus a reset
  followed by re-exhaustion, or a re-armed leaf demoted for the same defect,
  prompts again even with an unchanged reason and attempt count. The agent
  inspects the evidence and issue and calls `operator_alert` if a spec repair,
  unblock or attempt grant is needed; it does not re-arm, reset claims, edit
  the issue body or start work. Failed leaves already use incident prompts;
  review-ready PRs, operator stops and scheduled quota holds are exempt.
- **Completion**: `completed`, `blocked`, and `partial` are terminal, but only
  `completed` can ship. Before `worklink:review`, Worklink runs the configured
  repository test command, requires observed non-skipped exit-zero evidence and
  a clean stable HEAD, then verifies the canonical open/non-draft GitHub PR's
  repository, base ref, head repository/ref, and head SHA. Worklink does not
  push, ready, review, remediate, or merge the PR.

Per-leaf worklink (the rest of this document) is unaffected: file a
`worklink:ready` leaf that satisfies the strict template (§2.5) and the poller
builds it via the coding backend into one PR.

## 1. Roles

The open-strix `chainlink-worker` pattern is split into two roles so a
vague parent issue can never be handed directly to a coding agent:

| Role | Who | Intelligence | Output |
|---|---|---|---|
| **Planner / decomposer** | mimir, in LLM turns | mimir's model | Ready *leaf* issues: acceptance criteria, dependency edges, review criteria, labels |
| **Executor** | `mimir_cultivate/worklink/` — deterministic machinery (no model calls of its own) | opencode's own agent loop | A claimed issue → isolated checkout → backend run → **observed** evidence bundle → state transition |

The executor is a process supervisor. It claims, prepares, spawns,
observes, and reports. All building intelligence lives inside the
spawned backend subprocess, on that tool's own model account and
session mechanics. Up to three model contexts touch one leaf issue —
planner turn (decompose), backend loop (build), reviewer (PR review) —
with the executor as the auditable connective tissue.

Why the split is load-bearing:

- **State transitions never depend on a model following instructions.**
  Claim/evidence/transition is plain Python; the model can only affect
  the checkout contents.
- **Evidence is observed, not self-reported.** The executor runs
  `git diff` and the test command itself after the backend exits. A
  backend that claims success over a failing suite produces evidence
  with the real exit code.
- **Planner/design flaws are routed as blocked, not retried blindly.** If
  the backend discovers contradictory acceptance criteria, missing
  prerequisites, or another issue that needs planner/human rework, it
  emits a line `WORKLINK_BLOCKED: <reason>` as the **final line** of its
  output (the work-order prompt instructs this). The adapter maps that to
  evidence status `blocked`, preserves the reason, and the executor labels
  the leaf `worklink:blocked` (reason posted under `WORKLINK_BLOCKED`)
  instead of opening a PR or burning attempts as a generic failure. The
  marker counts only as the **final non-empty line** of stdout/stderr, so a
  backend that echoes the prompt's instruction earlier and then completes
  normally is not mislabeled blocked.
- **Mimir's turn loop stays free.** A 20-minute backend run is a
  side subprocess (like a poller), not a turn holding a channel slot.

## 2. Chainlink as the control plane

All coordination state lives in chainlink — no parallel store. The CLI
already provides the primitives:

| Need | Chainlink surface |
|---|---|
| Parent/child decomposition | `chainlink issue subissue <parent> …` |
| Dependency edges | `chainlink issue block <id> <blocker>` |
| Ready-leaf discovery | `chainlink issue ready` (open, no open blockers) + `worklink:ready` label |
| Race-safe claiming | `chainlink locks claim <issue>` / `release` / `steal` (+ `chainlink agent` identity) |
| Evidence + audit trail | `chainlink issue comment` (evidence JSON + human summary) |
| Review loop | labels + approval-shaped comment / PR review, reconciled by a poller |

**Slice 0 verified lock atomicity empirically** with
`scripts/probe_chainlink_locks.py` (chainlink #438): 20 independent
remote-backed clone races against `chainlink locks claim <issue>` on
chainlink `0.2.0+9909d7e-dirty` produced exactly one successful claim
per trial, zero double-claims, and one loser failing in git rebase on
the shared `chainlink/locks` branch. Decision: use chainlink locks as
the primary claim mechanism; do **not** add a parallel `O_CREAT|O_EXCL`
claim-file fallback unless a future chainlink-version probe shows a
double-claim or non-deterministic winner. Operational caveat: `locks
steal` is forceful — in this version a freshly-created lock is reported
as "STALE (no recent heartbeat)" and can be stolen immediately, so the
worklink reaper must enforce its own TTL / heartbeat evidence before
calling `steal`; it must not trust `steal` to reject live claims.

### State machine

The ready-queue poller treats the Worklink label vocabulary as follows. Removing
`worklink:ready` is the common way to park either a leaf or an epic; no other
label admits dispatch.

| Label | Leaf dispatch | Factory-epic dispatch |
|---|---|---|
| `worklink:ready` | Required | Required, together with `worklink:epic` |
| `worklink:epic` | Excludes the issue and children whose parent carries it | Required to select the `run-epic` path |
| `worklink:in-progress` | Not consulted directly; the active claim lock excludes redispatch and consumes a leaf slot | Not consulted directly; the active claim lock excludes redispatch and consumes a factory slot |
| `worklink:review` | Not consulted; normal transitions remove `worklink:ready`, so review work is parked | Not consulted; normal transitions remove `worklink:ready`, so review work is parked |
| `worklink:blocked` | Always excludes dispatch, even if stale `worklink:ready` remains | Always excludes dispatch, even if stale `worklink:ready` and `worklink:epic` remain |

Dependency actionability remains a separate, additional requirement from
`chainlink issue ready`. Attempt-budget exhaustion is enforced authoritatively
by the executor after its race-safe claim checks. That first refusal adds
`worklink:blocked`; the poller then excludes the issue, so exhaustion is
reported once rather than launching another refusal every poll cycle.

Labels on the issue (chainlink `status` stays open/closed):

```
needs-decomposition ──planner──▶ worklink:ready
worklink:ready ──executor claim (lock)──▶ worklink:in-progress
worklink:in-progress ──evidence ok──▶ worklink:review     (+ PR opened)
worklink:in-progress ──backend emits WORKLINK_BLOCKED / blocked_reason──▶ worklink:blocked  (human unblocks → ready)
worklink:in-progress ──failure──▶ worklink:ready           (attempts < 3)
                                  worklink:blocked          (attempts == 3, reason=attempts_exhausted)
worklink:review ──approval-shaped event (PR approved/merged or approval comment)──▶ closed
```

Rules:

- Close requires an approval-shaped event. The reconciler poller is
  state-based (reads PR state / issue comments), so missed ticks can't
  lose a transition — same pattern as the github poller's
  `requested_reviewers` reconciliation.
- A failed attempt re-enters `worklink:ready` with an attempt counter
  in the claim record; 3 attempts → `worklink:blocked`, mirroring
  poller-recovery's wedge guard.
- Stale claims (TTL, default 2× the work-order timeout) are released by
  a reaper (`locks steal` + issue back to ready + comment naming the
  stale agent).


## 2.5 Planner contract (slice 2)

The planner/decomposer is an LLM turn, but its output is still constrained to
Chainlink mutations. Use the opt-in `chainlink-orchestrator` skill (install with
`mimir skills install chainlink-orchestrator`) and the package-bundled
`mimir_cultivate/prompt_templates/decompose.md` prompt to turn a parent issue into leaf
subissues. The planner renderer reads the supplied template path; there is no
operator home override for `decompose.md`. The canonical leaf-description template is
`mimir_cultivate.worklink.planning.LEAF_TEMPLATE_MARKDOWN`; the planner prompt and skill
render that exact text from the constant, and executor tests assert they stay in sync.

A leaf may receive `worklink:ready` only when it includes:

- `Acceptance criteria:` with checklist items,
- `Review criteria:`,
- `Worklink notes:` containing `Scope`, `Out of scope`, and
  `Suggested test command`.

`mimir worklink run` refuses leaves missing that template before claiming, so a
vague parent or half-planned subissue cannot reach a backend agent. Backcompat:
issues created before slice 2's template hardening are advisory-warned and still
allowed, but newly created issues are strict. Existing queued Worklink leaves
#445 and #446 were migrated in the tracker to include the new sections;
non-Worklink candidates #447 and #448 remain pre-contract advisory-warned if
routed without migration, and a planner should add the template before marking
them ready. When a planner needs ordering, it records it with
`chainlink issue block <ID-that-is-blocked> <BLOCKER>`; the blocked issue id
comes first, then the blocker. Readiness comes from Chainlink's ready queue plus
`worklink:ready`, not from prose alone.

## 3. Executor anatomy (`mimir_cultivate/worklink/`)

```
mimir_cultivate/worklink/
  __init__.py
  orchestrator.py   # claim → checkout → backend → evidence → transition
  claims.py         # lock protocol + TTL reaper (chainlink locks or O_EXCL fallback)
  checkout.py       # per-issue isolated-clone checkout lifecycle
  evidence.py       # schema, validation, observation (diff/tests run by US)
  backends/
    __init__.py     # registry + capability resolution
    base.py         # ToolBackend protocol, Caps, WorkOrder, RawResult
    opencode.py     # sole coding backend
    feature_factory.py # #833 worklink:epic adapter
  compute.py       # ComputeBackend protocol, WorkSpec, LaunchHandle, LocalSubprocessComputeBackend
```

**Packaging.** Cultivate owns the executor above, the `mimir worklink run` CLI,
the ready-queue poller and the `worklink_run` tool. The poller invokes the CLI
as a subprocess; it does not reimplement claim, evidence or transition. The
deterministic executor remains behind the CLI/tool boundary, and neither the
command nor tool is available in a core-only installation.

**Root executor provenance (decided 2026-08-25).** Deployment builds must never
install the root-owned executor from a local directory or named context backed
by a checkout. The executor source is an immutable released distribution or a
Git reference pinned by full SHA. The SHA path is the supported way to deploy an
unreleased branch commit: the build resolves and checks out that commit, refuses
unless it exactly matches the controller commit, and records it in the image's
OCI revision label and `/opt/mimir-worklink/executor-source-commit`. The executor
identity operation exposes the recorded SHA and `/health` reports it as
`worklink_executor_source_commit` in source mode; PyPI-mode Cultivate images
instead expose the exact installed `mimir-agent` and `mimir-cultivate` version
and both retained wheel hashes. Missing, drifted or unpinned identities fail
health with HTTP 503; PyPI source-commit fields are null and source status is
`not_applicable`. Dirty-tree source-mode executor builds are unsupported;
working-directory edits cannot enter this root-owned artifact. Deployment
source-mode compose files must explicitly select `MIMIR_INSTALL_MODE=source`
and pass a fully qualified `MIMIR_GIT_REF` plus the same resolved
full SHA for `MIMIR_CONTROLLER_COMMIT` and `MIMIR_EXECUTOR_COMMIT`. The build
fetches the immutable SHA first, falling back to the named ref if necessary,
and refuses unless `FETCH_HEAD` equals the pinned SHA.
This permits CI to name `refs/pull/<number>/merge` while keeping the SHA
authoritative; “point it at whichever checkout you want” is not a valid
deployment contract. All three provenance arguments are required, so plain
`docker build .` intentionally fails. Deploying a new executor requires rebuilding
and recreating the image; pulling a controller checkout is insufficient.

Entry points:

1. `mimir worklink run <issue-id> [--backend X] [--dry-run]` — CLI,
   operator-invoked (slice 1; matches #380's failure-path guidance to
   start manual).
2. `worklink_run` tool — the agent dispatches work from a turn
   (slice 3, after the dry-run proves the rail).
3. Ready-queue poller — discovers `worklink:ready` leaves and enqueues
   dispatch events (slice 3).

Per-issue flow (one `run`):

1. **Validate the leaf.** Refuse any issue missing the planner template
   (acceptance-criteria checklist, review block) — the structural
   guarantee that vague parents can't reach a coding agent.
2. **Claim** (`claims.py`). Lock + claim comment (agent id, ts,
   attempt N).
3. **Checkout.** Create a self-contained sibling checkout with `git clone
    --local`, then check out `issue/<issue>-a<attempt>` from the **configured
    base branch** in the dedicated repository named by `WORKLINK_REPO`
   (`defaults.base_branch` in `worklink.yaml`, default `main`; a `mimir
   worklink run --base <branch>` flag overrides per run). The same base is the
   diff floor (`base...head`) and the PR target (`gh pr create --base
   <base>`), so pointing it at a long-running integration/feature branch
   stacks every leaf PR there instead of straight onto main (the
   **feature-branch model**) — without any other change. The base is a single
   configured branch for the whole run; **dependency-aware bases** (auto-cutting
   a dependent leaf from its blocker's branch, resolved from the Chainlink
   `block` graph) are a deliberate follow-up — they need blocker-branch
   existence/merge ordering and rebase-on-blocker-merge handling. Names are
   **attempt-scoped**, because failed/blocked checkouts are retained for autopsy
   (§3 step 8): with issue-scoped names the second attempt would
   collide with the first attempt's kept checkout AND its branch, and
   `attempts < 3` could never actually run more than once. Each retry
   gets a fresh path + branch; autopsy artifacts from prior attempts
    stay untouched until the reaper prunes them. Never a long-lived
    per-worker branch. `WORKLINK_REPO` is never inferred from the process cwd,
    installed package, or module location. Immediately before fetching and branching, Worklink runs
   one porcelain status check as the account that owns the base repository and
   refuses a dirty index or working tree. The refusal event and error name
   bounded samples of staged, unstaged, and non-ignored untracked paths; ignored
   local directories such as `.venv/` and `.worktrees/` do not count. Worklink
   never resets or cleans the shared base automatically.

   Before claiming work, and again before preparing a checkout, Worklink also
   refuses a base whose tracked files, `.git` entries, repository root,
   tracked directories, or directories above the repository are writable by the
   `worklink` account: other-write, group-write for any group the account holds,
   or worker ownership (even read-only owners can change modes). Inspection
   failures are refused too. This is an operator-actionable `refused` outcome,
   without consuming a claim/attempt. The `worklink_base_repo_refused` event
   names the count and at most five example paths. Untracked/ignored worktree
   data, including `.venv/` and `node_modules/`, is not permission-scanned.

   **Remediation:** as the base repository's controller owner, with
   `WORKLINK_REPO` set to that base clone, strip group/other write bits in one line:

   ```sh
   (cd "$WORKLINK_REPO" && { printf '.\0'; git ls-files -z; git ls-tree -r -d -z --name-only HEAD; find .git -print0; } | xargs -0 -r sh -c 'for p do [ -L "$p" ] || chmod go-w "./$p" || { writable=$(find "./$p" -prune \( -perm -020 -o -perm -002 \) -print) && [ -z "$writable" ]; } || exit 1; done' sh)
   ```

   This covers the repository root and every tracked directory as well as
   tracked files and `.git`. It preserves executable bits and leaves
   untracked/ignored worktree paths alone (including symlink targets). A refused
   `chmod` is tolerated only if inspection confirms that the path has neither
   group- nor other-write permission; otherwise the command exits non-zero.
   This allows safe foreign-owned entries without requiring ownership repair. A
   directory *above* the repository that the worker can write (listed by
   absolute path in the refusal) must be fixed by hand; a sticky directory such
   as `/tmp` is accepted unless the worker owns it. A symlinked base or `.git`
   is checked at the directory it resolves to, and above both the link and
   its target. Restore controller ownership separately for any worker-owned entries;
   chmod cannot repair ownership. For a linked base worktree, also remediate its
   referenced Git directory and common Git directory. Controller-side image
   services, generated startup scripts, and the root Worklink executor process
   set umask 022 explicitly, including when launched through `docker exec` with
   umask 0000. The worker privilege drop and its children instead use umask 002:
   issued checkouts need group-write for the controller's cleanup via group
   `worklink`. Neither mask grants other-write; base-repo refusal is unchanged.
   Operator Git/deployment shells should likewise start with `umask 022` so later
   writes preserve the boundary. Worklink never changes base permissions itself.
4. **Render the prompt** from issue fields: description, acceptance
   criteria, review criteria, parent context, repo conventions pointer.
   Template lives at `mimir_cultivate/prompt_templates/worklink-order.md` (operator-tunable). The
   planner-side decomposition prompt lives at `mimir_cultivate/prompt_templates/decompose.md`; its
   `{leaf_template}` slot is rendered from the single
   `mimir_cultivate.worklink.planning.LEAF_TEMPLATE_MARKDOWN` contract, which the
   `chainlink-orchestrator` skill also embeds, so the executor validates the
   same template the planner emits.
5. **Spawn the backend** (adapter `run(WorkOrder)`) under a timeout.
6. **Observe evidence** (`evidence.py`): for shared-filesystem compute,
   the executor itself runs `git -C <checkout> diff --stat`/`status`, runs
   the declared test command, and captures the transcript pointer; for
   non-shared/remote compute, the executor fetches `origin/<base>` and
   `origin/<attempt-branch>`, checks out the fetched attempt ref, then
   re-derives diff/test evidence locally. Worker-reported evidence is a
   hint/transcript, not the transition gate.
7. **Validate + transition.** Evidence gates the label move (§4).
   Local shared-filesystem runs push the committed branch before PR creation;
   remote runs expect the worker to have pushed the branch and the executor
   opens the PR only after fetched-ref evidence passes. Native PR creation can
   become another backend cap later, but it must not bypass executor evidence.
8. **Cleanup.** Remove the attempt's checkout on success; keep on
   `failed`/`blocked` for autopsy (the reaper prunes attempt checkouts
   and their `issue/<issue>-a<n>` branches after N days, and on issue
   close). Release the lock.

## 4. Evidence schema (backend-independent)

Written to `<home>/state/worklink/evidence/<issue>-<attempt>.json` and
attached as a chainlink comment (JSON in a fenced block + 3-line human
summary):

```json
{
  "issue": 412,
  "attempt": 1,
  "backend": "opencode",
  "branch": "issue/412-a1",
  "checkout": "/workspace/.worklink/mimir/412-1",
  "started_at": "...", "finished_at": "...",
  "files_changed": ["mimir/saga/triples.py", "tests/test_memory_triples.py"],
  "diff_stat": "2 files changed, 31 insertions(+), 4 deletions(-)",
  "commands": [{"cmd": "...", "exit_code": 0}],
  "tests": {"cmd": "env -u MIMIR_MODEL_SPEC uv run pytest -q", "exit_code": 0,
             "summary": "4386 passed, 7 skipped"},
  "pr_url": "https://github.com/...",
  "status": "completed | blocked | failed",
  "blocked_reason": null,
  "transcript": "state/worklink/transcripts/412-1.jsonl"
}
```

New evidence writes only `checkout`. Continuation recovery still reads the
historical `worktree` key when `checkout` is absent, so existing evidence files
remain associated and do not need rewriting.

Validation (orchestrator-side, after the backend exits — never
self-reported):

- `worklink:review` requires `status=completed` AND non-empty diff AND
  a tests entry with exit 0 (or an explicit `tests.skipped_reason` the
  reviewer sees rendered).
- `status=completed` with an empty diff is demoted to `failed`
  ("readiness ≠ agent replied").
- `blocked` requires a non-empty `blocked_reason`; it is a first-class
  outcome, not a failure.

## 5. Pluggable backends

### Protocol

```python
@dataclass(frozen=True)
class Caps:
    tool_category: str        # "coding-cli" | "renderer" | "tracker" | "helper"
    persistent_sessions: bool # can resume a session across invocations
    json_output: bool         # machine-readable result stream
    native_pr_creation: bool  # can open the PR itself
    quota_pool: str | None    # e.g. "opencode" — see §6

@dataclass(frozen=True)
class WorkOrder:
    issue_id: int
    checkout: Path
    prompt: str               # rendered from mimir_cultivate/prompt_templates/worklink-order.md
    rules: str | None         # backend-appropriate rules/system content
    timeout_s: int
    env: dict[str, str]       # explicit allowlist, assembled like poller env
    transcript_root: Path | None

@dataclass(frozen=True)
class RawResult:
    exit_code: int
    transcript_path: Path | None
    backend_status: str       # backend-specific; adapter maps to common terms
    error: str | None

class ToolBackend(Protocol):
    name: str
    def capabilities(self) -> Caps: ...
    def work_spec(self, order: WorkOrder, *, attempt: int, repo_url: str,
                  base_ref: str, branch: str, test_command: str) -> WorkSpec: ...
    async def interpret(self, order: WorkOrder, result: ComputeResult) -> RawResult: ...
```

Adapters own **only** CLI session mechanics: how to turn a
`WorkOrder` into a portable git-handoff `WorkSpec`, pass prompt/rules,
and map backend-specific output/errors into the common status terms. Everything else — claiming, checkouts, compute launch/wait/cancel/cleanup, evidence, transitions —
is orchestrator code shared by every backend. Adding a backend is one
file implementing the protocol plus a registry entry; it must never
require touching the orchestrator.

### Registered backends

| Adapter | Invocation sketch | Notes |
|---|---|---|
| `opencode` | `opencode run --dir <checkout> -- <prompt>` | Sole coding backend for leaf issues; provider and model are selected by opencode configuration/arguments. |
| `feature_factory` | daemon command `feature`, text `--autonomous --max-retries 5 chainlink-<id>` | Epic adapter with session-supervised OpenCode and absolute 0.15.1 controls. |

Selection is config, not code (§7): per repo / label / issue-type, with
a per-category default. The executor consults `Caps` rather than
assuming (e.g. it opens the PR itself unless the backend both declares
and is configured for `native_pr_creation`).

### Execution substrate (the orthogonal `ComputeBackend` axis)

`ToolBackend` answers **what** builds (`opencode` for leaves or
`feature_factory` for epics). The
orthogonal `ComputeBackend` axis answers **where** it runs. **After the #832
substrate cleanup, the only Worklink compute substrate is
`local_subprocess`** (chainlink #832 retired `docker_sibling` and
`ecs_runtask`; the design-level home of the "containerized worker" idea and the
portable git-handoff `WorkSpec` remain in the code as #454, but no built-in
compute substrate other than `local_subprocess` ships today).

```python
@dataclass(frozen=True)
class WorkSpec:
    issue_id: int; attempt: int
    repo_url: str; base_ref: str; branch: str   # git handoff, not a local path
    prompt: str; rules: str | None
    test_command: str; backend: str; timeout_s: int
    creds_ref: dict[str, str]                    # substrate-resolved, value-blind
    env: dict[str, str]                          # explicit allowlist
    backend_config: dict[str, Any]               # tool-specific settings
    local_checkout: Path | None                  # local-subprocess compatibility only
    local_argv: tuple[str, ...] | None            # local-subprocess compatibility only

@dataclass(frozen=True)
class LaunchHandle:
    substrate: str
    identifier: str                              # pid (local_subprocess only today)

@dataclass(frozen=True)
class ComputeResult:
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    launch_error: str | None = None
    handle: LaunchHandle | None = None
    command: tuple[str, ...] = ()                # local-subprocess audit trail

class ComputeBackend(Protocol):
    name: str
    def capabilities(self) -> ComputeCaps: ...
    async def launch(self, spec: WorkSpec) -> LaunchHandle: ...
    async def wait(self, h: LaunchHandle, timeout_s: int) -> ComputeResult: ...
    async def logs(self, h: LaunchHandle) -> str: ...
    async def cancel(self, h: LaunchHandle) -> None: ...
    async def cleanup(self, h: LaunchHandle) -> None: ...
```

The `WorkSpec` still carries git coordinates + the handle-based protocol
required by #454, so adding a future isolated compute substrate (a new
docker-sibling broker, ECS, k8s) is one builder function + one registry entry;
nothing in the orchestrator or the workorder render path depends on the
specific substrate.

**Operator posture (post-#832):** `local_subprocess` runs the backend as a
local subprocess with full container filesystem access. That is the **only**
built-in choice today and is gated by `defaults.allow_autonomous_local_subprocess`
for autonomous dispatch — there is no isolated alternative to fall back to.
The operator CLI (`mimir worklink run`, no `--autonomous`) is never gated.

**Historical substrate-design notes (#454, pre-#832):** the prior design
distinguished "Spawn a container is not a portable primitive" (the Docker
family exposes a daemon socket; ECS Fargate and k8s expose job APIs
`RunTask` / k8s `Job`); "Git handoff is the portable common denominator" (the
worker cloned the repo, ran the backend, ran tests, pushed the branch, emitted
evidence, and the orchestrator re-derived diff/tests from the pushed commit);
and "Observe-don't-trust survives" (the worker evidence was a hint, the
orchestrator's re-derivation was the gate). The `WorkSpec` carries every one of
those git-shaped fields today so a future isolated compute substrate can be
added without an orchestrator change.

### Backend trust model

The executor always isolates **git state** by running each backend in a
per-issue isolated checkout, pushing only an issue/attempt branch, and requiring
normal PR review before merge. It also uses an explicit environment
allowlist, so backend subprocesses do not inherit arbitrary ambient
secrets by default. Those are the durable safety rails.

That is **not the same as filesystem sandboxing**. A Worklink run on the sole
`local_subprocess` compute substrate has full container filesystem access from
the backend process. The checkout cwd limits where opencode is asked to
work, but it does not prevent reads or writes elsewhere in `/workspace`
or `/mimir-home` if the backend agent/tool chooses to do them. Treat
checkout isolation as an audit/review boundary, not a security boundary.

The configured base repository has one role: it is the independently provisioned
source from which attempts branch. It must not be the running controller's source
checkout. Checkout creation compares `WORKLINK_REPO` with the explicitly declared
`MIMIR_SOURCE_DIR` and refuses equal, ancestor, or descendant paths. This check does
not inspect `__file__`, the installed package root, or the process cwd. An editable
deployment must therefore set `MIMIR_SOURCE_DIR` to its controller checkout; omitting
that declaration makes separation conventional rather than enforced. A PyPI install
has no controller source checkout and leaves `MIMIR_SOURCE_DIR` unset, but it still
must configure a separately fetched or operator-provisioned `WORKLINK_REPO`.

The dedicated base remains mutable only by controller Git maintenance. Immediately
before every build Worklink refuses a dirty index/worktree, fetches the configured
base branch from `origin`, verifies the fetched tip, and branches from that tip.
Thus deployment upgrades do not move build inputs; the intended project and branch
relationship is expressed by `repositories.yaml` (`slug`, exact `origin`, and
`base_branch`) plus `worklink.yaml.repository`, and startup/fetch checks enforce it.
Updating the base through its origin does not alter installed controller code.

Local clone hardlinks remain available between this dedicated base and ordinary
attempt checkouts, so their object sharing cannot reach the controller source.
Worker-eligible uid-dropped checkouts already use `--no-hardlinks`, costing the
measured 179 MB per Mimir clone instead of approximately 0 MB. Foreign-owner
detection and hardlink-failure fallback remain unchanged.

This is acceptable for **operator-invoked** slice-1 runs on bounded issues
because the output still lands as a review PR and the executor observes
diff/tests itself. It is not acceptable as a silent autonomous-dispatch
boundary without a fresh risk decision. The pre-#832 options were:

1. **In-container sandbox (verified).** A one-line seccomp profile permitting
   user namespaces (`docs/internal/seccomp-userns.json`) was verified against
   the retired Codex path (#452). It is historical context, not a shipping
   Worklink backend or current opencode confinement guarantee.
2. **Out-of-container worker** via the `ComputeBackend` axis above
   (`docker-sibling` through a broker, or `ecs-runtask`) — chainlink #454. The
   portable path; the only isolation that survives a move to AWS.
3. **Accept-the-risk** `local-subprocess` (today's behavior) as an explicit,
   documented operator policy decision — recorded 2026-06-12 as a permitted
   fallback, not the default.

After #832 options 1 and 2 are no longer shipping compute substrates. The
seccomp/userns profile (1) is still a valid operator hardening for operators
who want to evaluate analogous confinement. Options 2 and 3 collapse: with no
isolated substrate shipped, the only shipping posture is the
`local_subprocess` accept-the-risk fallback (3), gated by
`defaults.allow_autonomous_local_subprocess` for autonomous dispatch. The
`ComputeBackend` plumbing (git-handoff `WorkSpec`, handle-based protocol) stays
in place so a future isolated substrate can be added without an orchestrator
change.


Planner-supplied `Suggested test command` text in Chainlink issue descriptions
is advisory only. It is shown to the backend as part of the issue body, but the
controller MUST NOT promote that planner-authored text into executable shell
input. Controller-side test execution uses only the explicit CLI override or the
operator-configured `worklink.yaml` default test command, which live in the same
operator/agent-private trust boundary as poller commands.

After the #832 substrate cleanup the only Worklink compute substrate is
`local_subprocess` (shared_filesystem=True), so the orchestrator always runs
the test command on the controller in the attempt checkout. The pre-#832
non-shared-filesystem evidence path (orchestrator fetches refs and runs `git
diff`, but must not check out the worker branch and run `test_command` on the
controller) is documented in #454 but is no longer reached by any shipping
code path.

Prompt content originates from chainlink issues (operator/planner-authored),
not arbitrary external text; the planner must not paste untrusted web/PR
content verbatim into acceptance criteria.

## 6. Mimir integrations

- **Quota arbitration.** A backend whose `quota_pool` matches the agent's own
  provider shares real quota. `worklink_run` and `worklink_resume` check the
  arbiter at the priority of the poller that fired (including overrides) or
  the scheduled tick. The Worklink ready queue and GitHub activity/CI pollers
  ship at `high`, which rides through TIGHT; BLOCKED sheds every priority.
  The completion turn of a background shell job or `repo_test` keeps the priority of
  the turn that started the job (for `repo_test` also after a restart). Every other
  automated turn counts as `normal`, and so does every turn that an HTTP `/event`
  call starts, whatever its trigger. Interactive turns (chat and editor sessions), the
  completions of jobs that they started, and operator-invoked `mimir worklink run`
  bypass the arbiter.
- **Events.** Leaf and epic runs share `worklink_autonomous_refused`,
  `worklink_attempts_exhausted`, `worklink_claim_failed`, `worklink_claimed`,
  `worklink_transition`, and `worklink_run_failed`. Epic-only admission failures
  (a non-epic issue or an unavailable base branch) use
  `worklink_epic_refused`. Leaf runs additionally emit `worklink_evidence` after
  their controller evidence pass; epic runs deliberately do not duplicate that
  event because feature-factory owns its staged evidence lifecycle and the epic
  controller emits the terminal transition after completion verification. All
  transition events carry `status`, `review_ready`, and `pr_url`. These events
  land in events.jsonl with feedback rules (attempts-exhausted negative), so the
  agent sees its delegated work's health in the algedonic block. Existing event
  consumers match event names and read only their required fields; the optional
  `reason` added to epic refusal and transition records is additive.
- **Tool-pin inventory (external-toolchain drift).** `worklink.yaml`
  may carry deployment-specific `tool_pins:`, but the source-controlled
  seed inventory lives in `mimir_cultivate.worklink.tool_pins.DEFAULT_TOOL_PINS`.
  The seed covers pinned external executables that affect agent/worklink
  operation: chainlink, mermaid-cli, osv-scanner, gmail-poller's gogcli
  helper, the Codex CLI for deployment-owned subscription login, and the
  OpenCode CLI and plugins. Each entry records category,
  upstream lookup source, current pin, install surface, smoke command, and risk
  notes; guard tests compare those pins against Dockerfile/scaffold/
  skill-fragment literals so the inventory cannot silently drift from
  shipped installs. A low-priority maintenance poller inventories pins
  vs upstream and **files chainlink bump issues** with changelog/risk
  notes; those flow through this same pipeline (planner refines →
  executor bumps in an isolated checkout → the smoke command is the evidence).
  Version-drift checks are a tool-class concern, not a coding-CLI
  special case.

  Initial seed inventory:

  | Tool | Category | Source lookup | Current pin | Install surface | Smoke command | Risk surface |
  |------|----------|---------------|-------------|-----------------|---------------|--------------|
  | chainlink | `issue-cli` | GitHub release/tag `dollspace-gay/chainlink` | `chainlink-1.6.0` | bundled Chainlink skill `dockerfile.fragment` | `chainlink --version && chainlink issue ready` | High: Worklink coordination depends on issue, lock, comment, and dependency semantics. |
  | mermaid-cli | `renderer` | npm package `@mermaid-js/mermaid-cli` | `11.16.0` | scaffold Dockerfiles | `mmdc --version` | Low: renderer/Chromium drift affects diagram generation, not coding execution. |
  | gogcli | `integration-cli` | GitHub release/tag `steipete/gogcli` | `v0.9.0` | gmail-poller optional-skill `dockerfile.fragment` | `gog --version && gog gmail messages search 'in:inbox newer_than:1d' --account "$GOG_ACCOUNT" --max 1 --json --no-input` | High: pre-1.0 Gmail/Calendar helper drift can break polling subcommands on Muninn; large version jumps need an authenticated smoke before merge. |

## 6.5 Compute-backend autonomy policy (#460, #832)

Worklink composes on two orthogonal axes: the **ToolBackend** (*what* builds —
`opencode` or `feature_factory`; chosen by `backends:` +
`routes[].backend`) and the **ComputeBackend** (*where* it runs). After the #832
substrate cleanup the only Worklink compute substrate is `local_subprocess`
(chainlink #832 retired `docker_sibling` and `ecs_runtask`; the
`ComputeBackend` plumbing stays in place so a future isolated substrate can be
added without an orchestrator change). Both registered tool backends run on
local subprocess compute; a route matches first, otherwise the defaults apply.

`local_subprocess` is still **not a sandbox**. Poller-dispatched OpenCode is
uid-dropped to `worklink`, which prevents writes to the agent-owned source
checkout, but shared Worklink checkouts and the virtiofs-mounted credential home
remain reachable. Feature-factory retains the agent uid. This is therefore still
an **explicit accept-the-risk fallback** rather than an isolated substrate. With
no built-in isolated substrate to fall back to after #832, the only escape from
the autonomous refusal is the `allow_autonomous_local_subprocess: true` opt-in.

**Policy (enforced in the Cultivate executor, `WorklinkConfig.autonomous_compute_allowed`):**

- **Autonomous dispatch** — the ready-queue poller (which invokes `mimir
  worklink run --autonomous`) and the in-turn `worklink_run` tool (which passes
  `autonomous=True`) — **refuses** an unsandboxed substrate. With
  `defaults.compute: local_subprocess` and
  `defaults.allow_autonomous_local_subprocess: false` (the default), the run
  returns `refused` *before claiming* and the issue is left untouched.
  Autonomous use **requires** the opt-in (the pre-#832 "route to an isolated
  substrate" alternative is no longer available — there is no built-in
  isolated substrate to route to).
- **Operator-invoked `mimir worklink run`** (no `--autonomous`) is **never
  gated** — it always proceeds. Enabled OpenCode receives the same repo-checkout
  uid protection, but not credential or cross-run isolation; other backends keep
  the agent uid. Reserve manual runs for issues you've scoped and trust. The gate
  lives in Cultivate's executor ahead of the claim, so no model-facing caller can bypass
  it.

## 6.6 PR remediation and write retirement (#2379)

PR remediation runs as an ordinary Worklink builder job; the github-poller only triages with a review-only checkout.

**Admission and dispatch.**
- An authenticated `worklink_run` decision admits a bounded `pr_remediation` order to the protected PR ledger (`<home>/.mimir/cultivate/pr-control`), or attaches it there.
- The admitted order carries the reviewed head, the untrusted review and CI evidence, and the configured suites.
- If checkout is busy, the protected triage queue retains the changes-requested review's PR,
  published head and review ID without charging an attempt. Once the checkout is free, the
  GitHub poller revalidates the review before re-offering it. The `repo_test` completion
  turn wakes the poller on exit, regardless of the test outcome.
  Settled deliveries and reviews superseded by a new published head are not re-offered.
- If the arbiter refuses a new remediation order, the turn gets its attempt back and the
  protected triage queue parks the delivery until the arbiter allows the priority of the
  poller that offers it. The GitHub poller then revalidates the PR and the feedback before
  re-offering it. Time under pressure does not count toward the delivery's 24-hour expiry,
  but a delegated handoff keeps its own deadline.
- CI evidence passes one proof gate (`forge.observe_remediation_ci`):
  - Actions jobs are identified by every run attempt's own job inventory;
  - cancellation is read per attempt;
  - checks from other GitHub Apps keep only their review-status role.

**Drain** (`worklink/pr_publish.py`). The ready-queue poller kicks `mimir worklink pr-drain` while the ledger holds a non-terminal PR owner. One drain:
1. recovers dead owners from protected state only;
2. observes parked CI without holding a slot;
3. arms owners through the shared arbiter and cap, starting each PR at most once.
   A failed or deferred PR can retry on a later drain while other PRs get their turn.
   If checkout retirement fails after candidate capture, its ref is recorded
   with the failure and the candidate stays in the controller mirror.

**One generation:**
- builds in a fresh exact checkout;
- captures the candidate into a controller-owned bare mirror;
- merges a moved head only with ancestry plus authenticated, trusted push activity. A conflict goes to a second builder generation;
- runs one combined gate command (a heavy-run lease per leg) on a fresh allocation of the exact candidate;
- records the CAS intent and publishes with a full-ref conditional update;
- posts one idempotent comment;
- parks for hosted CI on that exact SHA, which is trusted only with the recorded attestation.

The bare mirror (`<home>/.mimir/cultivate/pr-mirror/<digest>.git`) is shared by
all PRs in a repository. Ordinary controller Git commands keep automatic
maintenance disabled, including in disposable checkouts. At the start of each armed
generation, the controller tries `git maintenance run --auto --task=gc` on the
mirror, with a positive loose-object threshold (`gc.auto=1024`) and both
maintenance and GC running in the foreground. Mirror Git operations (including
fetch, local push, and clone) hold a shared lock that Git subprocesses inherit.
If the controller cannot take that mirror's exclusive lock immediately, it skips
maintenance. Before starting a run under the exclusive lock, it removes any stale
Git `maintenance.lock` and temporary pack files (`tmp_*` and `.tmp-*` in
`objects/pack`). At the 600-second deadline it stops the Git process group. A
timeout or failed run triggers another temporary pack cleanup under the lock and
a logged 24-hour maintenance pause for that mirror. Successful maintenance clears
the pause marker. Repairs continue during the pause.

While CI is parked, a new verified `code_change` order for a changes-requested
review on the current head can take over before the checks finish. The handoff
marks the published repair's deliveries `consumed` and queues the review as
the new owner in one ledger transaction, without charging a retry.

A moved branch tip supersedes the CI wait when it contains the published
commit and every authenticated updater passes the publication trust check.
Worklink records the published commit and the new tip, grants the same review
receipts as for green CI, and leaves the new head's CI and review to normal
triage. An attached repeat can settle from those receipts; an uncovered
change request on the new tip can take over and build from that tip. Worklink
checks the branch tip again before settlement. A rewrite or untrusted push
readmits the original order without a receipt or a retry charge. If ancestry
or updater trust is unproven, the order stays parked until the existing
deadline, then readmits without charge. Red CI on the still-current published
commit continues to readmit a repair within the retry budget.

**Review batches.** On handoff and again before the first launch, the controller
collects compatible, unexpired `code_change` deliveries under the PR ledger lock.
One builder gets their requested changes and versioned review and comment excerpts.
The brief identifies the commit each source reviewed (or its admitted head when
GitHub gives no source commit). The controller verifies the live head and base
against each delivery's admitted binding. A rewritten head or base, or movement
by an untrusted principal, settles only the affected delivery as stale. Missing
proof defers that delivery, and the valid subset can still build. A closed PR,
a changed head branch or a conclusive permission denial stops the batch. If
the PR targets a different base branch before a combined build, the controller
splits the batch into standalone repairs without a charge. If a rewrite
invalidates a running builder's candidate, the next drain rechecks
the original bindings before building again. A batch requires the same PR,
branches, ownership basis, handoff and test suites. CI edit-limit orders and
base-update orders remain separate.

A batch tracks up to 600 versioned feedback entries. Its brief holds up to eight
excerpts and 8192 characters of requested changes. It includes CI evidence from
every included delivery for the actual checkout start commit and counts evidence
omitted for other commits.
Repeated versions use one excerpt; an edit to the same source is eligible for its
own repair. Deliveries beyond the limits stay attached for a subsequent order.
When the worker request is too small for the full batch, the controller projects
the brief as a sealed evidence file instead of shortening the selected excerpts.
Feedback arriving during a run waits. A fresh attempt can take more queued
reviews if there is no pending or landed send, including after a definitive
rejection with no earlier send still pending. A destination refusal is retried
only when the update did not land and the reason can clear. After three charged
failures of the combined repair, the ledger queues its reviews for standalone
repair with independent retry budgets. Successful settlement records the same
published commit for each included delivery; a failed batch earns no receipts.

A `consumed` receipt can also settle a repeat without starting a builder.
Every incoming review and comment version, including those beyond the excerpt
limit, must have been observed by an eligible published order on this PR.
Feedback offered with an excerpt also needs that version to have appeared in a
builder brief; explicitly bodyless entries can be covered without an excerpt.
The brief reports how many texts were omitted. An omitted comment delivered on
its own with an excerpt can still get a repair. Moving an inline comment's
commit or line does not make it new, but editing its body does, even outside the
excerpt limit. A receipt counts only if its published commit is the order head
or a proven ancestor of it. When settling attached feedback after a publication,
Worklink checks ancestry against the published commit or the proven trusted
tip that superseded it. Before a new build,
it leaves proven, already repaired feedback out of the brief. A reminder whose
feedback is entirely covered settles without a builder. A reminder that also
names a queued review does not add the repaired review back to that batch.
Receipts without a published commit and unreadable history leave feedback
eligible for another repair. A rebase can cause extra repairs: feedback from
each prior repair whose published commit was rewritten can become eligible
again. A revert commit leaves the published commit in the branch history, so
the original repair still counts.

The controller can read ledgers from before review batching. Older controllers
cannot resume repairs from the new ledger state. Finish open PR repairs before
downgrading and use a ledger compatible with the older controller.

**Offers and limits (#2478).** A repair offer spends one of its three attempts when its turn starts, not when it is queued. A delivery has one live offer at a time.
- An offer lost before its turn starts is offered again without a charge, up to three losses. An offer that the channel queue or the poller's turn budget refuses was never queued, so it is offered again and counts nowhere.
- A base that moves while the offer waits, or during the turn, does not stop the repair. Admission requires the live tip to descend from the offered one, derives the source again there and records that tip. A CI order records the base of its edit limit instead; Worklink merges the live tip before it builds. One exception: if the base moves while `pr_changes_requested_stale` reads its diff, that call is deferred and the attempt stays charged. A second call in the same turn uses the new base.
- A head that moves while the offer waits ends that offer. The turn follows the PR to its new head for review only, or the event is dropped with a reason. Either way the offer is returned: it spends no attempt and is not a lost offer, and a later poll retires the delivery as `refused_stale`. A read that GitHub does not answer is repeated up to twice, after 1 and 3 seconds; failed tries and waits together may take 10 seconds. If GitHub still does not answer, the event keeps its old head and the attempt is charged. If GitHub answers again by the checkout before the turn, that checkout and `worklink_run` are refused because the head moved; if not, the turn ends before the model runs, with `github_unreachable`. A later poll that can read the PR retires that delivery too.
- A turn that cannot verify the live base (unreadable or rewritten), in `worklink_run` or in the checkout of a CI repair, gets its attempt back and counts one refusal, up to three. After a refused `worklink_run`, the same turn can try again once the base can be read. After a refused checkout it cannot, because a turn gets one checkout: the delivery is offered again instead. Between turns, a poll that cannot read the base just asks again at the next poll, and a verified rewrite retires reviewer feedback.
- A turn that resource pressure sheds gets its attempt back and counts nowhere, however often it asks. It keeps the delivery until it ends, so it can still settle it until the expiry that its offer had: with `no_job` or `attach_only`, or with `code_change` once pressure allows. After that turn, no poll offers the delivery or gives it up while pressure would shed it again. The 24-hour clock stands still under pressure, up to the next claimed offer: a poll that sees no pressure starts it again, also if it cannot offer the delivery, and a later poll under pressure stops it again. A parked request for changes ends as `refused_stale`, or its order is refused, once the same reviewer has approved the head or requested changes again, or the request was dismissed. The delivery keeps the base that its first offer proved for a requested change, so the repair does not depend on how long the head samples from around the review are kept.
- After a rewrite that keeps the offered base, an admitted CI order continues while a review order is refused; a rewritten base makes `pr_changes_requested_stale` wait for the 24-hour expiry.
- Reaching a limit, or the 24-hour expiry, ends the delivery with one operator-visible `pr_remediation_delivery_gave_up` event. Its `reason` is `attempt_limit`, `lost_offer_limit`, `base_refusal_limit` or `expired`.

**Keeping PRs current (owner decision D6).** Mergeability triage covers the bot's own PRs and PRs that Worklink published under `MIMIR_FACTORY_PUBLISHING_IDENTITY`. Who does what:

| Step | Actor | What it does |
| --- | --- | --- |
| Trigger | github-poller mergeability reconciler | Emits `pr_mergeability_rebase` for a clean PR behind its base, when strict required checks or `base_update: always` require an update. Emits `pr_mergeability_conflicting` for a conflict. |
| Triage | Review-only, owner-routed poller turn | Inspects and reports, then may settle its candidate with `worklink_run` `code_change`. It has no write scope and does not choose how the PR is updated. |
| Admission | Server (`prepare_pr_remediation_delivery`) | Records the base update from the bound triage kind: `update_branch` (behind) or `merge` (conflicting). It also records the dispatch-verified live base tip as `base_oid`. |
| Owner | Worklink PR owner in the protected ledger | Holds the order. The drain (controller) acts on it. |
| Behind | Controller | Calls GitHub `update-branch`; no builder, gate or CAS. |
| Conflicting | Builder, then controller | The builder merges `base_oid`; the controller verifies, gates and publishes. |
| Publish | GitHub (behind) or controller CAS (conflicting) | Parks the owner for hosted CI on the exact new head, as for any remediation. |

Behind (`update_branch`). The controller:
1. requires the live PR at the trusted head;
2. re-attests ownership (`handoff_attested`, including basis `publisher_author`);
3. verifies the push destination (`push_target`);
4. re-checks the live base tip (`base_tip`) against `base_oid`;
5. calls `PUT /repos/{owner}/{repo}/pulls/{n}/update-branch` with `expected_head_sha` pinned to that head.

GitHub refuses the call if the head has moved. Only the observed result counts: the new head must descend from the pinned head through trusted, authenticated push activity and contain `base_oid`. The controller then comments and parks for CI.

If GitHub refuses the first request (422, 409, 403) while the head is unchanged, nothing was queued and the PR is unchanged. The owner returns to the FIFO, charged, and stays retryable within its three generations; it is never routed to a builder. An accepted or unknown request (5xx, rate limit or transport) that is not observed yet stays `publishing` and is resolved from its record, as below. A later generation recognizes a late-landing update by the same proof instead of updating again. A head moved by anyone else settles `stale` (`pr_head_moved`), so a new triage binds it.

Conflicting (`merge`). The controller:
1. re-checks the base tip before spending a builder;
2. fetches the exact `base_oid` into its mirror and makes it reachable in the builder checkout, like a moved-head commit.

The builder is told to `git merge --no-ff <base_oid>` and resolve every conflict, keeping both sides' intent. `_build` refuses a candidate that does not contain `base_oid` (or the start head) or that adds conflict markers. The exact candidate then passes the gate. The controller re-checks the base tip and publishes with the conditional full-ref CAS (`push_existing_pr`).

A moved base re-derives. Both paths re-check the live base tip immediately before their effect: the `update-branch` call or the CAS. If the base has moved past `base_oid`, the owner settles `stale` (`base_moved`) without publishing. The poller's bounded mergeability triage then admits a new order against the new tip. No poller write scope is reopened.

**PR repair keeps its base current (#2414).** Review and CI orders carry no base update. Before the builder runs, the controller reads the live base tip, fetches it, and requires it to descend from the order's verified `base_oid`. If the PR head does not contain it, the controller merges it when it merges cleanly; otherwise the builder merges it first. Before the CAS the controller re-reads the tip. A tip that moved again is verified the same way and merged, and the exact result is re-gated, within the same three-attempt bound as a moved head.
- Base history that no longer descends from the last verified tip settles `stale` (`base_rewritten`).
- An unobservable tip defers.
- Under a frozen CI edit limit, the candidate is measured against a plain merge of the base, so only the builder's own edits count. A conflict resolution outside the limit still refuses.

**Every send is recorded and resolved, never rebuilt.** This covers both the CAS push and the update-branch call. The order is fixed:
1. Local preparation: the publication checkout and its private Git metadata.
2. The protected record (stage `sending`). It holds the candidate or expected head, the gate evidence and any merged base.
3. The live base check, as the last step before the send. A moved base is merged and re-gated for PR repair, and settles for a base-update order. Either way the record is marked `withdrawn`.
4. The send.

Afterwards:
- An acknowledged push, or an update proven on the PR, is `acknowledged`. The controller posts one idempotent report, records the published head with its evidence, and parks CI. It needs no PR read.
- A definitive refusal (the lease, or the provider) is `rejected`, and the owner may be readmitted.
- An unknown outcome, a crash, or an update not yet observed or proven stays `publishing`, and orphan recovery observes it again each cycle. Only positive evidence causes a transition:
  - **Landed:** the candidate, or our verified update, is on the PR or its branch, or is contained in a later head that was fetched exactly. Recognized from the protected record, never as a foreign move.
  - **Cannot land:** the PR is closed, or the authoritative branch tip (Git refs, not the PR's possibly lagging head) moved off the conditional head without our effect. The owner is readmitted.
  - **Still at the old head after `SEND_SETTLE_SECONDS`:** a resend is a new write. It rechecks the admitted head branch, the destination and the applicable base commit. The review batch's base-branch check applies to combined builds. As in the first send, the base commit is read last: after attestation, destination, checkout, capture and the resend's record, immediately before the write. If that read refuses, nothing is written and the earlier send's record is kept as it was, never withdrawn, because that send may still land.
    - A push resend repeats the recorded candidate with the same lease. Git checks the lease when it updates the ref, so at most one of the original and its resends lands, and none can once the branch leaves the conditional head.
    - If PR repair's base moved, the candidate gated against the old base is never re-sent. The record is marked `superseded` and the owner is readmitted without charge. The next generation resumes from that candidate: it merges the verified new tip and re-gates the exact result, without rebuilding. The superseded send may still land. It is carried as a prior and recognized as ours wherever the owner observes the head: at generation start, when a later send is resolved, and before the owner settles.
    - A base-update order whose base moved settles `stale` (`base_moved`), as above: nothing is sent against a base the order did not verify. The successor order's own proof recognizes a late landing of the earlier send.
    - GitHub queues an accepted update-branch and documents its `expected_head_sha` check only when the request is made, not when it is applied. While the send is pending, Worklink does not replay a request known to have been accepted. Only its landing, a moved head or base, a closed PR, or the send's deadline resolves it. A request whose answer was unknown is replayed, pinned to the same head, until GitHub accepts one.
    - The answer to a resend never resolves the earlier send, which may still land. Accepted, refused or unknown, the owner stays `publishing`, with no charge and no readmission. Nothing is rebuilt. Only conditional pushes have the at-most-once guarantee from the shared lease. GitHub `update-branch` can apply twice; see [known limitation 9](#duplicate-update-branch-application).
  - **Still at the old head at the send's deadline:** on a positive read at the conditional head, Worklink records `send_not_applied` without charge. A batch splits into standalone repairs; a standalone owner settles `stale` for fresh triage. The deadline is `CI_PARK_SECONDS` (6 hours) from the first send. A resend can still be in its short settle window at that deadline, so settlement waits for that window too. If the controller stops after recording the deadline outcome, recovery checks the candidate and prior sends for a landing before splitting. If an earlier update has landed by fresh triage, the new order's own proof recognizes it as ours, with one report and no second request. If it is still queued, the new order may submit another request.
- An unavailable or lagging read, or a failed fetch of an observed head, can keep the send pending past its deadline.

<a name="duplicate-update-branch-application"></a>

**Known limitation 9: Duplicate update-branch application (owner ruling 2026-12-17).**
GitHub can apply two `update-branch` requests if an earlier one is still queued
when Worklink replays a request whose answer was unknown or when fresh triage
submits another request after the 6-hour deadline. With the base unchanged, the
second application has nothing to merge; otherwise it merges the newer base tip.
Either way CI re-gates the result.

A lagging PR read that trails the owner's own published head is corrected by the branch tip at generation start and in parked-CI observation. It is never taken as a rewritten head or a move. A parked owner whose reads are unavailable stays parked until the next cycle or the 6-hour park deadline. An attached review that could take over waits past that deadline until the branch tip can be read or the review expires. A repair with green CI waits until the tip can be read.

**Retry budget.** The bounded generations count the repair's own failures, such
as a failed combined build or gate, red CI on its candidate, a commit-policy
refusal, or a retryable provider refusal of an update. Worklink charges those
failures even while an earlier push is unresolved. The same reviews keep
ownership until the earlier send is seen to have landed, can no longer land,
or expires on conclusive evidence. A landing is finalized as a publication;
otherwise, once the send is resolved, a waiting refusal can stop a repair or split a batch.
A refused resend is never charged. A provider outage, an unreadable PR, base or
tip, CI that never reports, or a crash retries on a later poller cycle without
spending the budget.

If the commit step finds a new secret-shaped value in staged changes or too
many new untracked files, the controller stops before committing the changes.
Commits that the builder made itself are checked for such values before the
candidate is kept, including values that a later commit removes. The check
covers file contents, new or renamed file names, commit messages and the other
commit metadata. Ordinary issue builds go through the same check before every
push; there a refusal blocks the publication.
The PR comment and the next builder brief name the check and show a bounded,
escaped file name where safe. They contain no matched value or matching
pattern. The brief tells the builder to use plain dummy values or construct
synthetic fixtures at runtime, or to remove unnecessary new files. The next
attempt uses a fresh checkout and goes through the same commit checks. After
three charged failures a standalone repair stops; a combined repair falls
back to standalone orders as usual. An executor that does not answer, or Git
that cannot run at the commit step, does not spend an attempt. Any other failed
commit stops a standalone repair and spends an attempt of a combined repair,
because the same change can fail again every time.

**Retirement.**
- **The flag:** `MIMIR_PR_WRITE_RETIREMENT=1`, from the controller environment only, retires the legacy PR write path; unset or `0` is the soak.
- **Migration:** run `mimir cultivate pr-retirement migrate` with the flag set. It refuses while a legacy writer is live, then preserves every lease, recovery bundle, pending wake and draft archive under `<lease root>/.retired/<epoch>` as a verified bundle plus an archive.
- **The marker:** it lives in protected pr-control storage and binds the lease root and `<home>/state/pr-lease-drafts` by path and by a private identity token stored in each root. Only `migrate` creates a token.
- **Startup** refuses before any producer when the flag and marker disagree, or a root is unset, missing or different. It also refuses when a root's token is missing or changed (recreated), or when its token file is not controller-private. Inode renumbering alone does not refuse. A root record without a token is invalid and is never adopted. See [pr-checkout-recovery.md](../pr-checkout-recovery.md#legacy-pr-write-retirement-mimir_pr_write_retirement).
- **When retired, these are fenced:**
  - scope issuance (remediation scopes become review scopes);
  - the typed write tools, and `repo_test`/`repo_exec` on a write scope;
  - legacy write admission and cached write leases;
  - bundle and draft retention, and the wake sink.
- **Still usable when retired:** review checkout, disposable review execution, the forge tools, factory retention and the Worklink path.
- **Rollback:** `mimir cultivate pr-retirement rollback` (flag unset) restores legacy writes in a fresh epoch. Leases from earlier epochs stay refused, and every later `migrate` mints a new epoch. `mimir cultivate pr-retirement list` is read-only.

## 7. Operator runbook

Slice 1 is intentionally operator-invoked. The executor is deterministic
plumbing around an external coding CLI; use it for small, well-scoped ready
leaf issues with explicit acceptance criteria and review criteria.

### Prerequisites

#### Test scratch on a separate filesystem

Set `MIMIR_WORKLINK_GATE_TMPDIR` in the controller's service environment to an
absolute directory on the filesystem intended for test scratch. Provision it
before starting Worklink: it must already exist, be owned by the `worklink`
worker uid, and have mode **0700** (no group/other permissions or special mode
bits). A missing directory, wrong owner, or wrong mode refuses the gate with a
configuration reason; Worklink does not create, chmod, or fall back from an
invalid configured directory.

The intended mimirbot deployment is an operator-provisioned **tmpfs mount** at
this location, visible at the same path to the controller and root executor,
with mount ownership/mode set to the worker uid and 0700. For example, provision
`/run/mimir-worklink/gate-scratch` as tmpfs and set
`MIMIR_WORKLINK_GATE_TMPDIR=/run/mimir-worklink/gate-scratch`. Size the mount for
concurrent test gates; tests can create substantial temporary data. The mount
and service setting are deployment configuration.
Rebuild and restart the root executor with the matching controller release;
the combined daemon/bounded-output/gate-scratch/session-tree-read/attempt-delete
contract uses executor protocol v19
(`worklink-executor-v19-session-tree-activity-attempt-delete`).
Completed leaf checkouts are deleted by the executor through an anchored,
symlink-safe walk of that one attempt, including worker-owned content. The
controller has no local deletion fallback; failures are logged while claim and
run-state cleanup continue.

Each run gets its own derived scratch tree under that directory. The gate's
`TMPDIR` points at the tree and pytest's `--basetemp` at its `pytest/` child, so
pytest resetting basetemp cannot delete other temporary files. The worker
creates the tree after dropping privileges. Failure retention still exports
bounded scratch artifacts to the existing transcript/evidence destination,
and cleanup runs under the worker identity. JUnit reports, pytest report cache,
gate output, evidence, artifacts, and their retention locations stay where they
were. With the variable unset, existing scratch paths and environment behavior
are unchanged.

Factory completion tests use the same closed worker environment as leaf gates,
including `PATH=/usr/local/bin:/usr/bin:/bin`, never the controller's PATH.
Provisioning installs toolchain commands (including `uv`) in `/usr/local/bin`.
The factory launcher's controller CLI PATH is a separate control-plane contract;
completion tests do not inherit it. Executor tests explicitly model the worker
installation layout rather than depending on CI-host tool directories.
If at least 95% of tests error and at least 95% of the observed error phases are
setup, evidence records an environment failure with the first setup error.
Oversized JUnit reports remain diagnostic-only (`report_error: junit_oversize`):
bounded header/error data may still identify the environment failure, but cannot
supersede the command's verdict. Retention saves a prefix limited to 20 MB or the
remaining artifact budget (reserving manifest space), whichever is smaller, with `junit_truncated` in the
manifest and `retention_truncated: true`; oversize is not a retention write error.

#### Checkout and tools

- Provision a dedicated clone for `WORKLINK_REPO`; do not use the checkout from
  which an editable Mimir controller runs. `mimir worklink run` requires either
  `WORKLINK_REPO` or an explicit `--repo` and never falls back to cwd. Point
  `--home` at the agent home that owns Chainlink and Worklink state
  (`/mimir-home` in production).
- The Chainlink tracker must have an agent identity for the executor. If lock
  claims fail with a missing-agent/identity error, initialize it once from the
  Chainlink repo: `cd /mimir-home && chainlink agent init mimir-worklink`.
- The issue should be an unblocked leaf, not a vague parent. Worklink expects
  concrete acceptance criteria plus review criteria; the prompt renderer passes
  those to the backend, and the evidence gate only checks observed mechanics.
- Configure opencode arguments and permissions in `<home>/worklink.yaml`. The
  backend is **not process-confined** on `local_subprocess`; see §5's trust
  model before using Worklink on sensitive issues or enabling autonomous dispatch.

Minimal current config shape:

```yaml
defaults:
  backend: opencode
  compute_backend: local_subprocess  # the only built-in compute substrate (#832)
  timeout_s: 1800
  test_command: "uv run pytest -q"
  base_branch: main          # checkouts cut from + PRs target this branch

backends:
  opencode:
    bin: opencode
    # Replaces the built-in Mimir-repo list: ["git *", "uv *"].
    # OpenCode evaluates the last matching pattern. Worklink always installs a
    # leading "*": deny rule, then these grants; "*" itself is rejected.
    bash_allowlist: ["git *", "uv *"]
    args: []                 # Worklink injects the configured model and --dir
  feature_factory:
    entrypoint: /opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js
```

The `compute_backends:` stanza is not needed in normal configs — it is only
required to add a future isolated substrate (a docker-sibling broker, ECS
RunTask, k8s Job) without changing the orchestrator. Unknown compute-backend
names fail clean at config-load time; `local_subprocess` is the only built-in.

### Dry run

Before a first real run on a new issue shape, render the work order without
claiming or spawning the backend:

```bash
mimir worklink run <issue-id> --home /mimir-home --dry-run
```

A dry run is a prompt/config validation step only. It does not create a claim,
checkout, evidence bundle, branch, or PR.

### Real run

```bash
mimir worklink run <issue-id> \
  --home /mimir-home \
  --test-command 'uv run pytest -q <focused-tests> --tb=short'
```

Expected success output is shaped like:

```text
worklink #433 attempt 1: completed review-ready PR https://github.com/.../pull/645
evidence: /mimir-home/state/worklink/evidence/433-1.json
```

On success Worklink should leave the Chainlink issue labeled
`worklink:review`, write an evidence bundle under
`<home>/state/worklink/evidence/`, write a backend transcript under
`<home>/state/worklink/transcripts/`, push `issue/<id>-a<attempt>`, and open a
GitHub PR. The normal review/merge path still applies; Worklink does not make
its own PR trustworthy.

### Evidence inspection

Evidence is executor-observed, not backend self-report. Inspect it directly:

```bash
jq . /mimir-home/state/worklink/evidence/<issue>-<attempt>.json
```

The load-bearing fields are:

- `status`: `completed`, `failed`, or `blocked`.
- `files_changed` and `diff_stat`: collected with git by the executor.
- `commands`: observed command summaries, including diff/status checks.
- `tests`: the exact test command, exit code, and captured summary.
- `transcript`: path to the backend JSON transcript outside the checkout.
- `pr_url`: review PR if the evidence gate passed.

Do not treat a backend's prose as evidence when these fields disagree. Empty
diff with a nominal backend success is demoted to failure.

### Recovery and cleanup

For the current mimirbot migration, first stop new dispatch and let in-flight
claims finish (or stop them through the normal verified Worklink stop path). Clone
the configured Mimir origin as the controller account into a persistent path such
as `/var/lib/mimir-worklink/base/mimir`, configure that path as the inventory root,
set `WORKLINK_REPO` to it, and keep `MIMIR_SOURCE_DIR=/workspace/mimir` while the
controller remains an editable checkout. Restart only after startup validates the
new root and origin. Existing attempt checkouts retain their own Git directories
and recorded base path; do not move them mid-claim. Retained completed/failed
checkouts may be pruned after the switch by the old-path cleanup procedure. A host
that has never had a base must be provisioned with this clone before startup;
Worklink does not guess a checkout or clone destination on first use and fails
closed when `WORKLINK_REPO` is absent.

### Unresolved leaf claim admission

An ordinary leaf admission journals the tracker send boundary before
`chainlink locks claim`: the protected `claim-intent-<issue>.json` moves from
`prepared` to `sent`. The journal also records the issue's lock-table entry as it
was just before the send. A reply that Git contention explains is a refusal with
no effect, and admission re-prepares and retries. Any other non-zero reply proves
nothing either way, so admission re-reads the lock table
(`chainlink locks list --json`) and the issue's claim comments
(`chainlink issue show <issue> --json`). Then:

| Re-observed evidence | Outcome |
|---|---|
| No reservation for the issue held by our Chainlink claimant (none at all, or another claimant's), and the latest claim comment is the one admission prepared against | No effect: the journal re-prepares and settles. The run ends as an ordinary failed claim (`worklink_claim_failed`, recorded like any lock fault), and the leaf stays `worklink:ready` for a later dispatch. |
| Our claimant holds a reservation with a `claimed_at`, no reservation existed before the send, and the latest claim comment is unchanged | Confirmed: the reservation is recorded exactly as an acknowledged claim (including its lock identity) and the claim proceeds. |
| Anything else | Unresolved: the journal stays `sent` and the run is refused `protected_admission_recovery_required`. |

The claim comment is posted only after an acquired reservation, so it is never
part of a claim send's footprint. Partial evidence is never guessed. These cases
are unresolved:

- a claim comment that appeared since preparation, with or without a reservation;
- our reservation, when it already existed before the send or the before-send
  table was unreadable, because it cannot be attributed to this send;
- a reservation with no identifiable holder or `claimed_at`;
- an unreadable or unexpectedly shaped lock table or issue.

A failed `locks steal` (sent only after the claim reported that our claimant
already holds the lock) is not re-observed in flight. It stays `sent`, and the
same recovery applies.

Automatic retries (`mimir worklink run <issue>`, `--reattach`, the ready-queue
poller) keep refusing a `sent` journal; they never infer its outcome. The refusal
names the recovery command, which the CLI prints as `next:`:

```bash
mimir worklink reconcile-admission <issue> [--home <home>]
```

Run it once `chainlink locks list --json` and `chainlink issue show <issue> --json`
succeed. Under the issue resource lock it re-observes with the same rules. An
absent claim settles the journal and clears the claiming pointer. A present one
is recorded and rolled back like any aborted admission: the exact reservation is
released and labels, attempt budget and the dispatch waiter are restored. Either
way the leaf can be dispatched again. If the evidence is still partial, the
command refuses and changes nothing. Make the tracker unambiguous first. For
example, release our own unattributable reservation with
`chainlink locks release <issue>` after confirming no worker holds the issue,
then rerun the command. The same command replays any other retained admission
exactly as `mimir worklink run` would, but never claims or starts work. This
covers a `sent` journal whose reply was lost, not refused.

### Parking and resuming a factory run by hand

The controller parks a run itself when its budget is nearly spent
(`park_for_reason`), and that is the path to prefer. `scripts/factory_park.py`
and `scripts/factory_resume.py` cover the case where an operator needs to park
sooner — to preserve an approved spec, an approved decomposition and slice
reviews that a budget kill would otherwise sweep. Resume recomputes the deadline
from the monotonic clock on entry, so a resumed run gets a full budget again.

```bash
scripts/factory_park.py --run-id chainlink-1783 \
    --sandbox  <checkout>/.factory-sandboxes/chainlink-1783 \
    --home /mimir-home --launcher <factory.js> \
    --controller-pid <PID> --reason "parked to preserve slice reviews"
```

Two constraints are not obvious and are enforced rather than documented alone:

- **The controller is stopped first.** The controller's own park is race-free
  because it cancels a handle it owns and never sees an unexpected exit. Killing
  the supervisor or driver underneath a live controller gives it exactly that:
  it runs its failure path, writes `failed` to the retained record, and races the
  park's own reconcile. `--controller-pid` is required; pass `none` to assert the
  controller is already gone, which is verified rather than assumed.
- **The snapshot belongs to the checkout, not the sandbox.**
  `observedParkSnapshot` derives the operator root as `dirname(dirname(repo))`,
  so a published snapshot lives at `<checkout>/.factory/.parked/<run-id>`.
  Publishing into the sandbox's own `.factory` produces a byte-correct snapshot
  the factory never acknowledges, and `factory status` reports
  `park_snapshot: null`.

A park archives the verified clean-park evidence under
`<home>/state/worklink/clean-parks/<issue>-<attempt>.json`, releases the
Chainlink claim the stopped controller held, and clears `worklink:in-progress`.
The archive is written and read by the controller's effective uid: **run
`factory_park.py` as that same uid**, not root or another operator account.
A different owner fails the archive reader's uid check and receives no credit.
This is not a shutdown-abort marker and does not spend the bounded shutdown
allowance. Credit is archived first, then the lock is released, then the label
is cleared, so a partial release leaves durable credit for reconciliation.
It deliberately does *not* add `worklink:ready`: resume requires an explicit
human dispatch, not automatic requeueing.

Before stopping anything, the script validates ownership, retained identity,
canonical paths, archive-directory safety and the projected attempt budget.
The projection must discount this claim, not an unrelated charged claim; an
already shutdown-forgiven claim refuses before stop. Unpredictable publication
IO failures are reported as controlled park errors with the claim still held.
On an already-parked run, only an explicitly already-discounted and released
claim or an archived-and-released claim is "nothing to do". A shutdown-forgiven
claim whose lock is still held reports the interrupted release rather than
silently claiming reconciliation. Other preflight errors propagate; an
archived-but-held claim can finish its interrupted release.

`attempts_used` discounts matching verified archives by
`(issue_id, attempt, agent_id, claimed_at)`. The parked record and canonical
snapshot are checked at publication; later accounting reads only the durable
archive, so deleting the checkout or snapshot cannot revoke credit. Clean parks
(including controller idle/budget and decision parks) have no credit cap, but
crashes and unverified parks remain charged. Actual shutdown aborts still use
`ShutdownAbortRecord` with `MAX_SHUTDOWN_ABORT_FORGIVENESS = 2`, unchanged.
The attempt *ordinal* still advances to avoid checkout/branch/evidence collisions.
Budget diagnostics report only clean-park discounts not already covered by
shutdown/other forgiveness, using the same accounting view as admission.
Recovery may complete an absent archive only for the unique prior claim matching
the retained attempt and an already-persisted parked observation, preserving its
original observation time. Missing or ambiguous historical evidence stays
charged. Observing an old park during recovery never credits the new resume
claim; a resume that crashes before leaving needs-human consumes its budget.

Without the release the next dispatch is refused, by a
path worth stating because it is indirect: the chainlink CLI treats a same-agent
re-claim as idempotent success and prints "You already hold the lock" with rc=0,
and `claim_issue` uses that exact string to decide whether to run its
duplicate-liveness guard, which then finds the stopped controller's own heartbeat
comment still fresh and returns `duplicate_run_live` for the whole
`duplicate_freshness_s` window (600s by default). A released lock is claimed
outright, so that branch is never entered. If the release fails the park still
stands, and the script exits 3 naming the command to run.

A park also reconciles mimir's retained record to `controller_phase=parked` with
an observed `needs-human` status. That is not bookkeeping: `_attempt_is_active`
reads mimir's last observed status rather than the factory plane, so a record
left reading `running` behind a dead process is eligible for cleanup after the
resumable retention window, even while the factory itself reports a parked run.

Resume is a preflight plus a dispatch, and deliberately does **not** call
`factory resume`:

```bash
scripts/factory_resume.py --run-id chainlink-1783 \
    --sandbox <checkout>/.factory-sandboxes/chainlink-1783 \
    --home /mimir-home --launcher <factory.js> --repo <controller repo>
```

mimir's recovery path performs the whole transition as one operation — it
requires the retained process to be verifiably dead, steals or claims the
session lock using the *recorded* session, resumes, verifies the result is owned
and running with a recovery `next`, releases the retained lock and verifies it
is absent and ownerless, validates the recovery binding, relaunches in a fresh
OpenCode session and enters supervision. The adapter claims through Step 0
from `status.next`, and supervision persists the new lock owner for subsequent
heartbeats and recovery.
Unparking from outside spends the `needs-human` transition that path is gated on,
after which it refuses the run with `factory resume requires current status
needs-human` and the attempt is lost. So the script reports which recovery
preconditions hold, refuses with the specific one that does not, and then hands
off to `mimir worklink run-epic <issue> --autonomous`.

### Finishing a run after a Gate 3 NO-GO (factory 0.12.1)

A run can park at `needs-human` with every slice merged when Gate 3 (`pre_pr`)
returns NO-GO and its remediations are spent: `factory remediate` refuses at the
limit, and publication refuses the NO-GO. Epic #1949 ended this way and its PR
(#2408) had to be opened by hand. Factory 0.12.1 adds two operator commands for it.
Choose one:

- **`factory grant-remediation <run> --reason TEXT --session ID`** adds one
  remediation to the limit (2 plus the number of grants). Use it when the
  validator's finding is real and the factory should fix it. A remediation can
  still open only before Gate 3 opens.
- **`factory override-validator <run> --reason TEXT --session ID`** keeps the
  NO-GO on record and lets publication accept it. Use it only when you have judged
  the finding and decided to publish anyway. The PR leads with "Published over
  validator NO-GO by operator override", followed by the findings, the judged head
  and your reason. A commit after the verdict, or a new verdict, voids the override.

Both are operator decisions. The factory has no operator identity to check, so
nothing but WORKFLOW.md stops a driver from running them. Run them yourself, only
on a parked run, and always give a reason that names the finding.

Both commands require the run parked at `needs-human` and a `--session` that holds
a fresh lock. Use the same lock steal and release as a repark, as the `worklink` user:

```bash
docker exec -u worklink mimirbot env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/nonexistent sh -c '
  cd <checkout>/.factory-sandboxes/<run-id> &&
  F=/opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js &&
  node $F status <run-id> --json &&                              # status needs-human, remediations {opened, limit, granted}
  node $F lock <run-id> steal --session operator-<date> &&
  node $F grant-remediation <run-id> --reason "<finding and why>" --session operator-<date> &&
  node $F lock <run-id> release --session operator-<date>'
```

For an override, use `override-validator` in place of `grant-remediation`. Then
resume the run through Worklink as in the section above
(`scripts/factory_resume.py`, then `mimir worklink run-epic <issue> --autonomous`).
Never resume it with `factory resume` directly.

### Leaf publication fence and manual reconciliation

Leaf publication uses **coordination**, not GitHub-side idempotency: exclusive
creation of `<MIMIR_HOME>/state/worklink/publications/<issue-id>.json` fences
push/PR creation across processes sharing the same Worklink home. The record
contains `issue` and `attempt`; both the file and its parent directory are
fsynced before publication. After acquiring the fence, the controller scans
all `<MIMIR_HOME>/state/worklink/evidence/<issue-id>-<attempt>.json` files, not
just the latest attempt. Any recorded `pr_url` blocks another publication.
The evidence directory is created if absent; unreadable or corrupt evidence
still fails closed. Controllers using different homes are not coordinated.

The trade-off is availability: the intent is removed after a failure before
PR creation starts, or after completed PR evidence is durable. Once PR creation
starts, an ambiguous result, cancellation, or process death can retain the
intent indefinitely. There is no TTL-based release: claim expiry, a nonzero
`gh` exit, or a missing `pr_url` does not prove that GitHub created no PR.
Empty/corrupt intents also block rather than being overwritten.

The marker is not the only fence. Before the PR request, the controller also
records the attempt's pending PR open in the protected PR control ledger
(`<home>/.mimir/cultivate/pr-control`). Recovery adopts a PR it observes for
that request, and retires a request that was never sent; a sent request with no
observable PR stays fenced ("provider effect is unresolved; keep leaf
publication fenced"). Deleting the marker does **not** release that ledger
entry. `mimir worklink status` names the remedy that applies: the ledger's
pending request and its release command, or, for a marker with no protected
request, the marker's exact path.

Operator reconciliation (manual; no automatic stale-intent deletion):

1. Pause dispatch for this leaf and confirm the original controller, any
   replacements, and their publishing subprocesses have stopped. Releasing a
   Chainlink claim alone is insufficient. Keep the intent in place while
   investigating; preserve copies of it, all attempt evidence, and transcripts.
2. Read the intent's attempt and inspect **all** matching evidence and
   transcripts under `<MIMIR_HOME>/state/worklink/`. Identify the actual remote
   repository and every attempted branch/head; do not infer publication from
   the most recent evidence alone.
3. Query GitHub for PRs in **all states** for those branches, and verify the
   repository, base, head, and issue association. An open or merged PR means
   the leaf has published: continue with that PR, do not dispatch a new one.
   Reconcile its URL into the correct attempt's durable evidence, preserving
   the other fields and observed validation; never fabricate passing evidence.
   If completed evidence cannot be safely reconstructed, retain the intent
   and keep the leaf blocked. Only after a durable `pr_url` barrier exists may
   the operator remove the exact intent file.
4. If GitHub shows **no PR was created** and all publishers are stopped,
   release a protected pending request with
   `mimir worklink release-publication <issue> --attempt <n> --no-pr --reason "<why>"`.
   Under the issue lease, the PR-open lock and the ledger lock it requires the
   attempt's exact claim to be quiescent (no Chainlink lock, no live run,
   factory, worker or session state) and an authenticated, complete GitHub
   listing with **no PR in any state** (open, closed or merged) for the
   attempt's head repository and branch. It then removes the exact marker and
   the attempt's retained claiming pointer, writes the
   `worklink_publication_released` event and a `WORKLINK_PUBLICATION_RELEASED`
   Chainlink comment (with `"no_pr": true` and the head branch), and commits the
   discarded ledger entry; the next attempt publishes normally. It refuses,
   changing nothing in the ledger, on any listed PR, a failed or incomplete
   listing, a live or changed claim, or a marker naming another attempt; a
   refused retry is safe. A marker with **no** protected pending request (for
   example an empty or corrupt intent) is cleared by removing that exact file,
   after recording the verification in Chainlink. Never clear the publications
   directory wholesale. If GitHub is unavailable or the outcome is ambiguous,
   leave the fence and the leaf blocked.
5. A closed-unmerged PR requires an explicit decision not to resume that PR.
   After verifying its state and preserving the records, release it with
   `mimir worklink release-publication <issue> --attempt <n> --reason "<why>"`
   (without `--no-pr`), which verifies the exact closed, unmerged PR before it
   commits the release. Do not release an open or merged PR to force a retry.
   The release's record in the protected ledger is its commit point, and every
   reader (claim admission's review-ready check, the publication fence, CI
   recovery) honors that record. The
   `<MIMIR_HOME>/state/worklink/publication-releases/<issue>-<attempt>.json`
   marker is derived from it: once the ledger commits, the command reports
   success, and a failed marker write or interrupted cleanup is printed as a
   warning that rerunning the same command completes.

Current slice-1 recovery is manual:

- **PR remediation checkout lease:** never rebase inside a lease whose destination
  publication policy does not permit a force-with-lease push. Use `repo_merge` to
  merge `main` into the PR branch instead; this preserves a fast-forward push and
  lets a later turn reacquire committed or uncommitted lease work. Force-push
  approval remains turn-scoped, so any permitted rewritten push must be approved
  and published by the same turn that holds the lease.
- **Multiple pushes and cross-turn reuse:** a remediation turn may publish A and
  continue with B in the same lease. A later turn reuses that checkout when the
  live observed PR head is an ancestor of lease HEAD, even if recorded `head_sha`
  predates A; rebinding updates `head_sha` to the current scoped publication.
  Repository, origin, source root, owner, PR, destination, branch, and live-turn
  identity guards still apply. Missing live head objects are fetched and verified
  before ancestry classification; fetch or ancestry errors fail closed. Existing
  divergent history is never resumed: acquisition checks ancestry before renewal
  or rebinding. Lineage records clean local provenance, not publication; rebase
  recording is kept so same-turn tools can track agent-created unpublished work.
- **Stranded rebased PR lease:** acquisition retires it under the lease-root lock
  using the reaper's tombstone rename and live-path recheck, then creates a fresh
  lease at the scoped PR head. Only clean work with verbatim per-commit diffs
  matching published commits may be discarded (whitespace is significant).
  Stashes, extra local refs, ignored files or unique changes force preservation.
  Source heads/tags copied by the local clone are exempt when the ref name and
  object ID match the source, or the same ref name still exists in source and
  its old tip is reachable from current source refs or published origin history.
  New ref names and lease-only objects remain protected. Recovery writes a
  verified incremental bundle (`--all HEAD --reflog --not --remotes=origin`);
  incremental mode requires a ref tip (including HEAD) outside origin history.
  When all ref tips are origin-reachable, it writes a full bundle including
  reflog-only commits instead: those commits alone cannot supply the advertised
  tip Git requires for an incremental bundle. Recovery also writes a checkout
  archive including Git metadata but excluding
  `.git/objects`, a binary patch and a local
  `refs/worklink-lease/<pr>/<recovery_id>` ref in the source repository. These
  recovery refs are never pushed. The structured event, warning and checkout
  result identify the recovery artifacts for operator inspection. Failed
  preservation leaves the checkout untouched; active checkouts cannot be retired.
  Force-push approval remains explicit and turn-scoped; a fresh lease does not
  inherit any discarded lease's grants.
- **Recovery storage and manual cleanup:** `.recovery/` is not automatically
  pruned: unpublished work must not age out silently. Operators should monitor
  its disk usage, inspect each notice and recover or intentionally discard that
  work, then remove the matching bundle, `.checkout.tar.gz`, patch and any older
  `.worktree.tar.gz`, plus its source `refs/worklink-lease/<pr>/<recovery_id>` ref.
  Do not remove a recovery set until its work is independently verified as saved
  or intentionally abandoned. Incremental bundles require published origin
  prerequisites. To restore, extract the archive into a private directory and
  clone the recorded origin into a separate bare repository. Run `git bundle
  verify <bundle>` and `git bundle unbundle <bundle>` inside that bare repository,
  then copy its `objects/` into the extracted `.git/objects`. Import into the
  intact bare repository first: restored refs cannot negotiate a fetch or verify
  prerequisite reachability until their missing local objects are imported.
  If origin no longer has a prerequisite, retain the recovery set and obtain it
  from the source repository or backup before continuing.
- **Parked factory epic:** when factory ownership is the cause, run the factory's
  `amend-paths` recovery first, then relaunch the epic normally. The factory
  amends paths in-band on a running run, so this recovery is needed only
  when the run parked anyway. Worklink verifies the retained sandbox and resumes
  it in place with the retained session. A
  verification mismatch applies `worklink:blocked` and reports the sandbox; it
  does not claim a fresh attempt. Discarding the record requires the explicit
  `mimir worklink archive-factory-run <issue-id>` operator action.
- **Parked factory epic needing a PR-base fix:** after the fix lands on the PR
  base, the operator can merge that base into the parked run's integration branch
  and admit the merge with `factory sync-base <run> --merge-commit <sha> --reason
  <text>` before relaunching. This is an operator action, not a Worklink control.
  The merge must be between slices, before integration testing, have exactly two
  parents (the recorded integration tip and a PR-base commit strictly advancing
  the branch point), match a clean automatic `git merge-tree` result, and change
  bytes. Conflicts, hand edits, stale or off-base second parents, and no-op
  merges are refused. The command also refuses if the merge is not the
  integration worktree's HEAD, the integration worktree is not clean, or no slice
   has merged yet. Under slice scope a failed bootstrap or verify remains
   recorded and refuses. Under integration scope verify is deferred to Step 5.
  For cases `sync-base` refuses, preserve the sandbox and relaunch a new run to
  move the base; never rebase a factory sandbox.
- **Factory sandbox cleanup:** treat `.factory/<run-id>`, its plan, artifacts, and
  reviews like unpublished commits. Worklink does not sweep a parked, completed,
  failed, or unresumed factory sandbox. Removal is permitted only after the
  factory's own handoff terminalizes the run, fetches permitted local refs,
  archives and verifies the control plane outside the sandbox, and removes the
  guarded sandbox. If any handoff phase fails, leave the sandbox in place.

- **Backend/sandbox failure before useful diff:** read the transcript path in
  the evidence bundle or `<home>/state/worklink/transcripts/`, adjust
  `<home>/worklink.yaml`, and rerun only if the Chainlink comments/attempt
  state indicate the next attempt will use a fresh attempt number.
- **Claim lock left behind:** list capacity-consuming ids with `cd /mimir-home &&
  chainlink locks list --json`, inspect one with `chainlink locks check
  <issue-id>`, and release the executor's own known-stale lock with `chainlink
  locks release <issue-id>`. The Worklink TTL reaper also discovers lock-only
  claims and releases them after their structured claim heartbeat is stale. Use
  `locks steal` manually only after independent TTL/heartbeat evidence;
  Chainlink can report a fresh lock as stale when no heartbeat has been written
  yet.
- **Claims leaked before the lifecycle telemetry fix:** inspect
  `<home>/logs/events.jsonl` for `worklink_reattach_dispatch_failed`,
  `worklink_shutdown_claim_release_failed`, and `worklink_claim_reap_skipped`.
  Compare their issue ids with `chainlink locks list --json` and current
  `worklink:in-progress` issues. A `worklink_claims_reaped` event with
  `examined=0` means no stale claim was found; nonzero `skipped` counts identify
  why stale candidates remained among records discovered in that pass. Skip
  issue ids are bounded samples, so use the lock table as the complete inventory
  before manually releasing anything.
- **Concurrency-cap refusal:** the current refusal reports only active and cap,
  not the blocking lock ids. It should include a bounded id sample in a separate
  observability change; this fix leaves cap behavior and payloads unchanged.
- **Retained failed checkout/branch:** failed or blocked attempts are retained
  for autopsy under `.worklink/<issue>-<attempt>` with branch
  `issue/<issue>-a<attempt>`. Remove them only after evidence has been copied
  or is no longer needed. Successful attempts are cleaned up automatically.
- **Attempt/branch collision:** if reruns reuse `attempt=1` and collide with
  `issue/<id>-a1`, do not keep retrying. The current parser likely missed prior
  structured claim comments; file/fix the parser gap before trusting retries.
- **Stale async wake-up:** shell completion logs can report an earlier failed
  run after a later completed run. Compare Chainlink labels, the newest evidence
  bundle, PR state, and current branch state before rerunning.

### Closeout checklist for a Worklink leaf

1. Chainlink target issue has a `WORKLINK_EVIDENCE` comment and
   `worklink:review` label.
2. Evidence JSON validates the changed files, diff stat, test command, and exit
   code.
3. GitHub PR is open, mergeable, and green.
4. Normal review/merge has happened; only then close the original leaf issue.
5. Any manual intervention or rail gap found during the run is captured either
   in the slice postmortem or as a follow-up Chainlink issue.

### Runner-starved hosted CI

In `ci` gate mode, a cancelled Actions check is classified as `runner_starved`
using the head/repository-bound job API, not its conclusion alone. An unassigned
runner, no executed steps, or GitHub's “not acquired by runner” annotation is
infrastructure evidence; positive step-execution evidence keeps ordinary
cancellation/repair handling. Real failures alongside starvation are repaired
without including starved checks in the repair prompt.

`defaults.ci_starved_reruns` defaults to **2** (nonnegative integer; **0** disables
reruns). Worklink reruns the affected jobs, then keeps waiting within the original
`ci_wait_timeout_s` deadline. Seeing the same cancelled job again while GitHub
publishes the rerun does not issue another rerun. Waiting holds no local builder
slot. Events `worklink_ci_runner_starved` and `worklink_ci_starved_rerun` include
`check_name`, `run_id`, and `queued_duration_s` (null when timestamps are absent).

Exhaustion, unavailable reruns, or expiry while waiting after starvation ends as
**`ci_runner_starved`**, with the check names and queued durations in evidence and
the tracker comment. The issue receives `worklink:ci-runner-starved`, not
`worklink:blocked` or an automatic ready retry. An exact-claim
`WORKLINK_CI_RUNNER_STARVED` marker credits the attempt budget; attempt ordinals
still advance. The PR's draft/ready state, body, and branch are left unchanged.
After capacity recovers, the operator can rerun CI on the existing PR and decide
how to resume review or rearm the leaf.

### Transient GitHub reads during hosted CI

Worklink backs off and re-queries inconclusive GitHub reads within the current
head's CI wait. If the wait expires or the consecutive transient-read limit is
reached, the same attempt parks as `worklink:ci-waiting` (or retains its
runner-starvation hold). The scheduled reaper rechecks live CI on the published
PR; parking starts no new attempt.

If an older controller left a leaf `worklink:blocked` with a reason ending in
`operator action required: restore forge access and retry CI`, run on that
controller's Worklink home after upgrading:

```bash
mimir worklink reconcile-ci-checkpoint <issue-id> --home "$MIMIR_HOME" \
  --recover-transient-block "$WORKLINK_REPO"
```

Use the Worklink base repository for the affected PR. The command verifies the
latest quiescent attempt, the recorded transient block, and the protected
PR/head binding before restoring `worklink:ci-waiting`. The next reaper tick
rechecks that PR; omit `--recover-transient-block` to request an immediate
recheck. Recovery does not grant a new attempt or reopen the PR. The retired
controller's private publication capture and Actions rerun allowance are not
recreated; if checks fail, investigate or rerun them on the existing PR.

## 8. Configuration (`<home>/worklink.yaml`)

### Deploying the 0.7 migration to an existing home

`backends.feature_factory` changed shape. The retired `bin`, `args`, `ready` and
`reviewer` keys are now **rejected at config load**, which raises before any dispatch
runs. Worklink crashes emit no events, so an unmigrated `<home>/worklink.yaml` fails
*silently*: nothing appears in `events.jsonl` and the only trace is `run-<id>.log`.
Stale config of exactly this shape has already caused one full dispatch outage — the
retired `codex` backend block, 2026-07-30.

Edit `<home>/worklink.yaml` **before or with** the image rebuild:

```yaml
backends:
  feature_factory:
    # remove:  bin: node /workspace/feature-factory/src/cli.js
    # remove:  args: []
    entrypoint: /opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js
```

`entrypoint` may be omitted entirely when `MIMIR_FACTORY_ENTRYPOINT` is set; the image
sets it to the path above. This is an image-layer change, so redeploy with
`docker compose -p <project> up -d --build` — a plain restart does not pick it up.


```yaml
defaults:
  backend: opencode
  compute_backend: local_subprocess # the only built-in Worklink compute substrate (#832)
  timeout_s: 1800
  max_concurrent: 2         # cap on concurrent autonomous claims (poller + tool); CLI uncapped
  reaper_ttl_s: 86400       # >= 2 * timeout_s; backend + gates heartbeat; lower values warn + clamp
  factory_resumable_retention_s: 86400 # >= reaper_ttl_s; grace since last durable factory observation
  preserved_attempts_keep: 3 # unpublished attempts kept per issue as refs/worklink/<issue>/<attempt> (#2114)
  allow_autonomous_local_subprocess: false  # autonomy policy (#460, #832): autonomous dispatch
                            # refuses the unsandboxed local_subprocess substrate unless this
                            # is true. The operator CLI is never gated. See §6.5.
  test_command: "uv run pytest -q"
  max_review_retries: 3             # reviewer-requested rebuild attempts before blocking a leaf
  ci_starved_reruns: 2              # per check per pushed head; 0 disables reruns
  # Retained-but-INERT since #830 (integrated-epic runner removed). These parse
  # for back-compat but no code consumes them; safe to omit:
  epic_branch_prefix: "epic/"       # (inert) was the integrated-epic branch prefix
  tiered_review:
    # Glob patterns matched against any scope path with fnmatch; `**` is supported.
    # If set, this list REPLACES the framework defaults below; it is not merged.
    high_risk_scope_patterns:
      - "**/migrations/**"
      - "**/*migration*"
      - "**/schema.sql"
      - "**/*auth*"
      - "**/*oauth*"
      - "**/*credential*"
      - "**/*secret*"
      - "**/generated/**"
      - "**/*_pb2.py"
      - "*.lock"
      - "**/*.lock"
      - ".github/workflows/**"
      - "**/Dockerfile*"
      - "**/*.tf"
    high_risk_labels:
      - "risk:high"
      - "security"
      - "auth"
      - "migration"
      - "prod-data"
      - "generated-code"
      - "hotspot"
    multi_vote_reviewer_count: 3     # reviewer count for high-risk leaves

routes:                     # first match wins
  - repo: "SquashMerge/mimir"
    backend: opencode

backends:                   # ToolBackend adapters — WHAT builds
  opencode:
    bin: opencode
    args: []                 # -m/--model, --dir, and -- are backend-owned
  feature_factory:
    entrypoint: /opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js

# Backend blocked path: coding CLIs can deliberately route planner/human issues
# back to Chainlink by printing `WORKLINK_BLOCKED: <one-line reason>`. This is
# for design contradictions or missing prerequisites, not transient tool errors.

compute_backends:           # ComputeBackend launchers — WHERE it runs (#454).
                            # Today only ``local_subprocess`` is a built-in
                            # substrate; the stanza is only needed when adding
                            # a future isolated compute (docker-sibling broker,
                            # ECS RunTask, k8s Job) without an orchestrator
                            # change. Unknown compute_backend names fail clean
                            # at config-load time.
  local-subprocess: {}      # the built-in default; accept-the-risk fallback
```

`defaults.factory_resumable_retention_s` remains a positive integer for config
compatibility. When omitted, it defaults to `max(86400, reaper_ttl_s)` using the
effective, timeout-clamped TTL; an explicit value must be at least that TTL.
It is **not** a release deadline for a retained factory run.

Any non-archived record in `state/worklink/factory-runs/` holds its issue's
attempts and the attempt containing its sandbox, regardless of phase, observation
age, process death, or live/retired controller state. The factory record is
persisted before controller launch, and remains the durable hold after daemon
retirement or replacement. Clearing an incident with `clear-incident` only
releases the dispatch-failure hold: it never releases factory checkout retention.
This protects the sandbox and its `.factory/<run>/run.json` until the operator
explicitly runs `mimir worklink archive-factory-run <issue-id>`.

The reaper emits `worklink_factory_attempt_prune_held`, including the reason,
once per held attempt per process; suppression never bypasses subsequent checks.
After archival, the normal checkout TTL and runtime safeguards (verified driver
death and specialist reaping) still apply. Leaf TTL pruning and the reclaimed
boundary operator-repair hold are unchanged.

Invalid or unknown tool-backend and compute-backend fields fail closed during
registry construction instead of falling back to another backend. Remove any
vestigial `backends.codex`, `backends.claude_cli`, or routes/defaults selecting
those retired names from operator-owned `worklink.yaml` files.

Worklink's OpenCode leaf backend creates a fresh exclusive daemon session with
ordered `external_directory/* deny`, `shell/* deny`, then exactly the validated
leaf shell allows (derived defaults: `git *` and the selected test runner).
This is deliberately `deny`, never `ask`: Worklink runs headlessly, so an
approval request would wait forever. A denied tool call is returned by OpenCode
as a permission error and recorded in the Worklink transcript rather than
opening an interactive prompt. Configure `backends.opencode.bash_allowlist` with
the command patterns required by the selected repository's test runner, package
manager/build, and Git workflow. Explicit lists retain nonempty/catch-all/test
command validation. Spawn instead permits general-purpose shell after its admin,
depth/rate and contained-checkout gates. Epics retain external-directory and
`.env`, `**/.env`, `**/.env.*` read denials, with no session shell deny overriding
the adapter's shell grant. Read-tool denials are not shell isolation.

This policy is defense-in-depth for **trusted code work only**, not process
confinement. OpenCode's file/path checks and shell command matcher run inside the
OpenCode process. An allowed command and its arguments still have the host
user's filesystem and network authority, so untrusted code work remains
notify-only until Worklink has an isolated compute substrate.

The inert `tiered_review`, `epic_branch_prefix`,
`max_review_retries`, and `max_claim_attempts` settings
live under `defaults`. Since #830 removed the integrated-epic runner these are
retained only for config back-compat (no code consumes them; the
`tiered_review` risk classifier went with the epic reviewer). The fields are
documented here so an older deployment `worklink.yaml` still parses.
`tiered_review.high_risk_scope_patterns` uses `fnmatch`
matching against scope paths, including a leading-root variant, so patterns can
match anywhere in a scope path and `**` works for nested paths. The framework
defaults are intentionally ecosystem-agnostic: migrations/schema, auth,
OAuth/secrets/credentials, generated code, lockfiles, and CI/CD or infra files.
A deployment should add its own sensitive surfaces here, such as access-control
or production-specific config paths.

Known limitation: setting `tiered_review.high_risk_scope_patterns` replaces the
framework defaults instead of merging with them. To keep the generic defaults
while adding deployment-specific patterns, list both the defaults and the local
patterns in `worklink.yaml`.

Multi-review is selected when any high-risk signal matches: the decomposer
assigns `risk="high"`, a leaf has one of `high_risk_labels`, or a scope path
matches one of `high_risk_scope_patterns`. These signals are OR-combined; an
assigned high-risk leaf is never downgraded, and a pattern hit remains high-risk
even if another signal is absent.

```yaml
tool_pins:
  - name: opencode               # required: stable local tool name
    category: coding-cli         # required: coding-cli | renderer | tracker | helper
    pin: "2.5.1"               # required: version, tag, or SHA currently expected
    smoke: "opencode --version"   # required: command used as bump evidence
    source: npm                  # optional lookup strategy for drift checks
    package: "@opencode/cli"     # optional upstream package/repo identifier
  - name: codex
    category: coding-cli
    pin: "0.139.0"
    smoke: "codex --version"
    source: npm
    package: "@openai/codex"
  - name: chainlink
    category: tracker
    pin: "git+dollspace-gay/chainlink@<sha>"
    smoke: "chainlink --help"
    source: github-release
    repo: dollspace-gay/chainlink
  - name: mermaid-cli
    category: renderer
    pin: "11.x"
    smoke: "mmdc --version"
```

## 9. Rollout slices (= the #380 subissues)

1. **Slice 0 — lock probe.** Empirically verify `chainlink locks claim`
   atomicity across processes; decide claim mechanism; document in this
   spec.
2. **Slice 1 — vertical, operator-invoked.** `mimir worklink run
   <issue>`: validate-leaf → claim → isolated checkout → coding adapter →
   observed evidence → transitions → PR. Dry-run on one non-critical
   issue (an adversarial-review LOW is a good guinea pig).
3. **Slice 2 — planner.** `mimir_cultivate/prompt_templates/decompose.md` +
   `chainlink-orchestrator` skill + executor template-refusal test.
4. **Slice 3 — autonomy (#444, shipped).** Ready-queue poller
   (`chainlink-orchestrator` skill `pollers.json`/`scripts/poller.py`, `priority: high`
   so the scheduler sheds it at BLOCKED; dispatches detached `mimir worklink
   run` up to `defaults.max_concurrent`, default 2), `worklink_run` core tool
   (arbiter-gated via `HomeostaticArbiter.should_fire` + cap; operator CLI
   bypasses both), and a TTL reaper scheduler callable (`worklink-reaper`,
   opt-in via `MIMIR_WORKLINK_REAPER_CRON`) that recovers stale claims using
   `defaults.reaper_ttl_s`. Per-issue exclusivity stays guaranteed by the
   Chainlink lock. Gated on an isolation posture (see the trust model) — the
   `ComputeBackend` axis (#454) and/or the verified in-container seccomp profile
   (#452). Autonomous `local-subprocess` requires the explicit accept-the-risk
   opt-in.
5. **Slice 4 — second adapter.** Historical `claude_cli` protocol-parity work;
   retired with the legacy Codex adapter after opencode became the sole coding path.
6. **Slice 5 — tool pins.** Inventory + drift poller + bump-issue
   filing.

## 10. Risks

| Risk | Mitigation |
|---|---|
| Chainlink locks not atomic cross-process | Slice 0 probe; O_EXCL fallback; upstream issue |
| Backend session brittleness | Start operator-invoked (slice 1); autonomy only after dry-run |
| Unsandboxed backend filesystem access | Verified in-container seccomp/userns profile confines bwrap `workspace-write` (#452, `docs/internal/seccomp-userns.json`); `local_subprocess` (the only built-in compute substrate after #832, today's `--sandbox danger-full-access`) is the explicit accept-the-risk fallback, gated before slice-3 autonomous dispatch |
| Evidence gaming by the backend agent | Orchestrator observes diff/tests itself; empty-diff demotion |
| Checkout cost under concurrency | Attempt checkouts are per-issue and short-lived; cap concurrent claims (default 2) |
| Shared quota exhaustion | `quota_pool` + arbiter gating; operator runs bypass |
| Stale claims wedging issues | TTL reaper + `locks steal` + attempts cap |
