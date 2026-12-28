# Code-building pipeline

This guide walks through configuring a repository and Worklink so a Mimir agent
builds Chainlink issues and epics into pull requests, then surfaces review and
remediation work through the GitHub poller. Relative paths below are inside
`MIMIR_HOME`.

## Prerequisites: Cultivate plugin and Docker

Worklink and GitHub coding tools are supplied by the optional **Cultivate**
plugin (`mimir-cultivate`, `BUSL-1.1`). Core Mimir alone does not provide
Worklink. Install Cultivate at the same version/commit as core — via
`mimir cultivate setup` (recommended PyPI Docker flow), `uv sync --all-packages`
in a checkout, or a root `Dockerfile` built with
`--build-arg MIMIR_PLUGIN_SELECTION=cultivate` and
`--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` — and export
`MIMIR_PLUGINS=cultivate` in the process environment. See
[Plugins](plugins.md#upgrading-a-coding-deployment).

> **Docker required:** Cultivate (Worklink) bots must run in Docker. Worklink
> runs builds, tests, and factory workloads as the unprivileged `worklink` user
> (UID 1002) via the root-owned `worklink-execd` daemon
> (`/run/mimir-worklink/socket/worklink-execd.sock`, requiring `uid == 0` /
> `euid == 0`), which drops UIDs/GIDs, clears supplementary groups, and strips
> all Linux capabilities using Linux `prctl` and `/proc/self/status`
> verification (`plugins/cultivate/mimir_cultivate/worklink/worker_exec.py`,
> `identities.py`, `daemon_service.py`).
>
> Running Cultivate outside Docker is **Linux-only and unsupported** (macOS
> cannot run Worklink natively). Outside Docker on Linux you would have to
> replicate the `mimir` (UID 1001) and `worklink` (UID 1002, group `worklink`)
> accounts, directory ownership/modes (`plugins/cultivate/mimir_cultivate/docker/users.sh`),
> and root `worklink-execd` service yourself.

## 1. Declare the repository

Create `<MIMIR_HOME>/repositories.yaml`:

```yaml
repositories:
  - slug: owner/service
    root: /var/lib/mimir-worklink/base/service
    mode: rw
    origin: https://github.com/owner/service.git
    base_branch: main
    test_command: uv run pytest -q
```

| Key | Meaning |
| --- | --- |
| `slug` | Lowercase `owner/repository` matching `origin`. |
| `root` | Absolute path to the dedicated Worklink base clone (checkout top level; must not overlap the running controller source). |
| `mode` | `rw` admits code building and writable-root projection; `ro` is read-only. |
| `origin` | Exact `remote.origin.url` expected in the checkout (HTTPS or GitHub SSH). |
| `base_branch` | Default branch for attempt checkouts and leaf PR targets. |
| `test_command` | Optional repository-specific evidence gate (overrides `worklink.yaml` `defaults.test_command`; split into argv and run with `shell=False`). |

The clone must already exist with a matching `origin`; duplicate slugs or roots
fail startup. See [Repository inventory](configuration.md#repository-inventory)
for additional keys (`worklink_base`, `test_suites`, `worklink_gate`,
`quick_gate_command`, `auto_review`, `build_output_dirs`).

## 2. Configure Worklink

Create `<MIMIR_HOME>/worklink.yaml`:

```yaml
repository: owner/service
defaults:
  backend: opencode
  timeout_s: 1800
  test_command: uv run pytest -q
  max_concurrent: 2
  reaper_ttl_s: 86400
  allow_autonomous_local_subprocess: true
backends:
  opencode:
    bash_allowlist:
      - "git *"
      - "uv *"
```

- `repository` must match a `repositories[].slug`; startup derives
  `WORKLINK_REPO` from that entry's `root` (or `worklink_base`). Provision the
  clone before startup and set `MIMIR_SOURCE_DIR` when running from an editable
  checkout so Worklink can enforce non-overlap.
- Autonomous dispatch refuses `local_subprocess` unless
  `defaults.allow_autonomous_local_subprocess: true` (manual `mimir worklink run`
  is exempt).
- On **new** deployments set up with `mimir cultivate setup --model-spec claude-code:…`,
  `worklink.yaml` selects `backend: claude_code` and
  `feature_factory.host: claude_code` (no OpenCode daemon is used). An existing
  deployment that
  [moves only its agent to Claude](plugins.md#move-an-existing-agent-to-or-from-claude)
  keeps its OpenCode builders.
- For **CI-gated mode** (`--worklink-gate ci`), Worklink pushes draft/open PRs
  and lets repository CI supply full-suite evidence, with an optional
  `--quick-gate-command` locally.
- For **external trackers** (`--tracker github-issues|linear|jira`), Cultivate
  writes a `tracker:` section in `worklink.yaml` and installs `tracker-poller`
  to triage assigned issues into Chainlink.
- See [Worklink YAML](configuration.md#worklink-yaml) for the complete schema.

The ready-queue skill (`cultivate-chainlink-orchestrator`) is a **default
Cultivate skill** seeded automatically at setup and startup. Restart Mimir (or
invoke `reload_pollers`) after editing `repositories.yaml` or `worklink.yaml`;
the ready queue polls every 10 minutes by default.

### Factory epics

Factory epics share the repository inventory and checkout allocator with plain
leaves, with separate admission and concurrency (`MIMIR_FACTORY_MAX_CONCURRENT`
defaults to `1`, independent of the leaf default `2`).

- **OpenCode host:** installs `feature-factory@0.15.1` and
  `opencode2-feature-factory@0.15.1` under `/opt/mimir-opencode`, with
  `MIMIR_FACTORY_ENTRYPOINT` naming the absolute `feature-factory/bin/factory.js`.
- **Claude Code host:** installs `claude-code-feature-factory` `0.15.1` and its
  vendored factory under `/opt/mimir-claude` (see [Plugins](plugins.md#model-subscription-routes)).
- **Enablement:** the poller dispatches `worklink:epic` issues by default. Only
  explicit `MIMIR_FACTORY_EPICS_ENABLED=0/false/no/off` (or `--no-factory-epics`)
  disables it, raising a deduplicated operator notice naming ready actionable
  epics while leaves continue normally.

Slice builders run targeted slice tests; by default the full repository
verification runs once per attempt in the factory's `observe` step, shared
rather than duplicated when both name the same shell-free executable command.
With `verify_scope: "integration"`, the configured suite runs at Step 5 in the
`test-verifier` observation after all slices merge and any base sync. Gate 3 and
PR recording require a passing `repository_verify` for the integration head's
committed command and worktree; an unavailable exit (exit 75 for Mimir CI) or
missing exit status pauses without falling back to a local full suite.

Park retained epics with a snapshot before switching factory versions. A 0.15.0
run can resume on 0.15.1 (requiring the new Step 5 evidence under integration
scope before publication); a retained run with `artifacts/post-merge-repairs.md`
must be finished or discarded on 0.14.3 first.

#### Factory launch and publishing contract

The daemon receives command `feature` with exactly
`--autonomous --max-retries 5 chainlink-<id>`. `MIMIR_FACTORY_MAX_RETRIES`
defaults to `5`, accepts exactly ASCII `[0-9]+` in range `1..9007199254740991`,
and falls back to `5` for absent or invalid values. feature-factory stages
the workflow inside the run directory; exact token `--auto` is never passed.
Worklink's base selects the checkout start point and PR target; it is not
factory `--base`, which is never passed.

Before initialization, Worklink requires nonblank effective checkout
`git config --get user.name` and `git config --get user.email`, forwarding only
trusted captured Git settings into the session environment.

Worklink requires canonical `MIMIR_FACTORY_PUBLISHING_IDENTITY`; the legacy
`.factory.json.publishing_identity` key refuses admission even with a valid
environment identity. Remove that key through a reviewed repository edit. There
is no repository fallback. For GitHub publication Worklink verifies the
credential this process is already bound to, `GITHUB_TOKEN`, rather than
selecting among candidates: `GH_TOKEN` is a child-only alias for `gh`, and
verifying a second credential in a process that already verified one is refused
by the forge identity memo before `/user` is ever reached. That token's owner
is compared against the selected identity before dispatch, then both child
aliases are normalized to it. `GH_TOKEN` and `GITHUB_TOKEN` set to different
values fail dispatch as an operator ambiguity rather than one being preferred,
and a missing `GITHUB_TOKEN` fails naming that variable - in both cases without
disclosing values.

#### Factory supervision and completion

`MIMIR_FACTORY_RUN_TIMEOUT_S` defaults to 12 hours;
`MIMIR_FACTORY_STALE_HEARTBEAT_S` (900 seconds) emits diagnostics without
authorizing duplicate dispatch or takeover. A `needs-human` result stays parked
in its retained sandbox; resume cancels the verified old session before a fresh
session claims and resumes the run.

A factory `completed` status does not itself move the issue to review:
Worklink's independent final repository gate starts after any required Step 5
proof, runs the configured Worklink test command, requires a clean stable HEAD,
and verifies the canonical GitHub PR is open, non-draft, in the declared
repository, targeting the expected base, and pointing the expected head branch
at that tested SHA. Any mismatch retains the sandbox and fails closed.

`mimir worklink stop <issue-id> --home <home>` stops a running leaf or factory
session — cancelling the verified OpenCode daemon session or Claude Code
contained worker, recording the operator stop, and updating factory state.

## 3. File a strict leaf

Before claiming a non-epic leaf, the executor checks its description against the
validator marker contract (case-insensitive, with exact colons and dash
prefixes):

```text
Acceptance criteria:
Review criteria:
Worklink notes:
- Scope:
- Out of scope:
- Suggested test command:
```

The description must also contain at least one checklist item
beginning at column 0 in the form `- [ ] ` (`- [x] ` and `- [X] ` also satisfy it):

```markdown
Acceptance criteria:
- [ ] <observable, testable outcome>
- [ ] <focused validation command or evidence requirement>

Review criteria:
- <what a reviewer/operator should verify before approval>

Worklink notes:
- Scope: <files/subsystems expected to change, or "docs only">
- Out of scope: <nearby work not included in this leaf>
- Suggested test command: <advisory validation command for the backend>
```

The suggested test command is advisory; Worklink enforces the operator-configured
repository/deployment test command. Create the issue without `worklink:ready`,
wire dependencies (`chainlink issue block <blocked-id> <blocker-id>`), and
dry-run validate first:

```bash
chainlink issue create "<leaf title>" --description "$(cat /tmp/worklink-leaf.md)" --priority medium
mimir worklink run <issue-id> --home "$MIMIR_HOME" --repo /workspace/service --dry-run
```

If an armed leaf fails template validation on a real run, Worklink removes
`worklink:ready`, adds `worklink:blocked`, and comments `WORKLINK_BLOCKED` with
the missing parts without consuming a claim attempt. Fix the description before
removing `worklink:blocked` and re-adding `worklink:ready`.

## 4. Dispatch, claims, and retries

Arm a validated leaf by adding `worklink:ready`:

```bash
chainlink issue label <issue-id> worklink:ready
```

A leaf dispatches only when it carries `worklink:ready` **and** appears in
`chainlink issue ready` (open, no open blockers). On each poll,
`worklink-ready-queue` starts detached `mimir worklink run <id> --autonomous`
processes up to `defaults.max_concurrent` (default 2), logging to
`<MIMIR_HOME>/state/pollers/worklink-ready-queue/run-<id>.log`.

The detached executor owns the claim protocol:

1. Claims the issue atomically via `chainlink locks claim`.
2. Replaces `worklink:ready` with `worklink:in-progress` and posts
   `WORKLINK_CLAIM`.
3. Refreshes claim heartbeats every 60 seconds during compute and gates
   (cancelled cleanly when each phase finishes).
4. Allocates an isolated attempt checkout, runs the backend, independently
   computes the diff and test gate, and writes evidence under
   `<MIMIR_HOME>/state/worklink/evidence/`.
5. Releases the lock after the terminal label transition.

### Stale-claim reaper and merge reconciliation

On a Cultivate home with `worklink.yaml`, the reaper runs every **30 minutes by
default** (`MIMIR_WORKLINK_REAPER_CRON`, default `*/30 * * * *`; set empty to
disable). Each tick reconciles merged PRs (see
[Worklink merge reconciliation](worklink-merge-reconciliation.md)), sweeps
terminal build outputs (see
[Retained attempt build outputs](worklink-build-output-retention.md)), and
steals stale leaf locks older than `defaults.reaper_ttl_s` (default `86400`;
enforced floor `2 * defaults.timeout_s`; factory claims are excluded).

### Attempt budget and grants

The default outer claim budget is **3 attempts** before `worklink:blocked`.
After fixing the underlying cause, grant one more attempt (when no run/claim is
active and any factory driver is verified dead):

```bash
mimir worklink grant-attempt <issue-id> --reason "<why>" --home "$MIMIR_HOME"
```

Alternatively, forgive prior attempts with a reset comment (honored at most
twice per issue):

```bash
chainlink issue comment <issue-id> 'WORKLINK_CLAIM_RESET {"reason": "<why>"}'
```

Factory slice retry and remediation budgets are managed separately via the
factory's `grant-retry` and `grant-remediation` commands.

## 5. Publication and review handoff

After the backend succeeds, the controller independently verifies the diff,
re-runs the configured test gate, commits, verifies a clean checkout, pushes the
attempt branch, and opens a GitHub PR with `gh pr create` against the base
branch. It then stores evidence in `<MIMIR_HOME>/state/worklink/evidence/`,
comments the evidence and PR URL on Chainlink, moves `worklink:in-progress` to
`worklink:review`, and leaves the PR open for human or automated review
(Worklink never merges PRs).

Ensure `GITHUB_TOKEN` reaches `worklink-ready-queue` via `pass_env`. A failed
gate returns the leaf to `worklink:ready` while attempts remain; an explicit
backend block or exhausted budget moves it to `worklink:blocked`.

## 6. GitHub activity, review, and CI remediation

Install the optional GitHub pollers and review skill into the same home, then
restart or call `reload_pollers`:

```bash
mimir skills install --forge github --home "$MIMIR_HOME"
# or individually:
mimir skills install cultivate:github-poller --home "$MIMIR_HOME"
mimir skills install cultivate:github-ci-watch --home "$MIMIR_HOME"
```

- `github-activity` polls every 15 minutes across `GITHUB_REPOS` (derived from
  `repositories.yaml`), requiring `GITHUB_TOKEN` and `MIMIR_GITHUB_SELF_LOGIN`.
  It watches new issues/PRs, comments, inline review comments, reviews, pushes,
  review requests, unresolved changes-requested reviews, mergeability changes,
  and completed check failures on the 100 most recently updated open PRs.
- New PRs, pushes, and review requests require submission via
  `pr_submit_review` (missing submissions emit
  `poller_review_missed_submission`; persistent review requests retry up to 3
  times before emitting `pr_review_request_gave_up`).
- Failed checks on PRs authored by `MIMIR_GITHUB_SELF_LOGIN` trigger a scoped
  remediation turn bound to the observed head SHA (delivery receipts live in
  `<MIMIR_HOME>/state/pollers/github-activity/.delivery-receipts/`; closed,
  superseded, or already-green heads abort before checkout). Main-branch
  workflow failures are handled separately by `github-ci-watch`.
- Review and remediation turns run under the `repo_review` shell profile (no
  shell Git writes or `gh`; all mutations go through typed `repo_*` and `pr_*`
  tools under an immutable `RepoPRActionScope` and checkout lease). See
  [Authorization reference](authorization.md#repository-review-and-remediation)
  and [Contained PR shell commands](repo-exec.md).

### When GitHub does not answer

Before and during a review, Mimir asks GitHub who last changed the PR. If a read
of that check gets no usable answer (a connection error, 5xx, 429, 403, or an
unexpected status), Mimir repeats it up to twice, after 1 and 3 seconds or after
the short wait GitHub names. Failed tries and waits together may take 10 seconds
per check; after that, no failed read is repeated.

- **Checks that do not pause between attempts:** pre-tool authorization checks
  and checks made while a checkout lock is held (including `repo_checkout`
  during a turn). They immediately retry a read that failed within a second,
  once.
- **What is not repeated:** a read that was answered, even with a 404. The one
  exception is an author lookup that needs two reads: if the second gets no
  answer, both are repeated. Writes are never sent twice.

If GitHub still does not answer:

- **Before the turn starts,** the turn does not start and the poller offers the
  review again. After its limit for infrastructure failures it stops and emits
  `pr_review_request_gave_up`. A CI follow-up, or feedback the poller has already
  acknowledged, is not offered again, so the operator is told at once.
- **During the turn,** the action is refused, and the refusal says that GitHub
  could not be reached. If no later check of the same PR is answered, the turn is
  not run again, because it may already have commented;
  `pr_review_github_unreachable_gave_up` tells the operator once that the review
  may need to be requested again. The same notice reports a test result that was
  withheld after its turn.
- **Turns with a later answered check,** or in which only a read of the PR's
  content failed, follow the usual rules: no notice, and a turn that ends without
  its review can be offered again.
- **Repairs of Mimir's own PRs** (including their test results) stay in their
  delivery queue, which keeps offering them up to its own limits and reports when
  a limit is reached. A base branch that could not be read does not use up an
  attempt, but has a limit of its own.

Tool calls that run at the same time share one record per PR. If one call clears
or sets it while another is being refused, that refusal can name the wrong reason
or the notice can be missing; the refusal itself does not change.

The failed turn or the notice names the cause, such as `timeout` or `http_503`. A
lasting `http_403` can mean that the token lacks a permission.

The agent runs live GitHub trust checks in workers during turn setup, tool
execution and background test result delivery. Each check still happens before
the checkout, tool action or result it authorizes. The 10-second `ls` and `grep`
search budgets count filesystem work. In pinned reviews, live GitHub trust checks
pause that budget, and a separate 30-second wall-clock limit covers the search
including those checks. At that limit the tool lets any check already in progress
finish, then stops and reports an incomplete result due to GitHub checks.
Cancelling a file tool stops waiting for filesystem work. A live
trust check already in progress is allowed to settle so a refusal still revokes
the pinned review's access.

Background tests wait for their queue receipt before starting. If publication
of that receipt is cancelled, the job releases its reservation and sends no
completion. When an announced writable PR test finishes, waiting for the
checkout lock leaves the event loop free to finish other turns.

## Factory store maintenance and legacy recovery

When a factory run parks or completes quiescently, Cultivate prunes redundant
OpenCode streaming events and VACUUMs the store. Automatic `.factory-runtime`
deletion at checkout TTL requires verified driver death **and** the executor's
`children_reaped` acknowledgement (otherwise cleanup refuses and logs
`worklink_factory_runtime_prune_refused`).

To clear a legacy or interrupted `.factory-runtime` whose acknowledgement cannot
be recovered:

1. Pause dispatch/recovery for the issue, verify driver death on the host, and
   stop **all** remaining specialists and external SQLite readers (a WAL
   checkpoint does not detect idle readers).
2. Preserve any needed autopsy evidence first — this command deletes the entire
   attempt-local runtime (losing OpenCode continuation state) without archiving
   factory records or clearing issue labels.
3. Run as an operator with `MIMIR_PLUGINS=cultivate`:

```bash
mimir worklink clear-factory-runtime /exact/attempt/root/<issue>-<attempt> \
  --home /path/to/agent-home --confirm-quiescent
```

The command holds the pruning interlock, verifies driver death, removes the
runtime directory, and logs `worklink_factory_runtime_operator_cleared`. See
[CLI reference](cli-reference.md) for all `mimir worklink` maintenance commands.
