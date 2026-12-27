# Plugins

Mimir plugins are **trusted, in-process Python code**. Install a plugin
distribution locally or from a package index; there is no marketplace, remote
fetch, or plugin sandbox. Enabling a plugin allows it to register tools, routes,
and hooks at startup, without exempting those tools from Mimir's authorization,
resource-scope, sink, or information-flow gates.

## Discovery and enablement

A plugin distribution advertises an entry point in the `mimir.plugins` group and
ships exactly one `mimir-plugin.toml` readable from package metadata without
importing provider code. Its entry-point name must match `name` (`[a-z][a-z0-9-]*`).
Required TOML string keys are `name`, `version` (PEP 440), `license` (SPDX
expression), and `requires_mimir` (PEP 440 specifier). Optional top-level keys
are `dockerfile`, `themes`, `frontend`, `defaults`, `optional`, `config`, and
`cli`; unknown keys are rejected.

Select plugins in the **operator-owned process environment**:

```bash
export MIMIR_PLUGINS=cultivate      # comma-separated names, or "all"
```

- Unset or empty selects no plugins (core tools are unaffected).
- Never put `MIMIR_PLUGINS` in `<home>/.env`. Mimir ignores a value there with a
  warning, because the agent may be able to write that file. Docker Compose does
  not: in a scaffolded deployment the home is also the Compose project directory,
  so when the shell doesn't set the variable, Compose takes it from `<home>/.env`
  the next time it recreates the container. Keep `MIMIR_PLUGINS` exported wherever
  you run Compose, even when it is empty, so that file cannot select plugins.
- Selection is fixed for the process lifetime; restart Mimir to change it.
- Disabled plugins are never imported into the agent process (invalid/duplicate
  manifests on disabled plugins are diagnostics only). Selected missing,
  invalid, duplicate, or version-incompatible plugins fail startup by name.

Inspect installed plugins without importing them:

```bash
mimir plugins list
mimir plugins list --json
```

JSON entries include `name`, `version`, `license`, `distribution`, `enabled`,
and `diagnostic`. Operator-marked CLI commands listed in `[cli]` (such as
`mimir cultivate`) can run in the operator's shell without `MIMIR_PLUGINS`;
non-operator commands (such as `mimir worklink`) require `MIMIR_PLUGINS=<name>`.

## Cultivate (optional coding provider)

Cultivate (`mimir-cultivate`, **Business Source License 1.1**, separate from
core Mimir's MIT license) adds Worklink autonomous issue/epic builds, GitHub
repository/PR/CI tools, OpenCode and Claude Code coding hosts, the Factory Runs
and PR-board web pages (`/api/v1/plugins/cultivate/`), and the `squashmerge`
default skin.

> **Docker required for Cultivate bots:** Run Cultivate (Worklink) bots in
> Docker using `mimir cultivate setup` (recommended) or the repository-root
> `Dockerfile` / workspace Cultivate scaffold. Worklink executes builds and
> tests under a separate unprivileged `worklink` user via a root-owned executor
> daemon (`worklink-execd` on `/run/mimir-worklink/socket/worklink-execd.sock`,
> requiring `uid == 0` and `euid == 0`) that drops real/effective/saved UIDs and
> GIDs, clears supplementary groups, and strips all Linux capabilities via
> `prctl` and `/proc/self/status` verification (`plugins/cultivate/mimir_cultivate/worklink/worker_exec.py`,
> `identities.py`, `daemon_service.py`).
>
> Running Cultivate outside Docker is **Linux-only and unsupported** (macOS
> cannot run Worklink natively). Outside Docker on Linux you must provision the
> `mimir` (UID 1001) and `worklink` (UID 1002, group `worklink`) OS accounts,
> exact directory ownership and modes (`/home/mimir` `0700`,
> `/var/lib/mimir-worklink` `root:root 0711`, checkout roots `root:mimir 0771`,
> worker homes `root:worklink 0710`), and root `worklink-execd` yourself. No
> manual host setup procedure is shipped or supported.

### Set up a Cultivate agent

Install both `mimir-agent` and `mimir-cultivate` on the operator machine (or run
`uv run --all-packages mimir cultivate setup` from a source checkout). You do
not need `MIMIR_PLUGINS` in your workstation shell; setup sets it in the
generated deployment.

```bash
mimir cultivate setup
```

First runs display the Cultivate **BUSL-1.1** license and require `yes` or
`accept` (saved once per user at
`${XDG_CONFIG_HOME:-~/.config}/mimir/cultivate-license-accepted.json`; pass
`--accept-license` for unattended first runs).

What `mimir cultivate setup` does:

1. **Resolves pinned PyPI wheels:** finds the latest common non-yanked Python
   3.11 Linux wheels of `mimir-agent` and `mimir-cultivate` (or an exact
   `--mimir-version`), verifies PyPI SHA-256 hashes, and builds from a bounded
   local context. `manifest.json`, `compose.yml`, and `build.sh` pin those two
   wheels (transitive dependencies still resolve from the index).
2. **Verifies GitHub access:** prompts for target repo, base branch, bot login
   and commit email, owner identity, model spec, deployment directory, and
   loopback port; checks bot identity, Write collaborator access, PR read, and
   Actions read before building.
3. **Provisions storage and config:** creates a loopback-bound `compose.yml`
   with named volumes, clones `/workspace/<repo>` and dedicated base
   `/workspace/worklink/base/<repo>` (`worklink_base` in `repositories.yaml`),
   initializes Chainlink in `/home/mimir/agent`, writes `worklink.yaml` (5400s
   timeout, `allow_autonomous_local_subprocess: true`), and stores secrets only
   in mode-0600 `compose.env` and `owner-web-key`.
4. **Verifies live deployment:** waits for `/health`, confirms `cultivate` is
   enabled, verifies executor identity, base Git identity, toolchain, pollers
   (`github-activity`, `github-ci-watch`, `worklink-ready-queue`, plus
   `tracker-poller` when configured), a canary web-chat turn, and operator
   alerts.

Re-running setup preserves the saved version, `compose.env`, `owner-web-key`,
and volumes. Pass `--mimir-version <ver>` against the same PyPI deployment
directory to upgrade (active runs, leases, or hand-edited generated files block
upgrades unless `--force` is passed). Use `--no-start` to build, probe
project tools, and provision without starting; later run `docker compose up -d
agent` and re-run setup without `--no-start` to retrieve `owner-web-key` and
run live verification. Source-era deployments cannot be upgraded in place;
create a fresh deployment directory and migrate operator data explicitly.

#### Key `mimir cultivate setup` options

Run `mimir cultivate setup --help` for the complete flag list. For unattended
runs you can set `MIMIR_CULTIVATE_REPO`, `MIMIR_CULTIVATE_BRANCH`,
`MIMIR_CULTIVATE_BOT_LOGIN`, `MIMIR_CULTIVATE_BOT_EMAIL`,
`MIMIR_CULTIVATE_OWNER`, `MIMIR_CULTIVATE_DISPLAY_NAME`,
`MIMIR_CULTIVATE_OWNER_EMAIL`, `MIMIR_CULTIVATE_MODEL_SPEC`,
`MIMIR_CULTIVATE_DEPLOY` and `MIMIR_CULTIVATE_PORT` instead of the matching
flags. Never pass secrets in argv; use `--*-file` (mode 0600), `--*-stdin`, or a
variable such as `MIMIR_CULTIVATE_GITHUB_TOKEN` or `MIMIR_CULTIVATE_MODEL_KEY`.

| Option | Purpose |
| --- | --- |
| `--model-spec`, `--saga-model-spec` | Model and memory specs (`codex-plus:…`, `claude-code:…`, `openai:…`, `anthropic:…`). |
| `--embedding` | `local` (default, CPU `voyageai/voyage-4-nano` 1024-dim prefetched into `/home/mimir/.cache/huggingface`), `openai:<model>`, or `voyage:<model>`. Use `--reembed` when switching embeddings. |
| `--test-command`, `--review-tests` | Override detected repo verify command (`tools/verify` / `scripts/verify` preferred); set review test policy (`targeted` default, `full`, or `none`). |
| `--worklink-gate`, `--quick-gate-command` | `local` (default) or `ci` gate mode; `--quick-gate-command` is valid only in `ci` mode. |
| `--auto-review` | `all` (default) or `requested-only` collaborator PR review policy. (PR remediation ownership is fixed separately: bot-authored, Worklink-published, collaborator-assigned, or explicit @-mention handoff; skipped candidates emit `pr_remediation_skipped_not_owned`.) |
| `--factory-epics` / `--no-factory-epics` | Sets `MIMIR_FACTORY_EPICS_ENABLED=1` (default) or `0`. When disabled, ready actionable epics raise a deduplicated operator notice. |
| `--tracker` | Repeatable external triage tracker (`github-issues`, `linear`, `jira`, or `none` to clear). Installs `tracker-poller` and writes `tracker:` in `worklink.yaml`. Jira/Linear credentials use `--jira-*` and `--linear-api-key-*`. |
| `--sccache` / `--no-sccache`, `--sccache-cache-size` | Checksum-pinned Rust compiler cache (enabled by default on Rust repos, 20G cap per UID; separate persistent volumes for `mimir` and `worklink`; inherited by Rust `repo_test` legs via `/usr/local/bin/sccache`). |
| `--heavy-lock-dir`, `--heavy-lock-timeout` | Mounts a shared host heavy-run lease directory at `/mimir-heavy-locks` (`MIMIR_HEAVY_LOCK_FILE`, default timeout `14400`, range `60..86400`; `none` clears). |
| `--system-packages`, `--platform` | Extra Debian packages (`name` or `name=version`, `none` clears) and target arch (`linux/amd64` or `linux/arm64`). |
| `--otlp-endpoint`, `--otel-service-name`, `--tracing-capture-content` | Configures OpenTelemetry tracing (`http(s)` base URL without `/v1/traces`; `none` removes). Headers use `--otlp-headers-file` / `-stdin`. |
| `--operator-alert-adapter`, `--operator-alert-channel-id` | Alert destination: `web`, `discord`, `slack`, or `none` (unattended default). Bot tokens use mode-0600 files/stdin/env. |
| `--rotate-web-key`, `--no-start`, `--force` | Rotate owner web key, provision without starting, or override edit/in-flight guards. |

#### Model subscription routes

**Claude subscription (`--model-spec claude-code:sonnet`):** Run official
`claude setup-token` on the operator machine and supply the token via
`--claude-token-file` (mode 0600) or `--claude-token-stdin` (default SAGA
model `claude-code:sonnet:low`; removes stale `ANTHROPIC_API_KEY`). On a **new**
deployment this route also runs the builders on Claude Code. It installs the
official Claude CLI **2.1.326** and
`claude-code-feature-factory` **0.15.1** under `/opt/mimir-claude`, using that
plugin's vendored factory **0.15.1** for every epic control. `worklink.yaml`
selects `claude_code` and `feature_factory.host: claude_code` — there is no OpenCode daemon, telemetry
plugin, or daemon login gate on this route. Root-image builds use
`MIMIR_WORKLINK_HOST=claude_code`, `MIMIR_ENABLE_CLAUDE_CODE=1`, and
`MIMIR_ENABLE_OPENCODE=0`; workspace scaffolds accept `--worklink-host claude_code`.
See [Credentials](credentials.md#cultivate-claude-code-oauth-route) for the leaf
vs. epic token boundary.

**ChatGPT/Codex subscription (`--model-spec codex-plus:gpt-5.6-luna`):** Default
SAGA model `codex-plus:gpt-5.6-luna:low` (removes obsolete `OPENAI_API_KEY`).
Setup mounts a private `<deploy>/codex` directory at `/home/mimir/.codex` and
prints the deployment login command:

```bash
docker compose run --rm --no-deps --user 1001:1001 --entrypoint codex agent login --device-auth
```

Log in separately per deployment (never share `~/.codex`: refresh tokens are
single-use). On OpenCode routes, Worklink runs a separate OpenCode 2.5.1 daemon
supervised by s6 (`worklink-opencode`, UID 1002) with private state in the
`worklink-daemon` volume (`/var/lib/mimir-worklink/daemon` — retain across
upgrades). As `mimir`, the controller imports the agent's ChatGPT login through
the authenticated credential API (no second login needed), and reconciles before
each build/epic and on `MIMIR_WORKLINK_CODEX_RECONCILE_CRON` (default
`*/15 * * * *`):

- During legacy migration, the newer access-token JWT expiry wins. All imports
  write `expires: 0`, disabling OpenCode's own OAuth refresh.
- Write-back takes codex-plus's `auth.json.lock` flock and atomically replaces
  `auth.json` (mode 0600).
- The controller proactively refreshes within 20 minutes of JWT expiry through
  codex-plus's coordinated refresh API (keep custom reconcile intervals below
  20 minutes).
- Daemon health accepts `locally_unexpired` or `refreshable_unverified` (warning
  that provider validity has not been checked) and refuses missing, malformed,
  or expired-without-refresh credentials.
- Daemon telemetry is metrics-only by default when tracing is enabled and is
  automatically disabled if sensitive OTLP configuration (such as headers) is
  present. See [Credentials](credentials.md#cultivate-opencode-2-daemon-credential-reconciliation)
  for full credential details.

If `codex login` changes to a **different ChatGPT account**, adopt it for the
builders explicitly, from the same deployment:

```bash
docker compose exec --user mimir agent mimir worklink codex-reconcile --adopt-agent-account
```

The command lists the daemon's OpenAI credentials by account fingerprint,
replaces the differing active credential with the agent's login, and leaves an
already matching account unchanged. Automatic reconciliation refuses an account
mismatch (`agent_opencode_account_mismatch`), even after a daemon restart.

#### Move an existing agent to or from Claude

An existing deployment keeps its builders. If the agent and its OpenCode builders
use the Codex subscription, rerun setup with `--model-spec claude-code:sonnet` to
move only the agent to Claude, and with a `codex-plus:` spec to move it back.
Setup refuses this for deployments on a provider API key, before it changes
anything. It keeps the deployment's Mimir version unless you pass
`--mimir-version`, and refuses the switch if that version does not support it.
Pass `--saga-model-spec` too: SAGA may use `claude-code:` or `codex-plus:` with a
Claude agent, and defaults to the agent's provider.

After the switch:

- **Builders** keep their daemon, its Codex login, and their model. Setup writes
  that model to Compose as `MIMIR_WORKLINK_MODEL_SPEC`, because the builders
  otherwise follow `MIMIR_MODEL_SPEC`. To choose another `codex-plus:` model, set
  the variable in `compose.env` and rerun setup; until then the value in Compose
  counts.
- **Reasoning effort:** `MIMIR_MODEL_REASONING_EFFORT` still applies to both.
  Setup refuses a level that Claude does not know, such as `xhigh`; to keep it for
  the builders, move it to `MIMIR_WORKLINK_REASONING_EFFORT`.
- **Image:** it has its own tag and adds the Claude CLI and adapter
  (`MIMIR_ENABLE_CLAUDE_CODE=1` with `MIMIR_ENABLE_OPENCODE=1`), without the
  Claude factory. To undo the switch, rerun setup with the previous model instead
  of rolling back the image: the old image needs its old settings.
- **Token:** setup asks for the Claude token once and keeps it on later runs.
  Moving back removes it from `compose.env`, even if it was there before the
  switch, because nothing else uses it.

A deployment whose builders run on Claude Code cannot change to another provider,
even with `--force`, and the builders' host of an existing deployment cannot be
changed either: use a **fresh deployment directory**.

#### Alert bridge setup (Discord and Slack)

- **Discord:** create an application/bot in the Discord Developer Portal, enable
  Message Content Intent (and Server Members Intent for role admission), invite
  with `scope=bot&permissions=101440` (View Channels, Send Messages, Read
  Message History, Add Reactions, Attach Files), and copy the bot token and
  numeric alert channel ID.
- **Slack:** create an app at `api.slack.com/apps`, enable Socket Mode with an
  `xapp-…` token (`connections:write`), grant bot scopes
  `app_mentions:read`, `chat:write`, `channels:history`, `groups:history`,
  `im:history`, `im:write`, `mpim:history`, `reactions:read`, `reactions:write`,
  `users:read`, `users:read.email`, `files:read`, `files:write`, subscribe to `message.channels`, `message.groups`,
  `message.im`, `message.mpim`, `app_mention`, and `reaction_added`, invite the
  bot to the alert channel, and copy the `xoxb-…` token and C/G channel ID.

#### Filing an issue after setup

```bash
docker compose exec -w /home/mimir/agent agent chainlink issue create "<title>" \
  --description "<acceptance and review criteria>" --priority medium
docker compose exec -w /home/mimir/agent agent chainlink issue label <issue-id> worklink:ready
```

For repository-declared extra tools (`.mimir/tools.toml`), see
[Repo-declared project tools](project-tools.md).

#### Sharing a host's heavy-run lease

The heavy-run lease (`scripts/heavy_run.sh`) serializes full test suites and
builds across multiple agents and CI runners on one host. It is off by default;
see [Heavy-run lanes](configuration.md#heavy-run-lanes) and
[Small-lane memory gate](configuration.md#small-lane-memory-gate) for all
`MIMIR_HEAVY_*` settings.

1. Create a shared host directory writable by container UIDs 1001 and 1002 and
   non-sticky (Linux mode `0777`, not `1777`, so waiters can retire stale
   leases).
2. Pass `--heavy-lock-dir <dir>` (and optionally `--heavy-lock-timeout`) to
   `mimir cultivate setup` for each bot (use `--heavy-lock-dir none` to leave).
   With a configured lease, Worklink forwards `MIMIR_HEAVY_LOCK_FILE`,
   `MIMIR_HEAVY_LOCK_TIMEOUT`, `MIMIR_HEAVY_TIER`, `MIMIR_HEAVY_EXCLUSIVE_CLASS`,
   and `MIMIR_HEAVY_MAIN_SLOTS` from the agent environment to builders, the
    builder relay, gates, and leased `repo_test` legs.
   - `medium` (the default tier) holds one main slot, for untimed heavy jobs.
     Runnable mediums can backfill past class-blocked jobs and past large jobs
     that are not at the head of the queue.
   - `large` holds every main slot and runs alone. Use it only for timing and
     benchmark runs that need a quiet machine.
   - Tag memory-heavy builds of the same kind with one
     `MIMIR_HEAVY_EXCLUSIVE_CLASS` so they do not overlap (see
     [Medium-job exclusivity classes](configuration.md#medium-job-exclusivity-classes)).
3. Wrap standalone heavy repository commands in `sh scripts/heavy_run.sh …`.
   A repository other than Mimir needs its own copy of `scripts/heavy_run.sh` and
   `scripts/heavy_run.py`. Worklink also manages admission for session jobs,
   `repo_test` legs (except focused Rust runs), and non-focused `pytest` runs.
   For a gate, Worklink holds a controller-managed lease (keeping
   queue time separate from run time) only when the entire gate command is a
   standalone `heavy_run.sh` invocation or an `&&` chain of them. Any other shell
   syntax, such as a pipe, redirection, `;`, variable or glob, or one unwrapped
   leg, makes the whole gate run without that lease.
4. Point host scripts/CI runners at `MIMIR_HEAVY_LOCK_FILE=<dir>/heavy.lock`
   with matching slot settings and GNU `timeout` (`gtimeout` on macOS). Update
   all participants together when upgrading `heavy_run` behavior: backfill and
   exclusivity are guaranteed only among helpers that know them, and
   `MIMIR_HEAVY_MAIN_SLOTS` may exceed 2 only once every helper supports it.
   Older helpers may count focused priority tickets in the main queue,
   blocking a runnable medium or allowing one to overtake a head large.
5. For focused PR repairs, set `MIMIR_HEAVY_SMALL_SLOTS` (default `2`),
   `MIMIR_HEAVY_SMALL_MIN_FREE_GIB` (default `0`, off), and
   `MIMIR_HEAVY_SMALL_MAX_S` (default `900`) in the agent environment alongside
   the shared lock. The ready-queue poller forwards these exact settings to
   `pr-drain`, which passes them to the controller relay. A nonzero memory
   threshold needs the macOS host publisher
   `sh scripts/heavy-small.sh --publish-host-memory` on the same lock base.
   A fresh below-threshold snapshot holds back standalone small jobs and leased
   focused repairs without consuming their run cap.
6. Only controller-configured PR repair test steps that require selectors can
   use the relay's small tier. Their configured commands and wrappers must
   accept the appended selectors and run only the selected tests. The small
   credential is private to the job service; setup and selector-free steps use
   the ordinary main tiers. A focused step waits in the small FIFO during an
   active large job, with priority over later large arrivals while memory
   permits. A queued large without any main slots does not block a focused
   step. Jobs serialize within each repair session: a queued medium step can
   hold up a focused step submitted after it in that session. A
   `worklink-job wait` started while queued can return as soon as
   the step is running; wait again for the final exit status. Standalone small
   jobs can instead promote to medium. The repair cap starts when the payload
   is launched; the relay also bounds the lease after admission, allowing time
   for payload cleanup. Without a shared lease, the focused step uses its
    configured tier. With or without a shared lease, recognized focused pytest
    commands run serially: Worklink removes xdist execution options from their
    arguments and `PYTEST_ADDOPTS`, clears ini addopts, and preserves explicit
    xdist plugin loads for fixtures. A wrapper can still pass its own xdist
    options to pytest.

### Upgrading a coding deployment

Legacy deployments that relied on `MIMIR_CODING_ENABLED` boot as core-only with
warnings until migrated to Cultivate:

1. **Install Cultivate at the same version/commit as core:**
   - **PyPI deployment:** run `mimir cultivate setup` in a deployment directory
     (generic `mimir scaffold-docker --mode pypi` refuses Cultivate).
   - **Source checkout / workspace scaffold:** `uv sync --all-packages --extra <extras>`
     (always keep `--all-packages` on later syncs).
   - **Root `Dockerfile` source build:** build with
     `--build-arg MIMIR_INSTALL_MODE=source`,
     `--build-arg MIMIR_PLUGIN_SELECTION=cultivate`, and
     `--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` (plus
     `--build-arg MIMIR_ENABLE_OPENCODE=1` for OpenCode routes, or
     `--build-arg MIMIR_WORKLINK_HOST=claude_code --build-arg MIMIR_ENABLE_CLAUDE_CODE=1 --build-arg MIMIR_ENABLE_OPENCODE=0`
     for Claude Code routes). Never list `mimir-cultivate` in
     `MIMIR_PLUGIN_PACKAGES`.
2. **Select Cultivate in the process environment:** export
   `MIMIR_PLUGINS=cultivate` in your supervisor/Compose environment (never in
   `<home>/.env`).
3. **Remove `MIMIR_CODING_ENABLED`** from `.env` and deployment config.
4. **Restart and verify:** `mimir plugins list` shows `cultivate` enabled, with
   no `CODING IS DISABLED` warning. Existing `worklink.yaml`,
   `repositories.yaml`, and Worklink state are read unchanged.

### Worklink operations

Common operator CLI commands (require `MIMIR_PLUGINS=cultivate` unless marked
operator-only; see [CLI reference](cli-reference.md) for all subcommands):

- `mimir worklink status <issue-id> --home <home>` — inspect leaf state and any
  active dispatch incident (`failure_kind`, `signature`, `occurrence_id`,
  `failed_at`).
- `mimir worklink clear-incident <issue-id> --home <home> --reason "<why>" [--signature <sig>] [--occurrence <id>]`
  — release a dispatch-failure hold without executing the job (refuses active
  runs/claims, mismatched pins, or empty reason; logs `worklink_incident_cleared`
  and comments on Chainlink; leaves labels, claims, worktrees, and
  `refs/worklink/<id>/<n>` intact).
- `mimir worklink clear-leaf-state <issue-id> --worker-id <uuid> --home <home>`
  — read-only retirement check for a retained dead local leaf (never signals a
  live worker; requires executor/PID/birth proof; logs
  `worklink_leaf_state_cleared`; on same-namespace executor-only restarts,
  conservatively refuses while any `worklink`-UID process is running).
- `mimir worklink archive-factory-run <issue-id> --home <home>` — archive
  retained factory control-plane state.
- `mimir worklink clear-factory-runtime <attempt-dir> --home <home> --confirm-quiescent`
  — destructive cleanup of a quiescent legacy `.factory-runtime` directory (see
  [Code-building pipeline](code-building-pipeline.md#factory-store-maintenance-and-legacy-recovery)).
- `mimir worklink stop <issue-id> --home <home>` — stop a running leaf or
  factory session (OpenCode daemon or Claude Code worker).
- `mimir worklink grant-attempt <issue-id> --reason "<why>" --home <home>` —
  grant one additional outer Worklink claim attempt to an exhausted issue.
- `mimir worklink config-describe [--deployment <dir>]` — inspect effective
  Worklink config, retained build-output usage, or `.mimir/tools.toml` drift.

### Reclaimed PR checkout recovery

Expired or base-changed PR leases preserve unpublished work in
`<pr-leases>/.recovery/*.bundle` with a home-bound manifest (`.pr-lease-recovery-home-id`
in `MIMIR_HOME`; never copy manifests between homes). See
[Retained PR checkout recovery](pr-checkout-recovery.md) for lease semantics and
PR-write retirement (`MIMIR_PR_WRITE_RETIREMENT`).

Operator commands (run with the agent's `MIMIR_HOME` and
`MIMIR_PR_CHECKOUT_LEASE_ROOT`):

```bash
mimir cultivate pr-lease recovery list
mimir cultivate pr-lease recovery restore <bundle-id>
mimir cultivate pr-lease recovery discard <bundle-id|lease>
# Root host/container operator only, outside an agent turn:
mimir cultivate pr-lease recovery restore --unverified <bundle-id>
```

- `list` outputs JSON with bundle ID, repository, PR, scope, branch, head,
  advertised heads, creation time, and availability/verification status.
- `restore` fast-forward restores one verified bundle into a matching idle live
  lease (refuses active turns, pending tests, dirty checkouts, or failed
  attestation; emits `pr_checkout_lease_recovery_restored` and marks the
  manifest consumed).
- `discard` (lease-root owner) marks a bundle or stopped lease superseded while
  retaining the bundle for manual restore.
- `restore --unverified` (real and effective root UID outside an agent turn)
  exports into a root-only `.recovery/operator-<bundle-id>` checkout (never an
  agent lease), posts an audit comment on the PR, and logs to
  `.recovery/operator-events.jsonl`.
- Legacy PR-write retirement commands: `mimir cultivate pr-retirement list`,
  `migrate`, and `rollback`.

## Authoring a plugin

### Provider contract

Selected plugins expose `register(registrar)` via their `mimir.plugins` entry
point. Registration runs once at startup before `PolicyRegistry` freezes.

Each registered tool must declare its flow direction, trigger tier, operation
class (`open`, `resource_scoped`, or `admin_required`), protected result domain
and origin, sink category and target/payload extractors,
`writes_code_or_state`, authority-profile memberships, and read-backend
membership. Missing metadata fails boot.

Plugins can add their own tools to existing profiles or define new profiles,
capabilities, shell mappings, and static principals, but cannot modify or remove
core policy. Plugin principals must use `plugin:<owner>:<local>` for both
canonical name and trigger, and may grant only their own registered tools.

### Lifecycle hooks

The entry-point object may optionally expose these attributes (sync or async):

| Attribute / signature | Contract |
| --- | --- |
| `startup_preflight(bundle)` | Runs before bridges and background tasks start. Raising or returning literal `False` aborts startup and triggers compensating teardown. |
| `turn_preflight(event, auth_context)` | Runs before approval handling, prompt assembly, or model execution. Raising or returning literal `False` rejects the turn. |
| `shutdown()` | Runs in enabled-provider order before bundle close (5-second timeout; errors logged, later providers still run). |
| `health()` | Returns a `dict[str, int | float | bool]` published under `/health`'s `plugins[name]` (5-second timeout; failures report `{"error": "health contributor failed"}`). |

### Registration API (`registrar`)

The owner-bound registrar in `mimir/plugins/registry.py` rejects duplicate IDs,
names, routes, or commands across providers:

```python
# Policy and authorization
registrar.register_tool(...)
registrar.register_capability(name, tier=...)
registrar.register_authority_profile(name, ...)
registrar.register_shell_profile_mapping(profile, shell_profile)
registrar.register_service_principal(principal)
registrar.register_scoped_action(...)

# Runtime hooks and integration
registrar.register_poller_hook("example-hooks", _hooks)
registrar.register_poller_properties(canonical, properties)
registrar.register_turn_hook("example-turn", _on_turn)
registrar.register_server_hook("example-server", _on_server)
registrar.register_credential_probe(...)
registrar.register_retained_checkout_operation(...)
registrar.register_retained_effect_lease(...)
registrar.register_policy_consumer_hooks(hooks)
registrar.register_scheduler_job("example-tick", "example-tick", self.tick)
registrar.register_cli_command("example-hello", _configure_cli, _dispatch_cli, operator=False)

# Web UI, prompts, and typed state
registrar.register_route("GET", "/api/v1/plugins/example/status", _status, role="user")
registrar.register_dashboard_entry("example-page", DashboardExtensionManifest(
    id="example-page", route_path="/example", label="Example", bundle="example.v1.js",
))
registrar.register_prompt_provider("example_memory", "channel_memory", 4096, _applies, _render)
registrar.register_state_slot(ExampleState)  # frozen dataclass
```

Key constraints:

- Routes must live under `/api/v1/plugins/<owner>/...` and are authenticated
  (`role="admin"` enforces server-side admin RBAC).
- Core poller identities and Cultivate-only poller properties
  (`github_activity`, `github_ci_watch`, `worklink_retained_checkout`) are
  reserved.
- `register_prompt_provider(name, section, max_bytes, applies, render, static=False)`
  attaches a bounded UTF-8 block to one of `channel_memory`, `feedback`,
  `core_proposals`, `session_summaries`, `usage`, `upcoming`, `commitments`, or
  `self_state` via the turn prompt's `use()` path (omitted on synthesis or
  untrusted active-ingest turns; `reader(path)` reads only trusted files).
- `register_state_slot(FrozenDataclassType)` declares one typed slot per owner
  accessed via `auth.plugin_state(owner)` / `with_plugin_state(registrar, val)`
  or `turn.plugin_state(owner)` / `set_plugin_state(registrar, val)`.

### Package manifest (`mimir-plugin.toml`)

All paths are package-relative and validated without importing disabled plugins
(see `tests/fixtures/plugins/example/mimir_example_plugin/` for an executable
reference):

| Key | Shape |
| --- | --- |
| `themes` | Package-relative skin JSON paths (e.g., `["skins/example.json"]`). |
| `[frontend]` | `api_major` (positive int), `module` (ES module), optional `css` and `assets` list. |
| `[dockerfile]` | `system_packages`, `build_args`, `users`, `directories` (absolute), `root_run`, `s6_services`. |
| `[defaults]` | Required `version`, optional `skills`, `prompts`, `scheduler_jobs`. |
| `[optional]` | `skills` array of `{ path = "...", forge = "..." }` tables (names unique across default and optional). |
| `[config.MIMIR_PLUGIN_<NAME>_<KEY>]` | `type = "string" | "integer" | "boolean"`, optional `description`, `secret`, `security`. |
| `[cli]` | Map of top-level CLI command name to boolean `operator` flag. |

### Skins and frontend bundles

Each skin JSON declares `id`, `label`, `version`, `chrome`, `panel`,
`characterRenderer`, and all 66 `--mimir-*` tokens defined in
`frontend/src/skins/types.ts` (no CSS `url()` / `@import` external fetches).
Assets are served from `/plugins/<name>/assets/<path>?v=<manifest-version>`.
Mimir does not set a CSP header; configure one in your reverse proxy if needed.

Effective default skin precedence: `?skin=` preview > user preference >
`MIMIR_WEB_DEFAULT_SKIN` > unique enabled plugin `"default": true` skin >
`neon-terminal`.

Compatible API-major-1 ES modules receive `window.mimirPluginHost` (`apiMajor`,
`react`, `reactDOM`, `reactDOMClient`, `uiKit`, `themeTokens`,
`authenticatedFetch`, `registerRoute`, `registerNavEntry`). Incompatible or
failing bundles are isolated with an admin notice without breaking core pages.
See [React dashboard extensions](react-dashboard-extensions.md).

### Docker image assembly and services

`mimir plugins dockerfile [--stage base|build|runtime|services] [--all-installed]`
emits deterministic build fragments from package metadata (without importing
plugins). `mimir scaffold-docker` embeds enabled plugins (`--all-installed`
includes disabled ones):

- **Third-party plugins:** PyPI scaffolds install exact pins after `mimir-agent`
  (supply private/local wheels); root `Dockerfile` uses `MIMIR_PLUGIN_PACKAGES`
  (comma-separated `dist==version`, never `mimir-cultivate`) and
  `MIMIR_PLUGIN_SELECTION`.
- **Cultivate:** PyPI deployments use `mimir cultivate setup` (which verifies
  and installs the matched `mimir-agent` + `mimir-cultivate` PyPI wheels into
  both controller and executor venvs; generic `mimir scaffold-docker --mode pypi`
  refuses Cultivate). Workspace scaffolds sync with `uv sync --all-packages`,
  and root `Dockerfile` source-mode builds require
  `MIMIR_INSTALL_MODE=source`, `MIMIR_PLUGIN_SELECTION=cultivate`, and
  `CHAINLINK_ARTIFACT_STAGE=chainlink-build` with matching
  `MIMIR_CONTROLLER_COMMIT` and `MIMIR_EXECUTOR_COMMIT`.
- **Image integrity & updates:** first-party package bytes are verified against
  root-owned retained wheels (`pip --no-compile`, `PYTHONDONTWRITEBYTECODE=1`),
  and interpreter startup hooks (`*.pth`, `sitecustomize.py`,
  `usercustomize.py`) must match build-time allowlists outside the controller
  venv. PyPI self-update paths (`request_mimir_update`, `mimir update --apply`)
  refuse core-only upgrades of a Cultivate image pair; rebuild with a matched
  release pair instead.
- **`s6_services`:** each service directory may contain only executable `run`
  and `type` (`longrun`). Service-bearing scaffolds install `s6-overlay` 3.2.0.2
  and wrap plugin scripts with `s6-setuidgid mimir`.

### Defaults, optional skills, and config

Selected plugins seed missing `[defaults]` into `skills/<plugin>-<skill>/`,
`prompts/<plugin>/`, and namespaced scheduler jobs without overwriting operator
edits; later versions open versioned defaults-upgrade proposals. Optional skills
install only on request:

```bash
mimir skills list-optional
mimir skills install --forge github
mimir skills install cultivate:github-poller
mimir skills install cultivate:github-ci-watch
mimir skills install cultivate:review
```

Pass `--restore` to back up a modified plugin skill to
`<home>/.mimir/plugin-skill-backups/` before replacing it. Unselected plugins'
skills are unavailable even if previously seeded.

Declared plugin config keys appear read-only and secret-redacted in
`/app/admin` (`plugin_config_rows()`).

## Testing a plugin

`tests/fixtures/plugins/example/` is a test-only reference plugin covering every
extension point (excluded from the published `mimir-agent` wheel). For
repository CI parity:

```bash
# Core only
env -u MIMIR_PLUGINS uv run pytest -q
# With Cultivate selected
MIMIR_PLUGINS=cultivate uv run --all-packages --extra dev --extra bench pytest -q tests plugins/cultivate/tests
# Full matrix (enforced + unenforced, skill tests, frontend)
sh scripts/test_full_access_control.sh
```
