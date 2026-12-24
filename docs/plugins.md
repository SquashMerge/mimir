# Plugins

Mimir plugins are **trusted, in-process Python code**. Install a provider
distribution locally or from a private package index; there is no marketplace,
remote fetch, or sandbox. Only operators should install and enable providers.
Enabling a provider grants it execution at startup, not an exemption from
Mimir's tool authorization, resource scope, sink, or information-flow gates.

## Discovery and enablement

Providers advertise an entry point in the `mimir.plugins` group. The owning
distribution must contain exactly one `mimir-plugin.toml`, readable from package
metadata without importing provider code. Its entry-point name must match the
manifest `name` and match `[a-z][a-z0-9-]*`. Required TOML string keys are
`name`, `version` (PEP 440), `license` (SPDX expression), and `requires_mimir`
(PEP 440 specifier for the installed Mimir version). The optional keys
`dockerfile`, `themes`, `frontend`, `defaults`, `optional`, `config`, and `cli` describe the
contributions below; other unknown top-level keys are rejected.

Export `MIMIR_PLUGINS=one,two` in the operator-owned **process environment**,
or `MIMIR_PLUGINS=all` to select every installed provider. Unset or empty
selects none; core tools are unaffected. Do not put this setting in the agent
home's `.env`: that file is agent-writable and cannot grant plugin execution.
Selection is fixed for the process lifetime; restart to change it. Disabled
providers' invalid or duplicate manifests are diagnostics only, while selected
missing, invalid, duplicate, or version-incompatible providers reject startup
by name. Disabled provider modules are not imported into the agent process;
operator-only CLI invocation is described below.

### Cultivate (optional coding provider)

#### Set up a Cultivate agent

Run `mimir cultivate setup` with both released packages installed (or
`uv run --all-packages mimir cultivate setup` in a development checkout). The operator workstation does
not need `MIMIR_PLUGINS`: the installer selects Cultivate in the generated agent
deployment, not in the operator's shell.
Before any other prompt or provisioning, setup displays the full shipped
Cultivate **Business Source License 1.1**, distinct from core Mimir's MIT
license, and requires `yes` or `accept`. Decline or EOF writes nothing.
Acceptance is saved once per user at
`${XDG_CONFIG_HOME:-~/.config}/mimir/cultivate-license-accepted.json` with the
license SHA-256, installed version and UTC timestamp; a changed license
requires acceptance again. Unattended first runs require `--accept-license`.

The installer asks for a GitHub repository and base branch, a bot login and
commit email, an owner name and email, a model spec (and an API key only for
API-backed models), and a local
deployment directory and loopback port. It shows the required fine-grained PAT
permissions and verifies the bot's identity, Write invitation, PR read and
Actions read before building. Setup resolves a matching pair of non-yanked,
Python 3.11 Linux-compatible `mimir-agent` and `mimir-cultivate` PyPI wheels.
By default it selects the latest common stable version, falling back to the
latest common prerelease. `--mimir-version` requires an exact common version.
The installer verifies both wheel downloads against their PyPI SHA-256 hashes,
then builds from a bounded local context derived from those wheel archives.
`manifest.json`, Compose and `build.sh` retain the exact version and both
hashes; rebuilding pins the two first-party wheels, not the entire dependency
closure. Transitive dependencies still resolve from the index independently in
each venv, so builds are not byte-for-byte reproducible.
Re-running setup preserves the saved version. To upgrade, pass an explicit
`--mimir-version` against the same PyPI-mode deployment directory. It
retains `compose.env`, the owner web key and all named volumes; generated files
are replaced only if they still match the hashes saved in `manifest.json`.
Source-era deployments cannot be upgraded, even with `--force`: create a new
deployment directory and migrate operator data explicitly. An edited generated file or an active Worklink
run or PR checkout lease prevents the upgrade unless `--force` is supplied.
On an image change, setup prints the previous image tag and a Compose rollback
command. After the agent moves to or from Claude, it asks you to rerun setup with the
previous model instead, because the old image needs its old settings. Wait for running work to finish before upgrading.
Use `--no-start` to rebuild and provision without starting the agent. If it was
running, setup checks for in-flight work and stops it before the build; if it was
already stopped, it remains stopped. Live health and web-key checks run when you
start normally on a later setup run. Setup prints the command to start it from
the deployment directory: `docker compose up -d agent`. This also supports a
fresh install, but does not retrieve the owner's web key or verify the live
deployment. After starting, re-run `mimir cultivate setup` with the same
deployment and settings **without `--no-start`** to retrieve `owner-web-key`
and run verification.

For a ChatGPT/Codex subscription, choose `--model-spec codex-plus:gpt-5.6-luna`
or enter that spec at the interactive prompt. The recommended Saga model is
`codex-plus:gpt-5.6-luna:low`; neither requires a model API key. You may
instead choose an `openai:` or `anthropic:` Saga model, which requires its own
API key. `--embedding local` is keyless; API embeddings require their usual
key. The image includes the `codex-plus` extra and the agent receives the
subscription spec as `MIMIR_MODEL_SPEC`; setup removes an obsolete
`OPENAI_API_KEY` from `compose.env` when no selected model or embedding uses it.

For a Claude subscription, choose `--model-spec claude-code:sonnet`. Run the
official `claude setup-token` on the operator machine and supply its OAuth token
with **either** `--claude-token-file /private/token` (mode 0600) **or**
`--claude-token-stdin`; interactive setup uses a hidden prompt. Never put a token
value in argv. Setup stores only `CLAUDE_CODE_OAUTH_TOKEN` in mode-0600
`compose.env` and removes stale `ANTHROPIC_API_KEY` entries. The default Saga
model is `claude-code:sonnet:low`; local embeddings need no API key.

On a **new** deployment this route also runs the builders on Claude Code. It
installs the official Claude CLI **2.1.326** and
`claude-code-feature-factory` **0.15.1** under `/opt/mimir-claude`, using that
plugin's vendored factory **0.15.1** for every epic control. Worklink YAML selects
`claude_code` and `feature_factory.host: claude_code`. Leaves use restricted,
contained subprocesses; factory drivers use the plugin's upstream tool policy
in a contained foreground subprocess. There is no OpenCode daemon, telemetry
plugin, config generation or login/readiness gate on this route.

`MIMIR_WORKLINK_HOST=claude_code`, `MIMIR_ENABLE_CLAUDE_CODE=1` and
`MIMIR_ENABLE_OPENCODE=0` select the matching root-image toolchain; inconsistent
switches refuse before installation. Workspace scaffolding accepts
`--worklink-host claude_code`. Legacy OpenCode/Codex and API-backed setup output
is preserved; an absent manifest `worklink_toolchain` means OpenCode.

An **existing** deployment keeps its builders. If the agent and its OpenCode builders
use the Codex subscription, rerun setup with `--model-spec claude-code:sonnet` to move
only the agent to Claude, and with a `codex-plus:` spec to move it back. Setup refuses
this for deployments on a provider API key, before it changes anything. Pass `--saga-model-spec` too: Saga may use
`claude-code:` or `codex-plus:` with a Claude agent, and defaults to the agent's
provider. Setup keeps the deployment's Mimir version unless you pass
`--mimir-version`, and refuses the switch if that version does not support it. After the switch:

- The builders keep their daemon, its Codex login and their model. Setup writes that
  model to Compose as `MIMIR_WORKLINK_MODEL_SPEC`, because the builders otherwise
  follow `MIMIR_MODEL_SPEC`. To choose another `codex-plus:` model, set that variable in
  `compose.env` and rerun setup; until then the value in Compose counts.
  `MIMIR_MODEL_REASONING_EFFORT` still applies to both. Setup refuses a level that
  Claude does not know, such as `xhigh`; to keep it for the builders, move it to
  `MIMIR_WORKLINK_REASONING_EFFORT`.
- The image has its own tag and adds the Claude CLI and adapter
  (`MIMIR_ENABLE_CLAUDE_CODE=1` with `MIMIR_ENABLE_OPENCODE=1`), without the Claude factory.
- The Claude token is requested once and kept on later runs. Moving back removes it
  from `compose.env`, even if it was there before the switch, because nothing else uses
  it. Supply it again for the next switch.

A deployment whose builders run on Claude Code cannot change to another provider,
even with `--force`: use a **fresh deployment directory**. Changing the builders'
host of an existing deployment is not supported either.

Offline verification does not prove live subscription access. After merge, the
operator owns live agent/Saga/leaf/epic/MCP/spawn checks and deployed token-grep
checks. See [credentials](credentials.md) for the leaf versus epic boundary.

To trace the Cultivate agent, pass `--otlp-endpoint https://collector.example.com`
(the HTTP(S) **base URL**, without `/v1/traces`). Setup rejects URL userinfo;
Mimir appends `/v1/traces`. `--otel-service-name` defaults to
`cultivate-<owner>-<repo>` from the repository slug. Use
`--tracing-capture-content` only when trace content is intended to leave the
agent. Collector headers are secrets: provide `--otlp-headers-file` (a mode-600
file), `--otlp-headers-stdin`, or `MIMIR_CULTIVATE_OTLP_HEADERS`; interactive
setup offers a hidden optional prompt. `MIMIR_CULTIVATE_OTLP_ENDPOINT`,
`MIMIR_CULTIVATE_OTEL_SERVICE_NAME`, and
`MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT=true|false` also configure these
settings. Setup installs the `otel` image extra and stores the headers only in
mode-600 `compose.env`; the manifest records only whether headers exist.
Reruns preserve tracing settings. Use `--otlp-endpoint none` to remove tracing
and its image extra, or an empty headers file/stdin (or empty
`MIMIR_CULTIVATE_OTLP_HEADERS`) to clear saved headers.

On the Codex subscription route, setup creates a private `<deploy>/codex` directory and mounts it at
`/home/mimir/.codex` in the agent. From the deployment directory, run the
**exact one-line login command printed by setup**:
`docker compose run --rm --no-deps --user 1001:1001 --entrypoint codex agent login --device-auth`.
The image includes the Codex CLI; it writes the login as the container user
directly into this deployment's private mount, even if the host operator has a
different UID. Login before rerunning setup to start the agent; without a valid
`auth.json`, setup refuses to start it and repeats the command. `--no-start`
still builds and provisions before login. Do not copy or mount the host's `~/.codex`: refresh
tokens are single-use, and sharing one login across deployments can revoke
the entire token family. Log in separately for **each** deployment. This is the
agent's login: the controller also seeds the Worklink daemon's credential store.

With OpenCode builders, Worklink uses a separate OpenCode 2.5.1 daemon, supervised by the
`worklink-opencode` s6 longrun as `worklink` (uid 1002). Setup starts the container
and waits at most 60 seconds for local daemon readiness. The Mimir workload is
gated, but the daemon remains available when login is missing. As `mimir`, the
controller automatically imports the agent's ChatGPT login through the authenticated
credential API; no second device-code login is required. Setup and direct Compose
startup both seed/reconcile before checking that the daemon has a usable login.
A missing, API-key-only or invalid agent login repeats the existing deployment
Codex login guidance. `--no-start` builds/provisions without probing the daemon.

If `codex login` changes to a **different ChatGPT account**, explicitly adopt
that account for Worklink. From the same deployment, run as the `mimir` controller:

```bash
docker compose exec --user mimir agent mimir worklink codex-reconcile --adopt-agent-account
```

The command lists the daemon's OpenAI credentials by account fingerprint,
replaces the differing active credential with the agent's login, and leaves an
already matching account unchanged. Automatic reconciliation refuses an account
mismatch, even after a daemon restart.

Reconciliation also runs before each leaf build and factory epic launch, and every
15 minutes by default (`MIMIR_WORKLINK_CODEX_RECONCILE_CRON`, default `*/15 * * * *`).
The newer access-token JWT expiry wins during legacy migration. All imports use
`expires: 0`, disabling OpenCode's own refresh for ChatGPT OAuth. Equal expiries
normalize legacy positive-expiry entries; identical normalized bundles do not write.
Write-back preserves all other Codex fields, takes codex-plus's `auth.json.lock`
flock, and atomically replaces `auth.json` with mode 0600. The controller proactively
refreshes within 20 minutes of JWT expiry through codex-plus's coordinated API,
then re-locks and re-reads before propagation. The agent's reactive 401 path uses
the same API; only that coordinated provider can spend the refresh token.
Keep custom reconcile intervals below 20 minutes. Delayed propagation can leave a
stale daemon access token, but not an independently refreshing token family.

The daemon's private HOME/config/data/state/cache and native credential SQLite
DB live under `/var/lib/mimir-worklink/daemon`, retained in the `worklink-daemon`
volume. Do not remove that volume during upgrades. Local health accepts
`locally_unexpired` or `refreshable_unverified`; the latter warns that refresh
and provider validity have not been checked. Missing, inactive, malformed,
invalid-zero-expiry or expired-without-refresh credentials refuse workloads.
Intentional sentinel credentials are healthy only while their real JWT is unexpired.
Local inspection never initiates OAuth or checks a subscription; controller
preflight reconciliation can proactively refresh through codex-plus.

Daemon telemetry is metrics-only by default when tracing is enabled: logs and
all three trace types are disabled. Content capture explicitly enables logs,
traces, prompts and model context. Any sensitive OTLP configuration (including
headers) disables daemon telemetry, with a setup/health explanation; no headers
are copied to daemon/build environment or config. Agent Python telemetry is
unchanged. See [Worklink daemon operation](internal/WORKLINK.md#opencode-2-daemon-operation).

Setup also asks **Where should operator alerts go? [web/discord/slack/none]**.
`web` delivers to the owner's authenticated `web-<owner>` chat and persists
alerts for the next visit, even when no browser is connected. `none` (the
unattended default) leaves alerts disabled and prints a reminder. Unattended
setup accepts `--operator-alert-adapter web|discord|slack|none` and, for bot
adapters, `--operator-alert-channel-id` plus mode-600
`--discord-token-file` or `--slack-bot-token-file` and
`--slack-app-token-file` (or their `-stdin`/`MIMIR_CULTIVATE_…` forms).
Missing credentials fail rather than prompting. Bot tokens are hidden on an
interactive terminal. Only the choice and channel ID are saved in the
deployment manifest; credentials are kept in mode-600 `compose.env`. Re-running
without alert flags retains the saved choice. Verification sends the fixed
message “Cultivate setup: operator alerts enabled” through the running agent's
alert tool; web setup also checks the authenticated chat history.

For **Discord**, create an application and bot in the
[Developer Portal](https://discord.com/developers/applications). Enable Message
Content Intent (and Server Members Intent when using member-role admission);
the bridge uses messages and reactions gateway intents. Copy the bot token.
Invite it with the `bot` scope and View Channels, Send Messages, Read Message
History, Add Reactions and Attach Files permissions:
`https://discord.com/oauth2/authorize?client_id=<application-id>&scope=bot&permissions=101440`.
Enable Developer Mode and copy the numeric ID of the alert channel.

For **Slack**, create an app at [api.slack.com/apps](https://api.slack.com/apps),
enable Socket Mode and create an app-level `xapp-…` token with
`connections:write`. Add the bot scopes `chat:write`, `channels:history`,
`groups:history`, `im:history`, `im:write`, `mpim:history`, `reactions:write`,
`users:read`, `users:read.email`, `files:write`; subscribe to `message.channels`,
`message.groups`, `message.im`, `message.mpim`, `app_mention`, and
`reaction_added`. Install the app to the workspace, copy its `xoxb-…` bot
token, invite the bot to the alert channel and copy its C/G channel ID.
Both bot choices build the matching image extra and limit inbound messages to
that channel with mentions required.
Setup prefers executable `tools/verify` or `scripts/verify` (including `.sh`
variants) over language-default test commands. Rust nextest uses a versioned
prebuilt binary, taking a `cargo-nextest@X.Y.Z` workflow pin when present;
Python uv is explicitly pinned. For additional repository-declared tools, see
[project tools](project-tools.md): schema, trusted branch provenance, installation
limits, worker image checks (including `--no-start`) and read-only drift inspection.
Installing tools does not add bash permissions.
Rust setup enables checksum-pinned `sccache` by default (`--sccache`;
`--no-sccache` opts out). The `worklink` and `mimir` users have separate
persistent cache volumes and private socket directories. The wrapper selects
them by effective UID. Each cache defaults to a 20G cap configurable via
`--sccache-cache-size`. Rerun setup with the updated release to provision the
volumes on an existing deployment. Rust `repo_test` legs and setup steps inherit
deployment `RUSTC_WRAPPER`, `SCCACHE_DIR`, and the configured cache size.
Explicit step/leg values take precedence. A step is
Rust when its command is `cargo …` (including an absolute cargo path), or its
declared env contains `CARGO_HOME` or `RUSTUP_HOME`. Only the executable,
non-symlink setup path `/usr/local/bin/sccache` is inherited as the wrapper;
invalid deployment values are ignored with a `repo_test_sccache_ignored` event.
These defaults come from the deployment environment, not repository files or
PATH discovery. Snapshot target directories remain separate; only compiler
artifacts are cached. If the wrapper falls back to compiling without sccache,
the affected step or leg reports `cache: fallback` and `cache_cause`.
See [repair lane guidance](internal/WORKLINK.md#repair-validation-declare-builder-equivalent-suites).
The target working checkout is `/workspace/<repo-name>`. Setup also clones the
same origin and base branch into the persistent Worklink volume at
`/workspace/worklink/base/<repo-name>` and sets `WORKLINK_REPO` to that dedicated
base. An existing base must be clean, on the declared branch and have the
declared origin; reconcile a mismatch manually before retrying. The repository
inventory keeps `/workspace/<repo-name>` as the working checkout and explicitly
sets `worklink_base: /workspace/worklink/base/<repo-name>` on that repository's
`repositories.yaml` entry. Worklink's repository selection and PR-completion
checks recognize only that exact alternate path, and only beneath a declared
`rw` allowed root. Omitting `worklink_base` preserves working-checkout-only
selection; directory names alone never confer trust.
Select `--worklink-gate local|ci` (default `local`) to set the repository's
Worklink gate mode. In `ci` mode, `--quick-gate-command "<cmd>"` optionally
configures the quick verification command; it is invalid in `local` mode.
Both settings are saved in the deployment manifest and repository inventory;
omitting the flags on a rerun preserves the saved values. Existing declarations
missing these fields are back-filled if otherwise identical. Explicit conflicting
values require reconciliation or `--force`.
Select `--auto-review all|requested-only` (default `all`) to control automatic
reviews of collaborator PRs. In `requested-only` mode, the bot reviews a PR
when its GitHub login is a requested reviewer, including later pushes while
the request remains; mentions, issue notices and remediation of its own PRs
continue normally. Setup prompts for this choice on a first interactive run,
saves it in the manifest and `repositories.yaml`, and preserves it on upgrade.
An existing repository declaration without `auto_review` defaults to `all`;
setup back-fills the field. Explicit conflicting values require `--force` or
manual reconciliation.
GitHub PR remediation has a fixed ownership rule independent of `auto_review`:
the bot must have authored the PR, Worklink must have published it, or a
repository collaborator must have assigned the bot or explicitly asked it to
take on the change in an @-mention. A review request alone does not count.
Unassigning the bot revokes assignment-based eligibility; a separate explicit
mention handoff still applies. `base_update: always` only controls when to
update an already eligible PR. Look for `pr_remediation_skipped_not_owned`
in poller signals for per-tick counts of bypassed remediation candidates.
Factory epics default on. Use `--factory-epics` / `--no-factory-epics` to set
`MIMIR_FACTORY_EPICS_ENABLED=1` / `0` in the agent environment. Setup records
`factory_epics` in the deployment manifest; omitting the flag preserves a saved
choice, and existing manifests without a value become enabled without `--force`.
When disabled, tracker triage files plain leaves; existing ready, actionable epics
produce a deduplicated operator notice naming their IDs rather than stalling silently.
Pass `--heavy-lock-dir <host dir>` to join a heavy-run lease shared with other
agents on the same host; [Sharing a host's heavy-run lease](#sharing-a-hosts-heavy-run-lease)
covers what to decide first. Setup mounts the directory into the agent at
`/mimir-heavy-locks` and sets `MIMIR_HEAVY_LOCK_FILE=/mimir-heavy-locks/heavy.lock`
and `MIMIR_HEAVY_LOCK_TIMEOUT=14400`. Override the timeout with
`--heavy-lock-timeout <seconds>` (ASCII digits, 60..86400). It covers queueing
for the lease plus running the command, not just execution time. Worklink passes
both settings to builder sessions, the builder relay, gates and leased `repo_test`
legs. Commands join the lease through
`scripts/heavy_run.sh` (an atomic-`mkdir` directory lease with heartbeats, which
works across a VM bind mount where kernel `lockf` locks do not); the repository's
test command must use it. The directory must already exist and be writable by
container uids 1001 and 1002; on Linux hosts that means mode `0777`, not a
sticky `1777`, because waiters retire other holders' stale leases. Each lease
generation is created `0777` with `0644` files regardless of the holder's
umask, so participants need no shared group. `none`
for `--heavy-lock-dir` clears both settings; omitting the flags on a rerun
preserves them. Without a shared directory, no timeout is written. Outside setup,
an unset timeout is not forwarded, so `heavy_run`'s own default applies.
The main pool has two slots by default. A command run with `MIMIR_HEAVY_TIER=medium`
holds one, and medium is the default (an unset tier, including an agent environment
that sets none, since 2026-12-15); `large` holds all main slots and runs alone,
after the small lane drains. Runnable mediums can backfill past
class-blocked jobs and non-head large jobs. At the head of the queue a large job
captures slots as they free, so later mediums cannot starve it.
A waiter that loses the head gives back any slot it reserved. Worklink forwards
a `medium` or `large` tier set in the agent's environment the same way as the
timeout (anything else fails closed); setup does not write one. Use `large`
only for timing and benchmark runs that need a quiet machine. Enable shared
medium work once all helpers know about both main slots: a slot-1-only helper
can start beside a running slot-2 medium.

To keep a project's memory-heavy builds from overlapping while leaving other
medium work free to run, tag each affected lease acquisition with the same
`MIMIR_HEAVY_EXCLUSIVE_CLASS`, for example
`env MIMIR_HEAVY_EXCLUSIVE_CLASS=rust-lib sh scripts/heavy_run.sh cargo test --lib`.
Set a default in the agent's environment to carry it through Worklink to
builder sessions, the builder relay, gate leases and leased `repo_test` legs.
Use a class only for the commands that need it; empty means unclassed. Large
and small jobs ignore the class for admission. An older medium helper may
still wait behind a class-blocked job or a non-head large job, causing newer
mediums behind it to wait as well. Update every participant to enable backfill
and exclusivity across the lease, including helpers in participating repositories
and the executor image. Update the Worklink relay alongside the helpers before
using per-command class overrides in builder sessions. See
[Medium-job exclusivity classes](configuration.md#medium-job-exclusivity-classes).

`--embedding local` (the default) selects `voyageai/voyage-4-nano` at 1024
dimensions on CPU. Its query and document vectors share Voyage 4's embedding
space with `voyage-4-lite`, so a keyless Voyage 4 deployment can fall back
without re-embedding at supported dimensions (2048, 1024, 512 or 256).
Setup builds with `local-embeddings` and prefetches the pinned model into the
persistent `/home/mimir/.cache/huggingface` volume during provisioning; the
first turn and an offline container restart can use that cached revision.
For manual Linux installs, select the CPU torch wheel from
`https://download.pytorch.org/whl/cpu` before installing
`mimir-agent[local-embeddings]`.

For unattended runs, use `--help` to see the corresponding flags or set
`MIMIR_CULTIVATE_REPO`, `MIMIR_CULTIVATE_BRANCH`, `MIMIR_CULTIVATE_BOT_LOGIN`,
`MIMIR_CULTIVATE_BOT_EMAIL`, `MIMIR_CULTIVATE_OWNER`,
`MIMIR_CULTIVATE_DISPLAY_NAME`, `MIMIR_CULTIVATE_OWNER_EMAIL`,
`MIMIR_CULTIVATE_MODEL_SPEC`, `MIMIR_CULTIVATE_DEPLOY`, and
`MIMIR_CULTIVATE_PORT`. Pass secrets via `--github-token-file` and
`--model-key-file` for API-backed models (private mode-600 files), their `-stdin` counterparts, or
`MIMIR_CULTIVATE_GITHUB_TOKEN` / `MIMIR_CULTIVATE_MODEL_KEY`. Never put a key
in a command-line argument. The installer writes `compose.env` and the owner's
web key as separate mode-600 files and does not print either key.

The generated Compose binds only to `127.0.0.1`, has an init service to own
the named volumes, and selects Cultivate in the **process environment**. Setup
also writes a `build.sh` pinned to the first-party wheel pair. Transitive
dependencies are independently resolved, not locked by this script. Setup
provisions the checkout, repository inventory, Chainlink agent identity
(`cultivate-worklink`), Worklink config, dedicated base, optional GitHub pollers,
and owner key before starting the agent. Issues are tracked in Chainlink in
`/home/mimir/agent`. From the deployment directory, file and arm a leaf with:

```sh
docker compose exec -w /home/mimir/agent agent chainlink issue create "<title>" --description "<acceptance and review criteria>" --priority medium
docker compose exec -w /home/mimir/agent agent chainlink issue label <issue-id> worklink:ready
```

Setup writes `<home>/worklink.yaml` from the repository inventory, selecting
OpenCode, a 5400-second run timeout, and autonomous local-subprocess dispatch. Reruns preserve an
operator-edited config; use `--force` to replace it intentionally. It then checks health, plugin
selection, repository binding, poller scheduling, and a web-chat reply. Re-run
the same command to repair missing provisioning without replacing operator
secrets. Use `--rotate-web-key` only when intentionally revoking the old key.

Coding is supplied by the separately packaged `mimir-cultivate` distribution
(`BUSL-1.1`), not by an extra on the MIT `mimir-agent` distribution. From a source
checkout, `uv sync --all-packages` (plus your usual `--extra` flags) installs
both; a plain `uv sync` or `uv sync --extra …` removes it again. Independent
source-mode images build it from the pinned source commit with explicit
`--build-arg MIMIR_INSTALL_MODE=source`, `--build-arg MIMIR_PLUGIN_SELECTION=cultivate`
and `--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` (see
[Docker image assembly](#docker-image-assembly-and-services)). Then set
`MIMIR_PLUGINS=cultivate` in the operator-owned process environment and restart.
Installing without selecting does not activate or import the provider.
Selecting without installing it fails startup. The retired `MIMIR_CODING_ENABLED`
flag cannot enable coding. Core alone keeps the chainlink tracker, ACP, hands,
proposal PR lane and generic shell.

#### Sharing a host's heavy-run lease

The heavy-run lease is a host-wide queue for heavy commands such as full test
suites and builds. Bots, CI runners and scripts on one machine can share it so
their heavy jobs take turns instead of competing for CPU and memory. It is off
by default. This section covers what a deployer decides and does. The details
are in the `--heavy-lock-dir` paragraph above and in the configuration
reference: the `MIMIR_HEAVY_*` rows of its environment table and
[Heavy-run lanes](configuration.md#heavy-run-lanes).

**To not use it,** do nothing. With `MIMIR_HEAVY_LOCK_FILE` unset or empty,
`scripts/heavy_run.sh` runs its command directly, with no queue and no wait,
and Worklink takes no lease for builders, gates or `repo_test`
(`scripts/heavy-small.sh` still applies its small-lane run limits). To leave a
lease chosen earlier, rerun setup with `--heavy-lock-dir none`.

**To use it:**

1. Create one host directory for the lease, writable by every participant,
   including container uids 1001 and 1002, and not sticky: on Linux, mode
   `0777`, not `1777`.
2. Pass `--heavy-lock-dir <dir>` (and optionally `--heavy-lock-timeout`) to
   `mimir cultivate setup` for each bot on the host. Setup mounts the directory
   at `/mimir-heavy-locks` and sets `MIMIR_HEAVY_LOCK_FILE` and
   `MIMIR_HEAVY_LOCK_TIMEOUT`. These two names plus `MIMIR_HEAVY_TIER`,
   `MIMIR_HEAVY_EXCLUSIVE_CLASS` and `MIMIR_HEAVY_MAIN_SLOTS` are exact-name
   implicit exceptions to the poller `MIMIR_` deny. With a configured lease,
   Worklink forwards them from the agent environment to builder sessions, the
   builder relay, controller-owned gates and leased `repo_test` legs
   (`repo_test` also passes on a timeout-tool override).
3. Route the repository's heavy commands through the wrapper. The lease sees
   only commands run as `sh scripts/heavy_run.sh …`; a repository other than
   mimir needs its own copy of `scripts/heavy_run.sh` and `scripts/heavy_run.py`.
   Worklink adds two cases of its own: `repo_test` runs its legs under the lease
   (except focused Rust runs), and its `pytest` guard leases a non-focused
   `pytest` run. For a gate, Worklink takes the lease itself, with queue time
   accounted separately from run time, only when the **whole** gate command is
   a standalone `sh scripts/heavy_run.sh …` or an `&&` chain in which every leg
   is one (`/bin/sh` and `./scripts/heavy_run.sh` also match). Any other shell
   syntax, such as a redirection, pipe, `;`, variable or glob, or a chain with
   an unwrapped leg, makes the whole gate run as one ordinary shell command
   without that controller-managed lease. Wrapping only some legs isn't enough.
   Anything that never reaches the wrapper runs outside the queue, unseen by it.
4. Join every other participant the same way. A self-hosted CI runner or a
   script on the host sets `MIMIR_HEAVY_LOCK_FILE=<dir>/heavy.lock`, the file
   the bots see as `/mimir-heavy-locks/heavy.lock`. It needs Python 3 and a
   `timeout` that accepts `-k`: GNU coreutils (`gtimeout` on macOS), or the tool
   named by `MIMIR_HEAVY_TIMEOUT_TOOL`. Settings that shape the queue, such as
   `MIMIR_HEAVY_MAIN_SLOTS` and `MIMIR_HEAVY_SMALL_SLOTS`, should match on every
   participant. Worklink forwards the main slot count if set; otherwise the
   helper defaults to two. Worklink doesn't forward the small slot count.
   Each setting's row says what a mismatch does.
5. Update every participant before relying on newer lease behavior. Mixed mimir
   versions can share a lease, but each caller follows only the rules its own
   helper knows: for example, an older helper that is waiting sees only the
   first main slot and can start beside a medium job.

Each command picks a tier with `MIMIR_HEAVY_TIER`:

- `medium`, the default, holds one main slot, so medium jobs can run side by
  side up to the configured main slot count. Use it for untimed heavy jobs,
  with a class for memory-heavy jobs of the same kind.
- `large` holds every main slot and waits for running small jobs, so it runs
  alone. Use it only for timing and benchmark runs that need a quiet machine.
- `small` (`scripts/heavy-small.sh`) is a separate lane with its own slots and
  a wall-clock cap, for short jobs such as lint and focused tests.

Worklink's controller and relay use only `medium` and `large`.

**The small-lane memory gate** (`MIMIR_HEAVY_SMALL_MIN_FREE_GIB`; see
[Small-lane memory gate](configuration.md#small-lane-memory-gate)) holds the
next small-tier job while host free memory is below a floor. Check its scope
before turning it on:

- It affects only small-tier jobs. Worklink's own leases are never small-tier,
  and Worklink doesn't forward this variable, so a deployment whose only
  participants are bots gets nothing from it. It is for small-tier callers on
  the host, such as scripts and other agents' wrappers.
- It needs the publisher, `sh scripts/heavy-small.sh --publish-host-memory`,
  running on a macOS host under a supervisor such as `launchd`. The publisher
  refuses any other platform; when the bots run in a VM on a Mac, run it on the
  Mac. On a Linux host, leave the variable unset. Without a fresh snapshot the
  gate admits jobs as usual and logs why.
- Setup has no flag for the floor or the publisher. Set the variable on each
  small-tier caller and run the publisher yourself.
- The value must be a non-negative integer. Anything else makes every
  small-tier job on a configured lease exit at startup with
  `heavy_run: cannot use configured lease`.

#### Upgrading a coding deployment

Before this split, coding was core functionality behind `MIMIR_CODING_ENABLED`.
Upgrading such a deployment without the steps below boots a core-only agent:
it keeps running, but Worklink, the GitHub and CI pollers, the Forge/PR tools and
OpenCode are gone. Boot logs a warning when that happens, for each of
`MIMIR_CODING_ENABLED` and a home `worklink.yaml` or `repositories.yaml` that no
selected plugin owns. Startup does not fail.

1. **Install Cultivate from the same source as core.**
   - Source checkout (systemd, `uv run`, or the workspace scaffold):
     `uv sync --all-packages --extra <your extras>`. Keep `--all-packages` on
     every later `uv sync`, including any wrapper script. The workspace-mode
     `start.sh` that `mimir scaffold-docker` generates does this when Cultivate is
     selected at scaffold time.
    - Root `Dockerfile` in source mode: rebuild with `--build-arg MIMIR_INSTALL_MODE=source`,
     `--build-arg MIMIR_PLUGIN_SELECTION=cultivate` and
     `--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` (and
     `--build-arg MIMIR_ENABLE_OPENCODE=1` for the OpenCode CLI the coding tools
     require). Do not list `mimir-cultivate` in `MIMIR_PLUGIN_PACKAGES`; the
     build refuses it.
    - PyPI-mode Cultivate: use dedicated `mimir cultivate setup` in a new
      deployment directory. The generic PyPI scaffold refuses Cultivate rather
      than silently installing a source overlay.
2. **Select it in the process environment.** Set `MIMIR_PLUGINS=cultivate`
   where the supervisor starts Mimir: shell export, systemd `Environment=`, or
   compose `environment:`/`env_file`. The agent home's `.env` cannot select
   plugins; a value there is ignored with a warning.
3. **Remove `MIMIR_CODING_ENABLED`** from the home `.env` and the deployment.
   It is ignored.
4. **Restart and check.** `mimir plugins list` shows `cultivate` enabled, and
   boot logs no `CODING IS DISABLED` or `no selected plugin owns it` warning.
   Selected coding also needs the OpenCode CLI on `PATH` and an absolute
   `MIMIR_PR_CHECKOUT_LEASE_ROOT`; startup names any that are missing.

Your `worklink.yaml`, `repositories.yaml` and existing Worklink state are read
unchanged once Cultivate is selected.

#### Worklink operations

Use `mimir worklink status <issue-id> --home <agent-home>` to inspect a leaf's
run and active dispatch incident. An active incident shows `failure_kind`,
`signature`, `occurrence_id` and `failed_at`.

To release a dispatch-failure hold without executing the job:

```sh
mimir worklink clear-incident <issue-id> --home <agent-home> --reason "Infrastructure fault repaired"
# Optionally pin the exact incident inspected in status (either or both flags):
mimir worklink clear-incident <issue-id> --home <agent-home> --reason "Infrastructure fault repaired" --signature <signature> --occurrence <occurrence_id>
```

The command refuses absent/inactive incidents, mismatched pins, active runs or
claims, unreadable/invalid state, and an empty reason. It serializes the ledger
update, preserves the incident's other fields (including prior-attempt refs),
records the operator, timestamp and a scrubbed reason bounded to 1000 characters,
emits `worklink_incident_cleared`, and comments on the Chainlink issue. An audit
delivery failure reports that the incident was cleared and exits nonzero.
Labels, claims, worktrees and `refs/worklink/<id>/<n>` are untouched. If the issue
is still `worklink:ready`, the next autonomous scan can dispatch it under normal
admission rules, with its previous attempt available to the retry.

For a retained local leaf, use:

```sh
mimir worklink clear-leaf-state <issue-id> --worker-id <exact-recorded-worker-UUID> --home <agent-home>
```

This read-only retirement check never signals a live worker. It requires the
recorded executor instance, supervisor PID and process birth identity, refuses
live or unverifiable trees, and durably logs `worklink_leaf_state_cleared` before
removing state. Claims, labels, publication intents and checkouts are unchanged.
After an executor restart, startup reconciliation and `worklink stop` can also
recover dead leaves automatically. A changed kernel boot/PID-namespace-init birth
proves the previous namespace's tree exited, without confusing the newly started
daemon with stale descendants. For executor-only restarts in the same namespace,
the privileged proof conservatively refuses while **any** live Worklink-UID process
remains (including unrelated workers); stop those processes or retry after they
finish. Legacy records without an instance
identity still fail closed unless executor cancellation or an existing durable
retirement proof establishes cleanup. This protocol update requires an executor
image rebuild/redeploy.

For retained factory records, `mimir worklink archive-factory-run <issue-id>
--home <agent-home>` archives factory control-plane state. For a quiescent legacy
factory store, `mimir worklink clear-factory-runtime <exact-attempt-directory>
--home <agent-home> --confirm-quiescent` performs operator-confirmed runtime
cleanup; verify all driver, specialist and external store users have stopped
before using this destructive command.

Cultivate supplies Worklink, Forge/repository/CI tools, OpenCode execution,
coding defaults, the Factory Runs and PR-board pages and the `squashmerge`
default skin. The Coding status prompt block appears only for operator turns
and includes only server-owned in-flight builds and PRs under remediation.
Factory Runs and PR-board APIs are registered under
`/api/v1/plugins/cultivate/`; administrative actions remain server-side
admin-gated. The brand logo is used unchanged on Cultivate overview/about only;
it is not a core asset or a navigation icon. Brand assets have their own
`brand/LICENSE`, separate from both the MIT core and Cultivate's BSL license.

Use `mimir plugins list` for a human-readable inventory, or
`mimir plugins list --json` for an array of objects with `name`, `version`,
`license`, `distribution`, `enabled`, and `diagnostic` fields. Absent manifest
values are `null` in JSON; diagnostics describe invalid/duplicate manifests.
Listing reads only installed package metadata and process selection: it does
not import providers, load agent-home configuration, or start the runtime.
The optional `[cli]` manifest table lists top-level command names with boolean
operator flags. An installed, unselected provider's operator command may run in
the operator's CLI process after its live registration is checked against the
manifest; non-operator commands require `MIMIR_PLUGINS=<name>` and report that
selection explicitly. Neither discovery nor `mimir run` imports unselected
providers. For a legacy provider without `[cli]`, an unknown command word is
reported with the installed unselected providers' selection hints, without
importing them. `mimir --help`
points to `mimir plugins list` for advertised commands.

## Provider contract

Selected providers expose `register(registrar)` through their entry point.
They register at startup before the policy registry freezes; subsequent writes
are rejected. Each tool declares its flow direction, trigger tier, operation
class (`open`, `resource_scoped`, or `admin_required`), protected result domain
and origin, sink category and destination/target/payload extractors,
`writes_code_or_state`, authority-profile memberships, and read-backend result
membership. Resource-scoped plugin tools declare a channel or repo/PR scope;
repo/PR tools also need an existing typed action. Missing metadata fails boot.
Plugins can add their own tools to existing profiles or define new profiles,
capabilities, shell mappings and trusted service principals; they cannot
change core tool policy or remove core memberships. New plugin profiles and
static plugin principals can grant only that provider's own registered tools.
A plugin principal's canonical name and trigger must each use
`plugin:<owner>:<local>` (a nonempty local component without colons), and its
authority profile must belong to the same provider. Sink policies and capability
tier are derived from tool declarations: principals cannot supply raw
`sink_policies`, filesystem roots, tier overrides, or privileged core flags.
No per-tool grant is needed: profile eligibility remains subject to the existing
authorization checks.

## Lifecycle hooks

The object returned by the entry point may expose these optional **attributes**
alongside `register(registrar)`; there is no separate lifecycle registration API:

| Attribute / signature | Contract |
| --- | --- |
| `startup_preflight(bundle)` | Receives the published agent runtime bundle before bridges and background startup work begin. A raised exception or the literal result `False` rejects startup by plugin name and triggers compensating teardown. |
| `turn_preflight(event, auth_context)` | Receives the inbound `AgentEvent` and server-prepared authorization context before approval handling, prompt assembly, or the model/tool runner. A raised exception or the literal result `False` rejects the turn by plugin name. |
| `shutdown()` | Runs in enabled-provider order before the runtime bundle closes and the clean-shutdown marker is written. Called at most once, including startup compensation; failures are logged and do not skip later providers or core teardown. |
| `health()` | Returns a `dict` of identifier-style string field names to finite JSON-serializable numeric (`int`, `float`) or boolean values. Contributions appear under `/health`'s `plugins[plugin_name]`. Strings, nested objects, non-finite numbers, and other invalid results are rejected. |

Hooks may be synchronous or asynchronous; returned awaitables are awaited.
Preflights have no manager-level timeout. Only the literal `False` rejects a
preflight result (`None` is a normal successful return). Shutdown and health
calls have a **5-second timeout** per invocation/await: synchronous calls run
in a worker thread, and an awaitable returned by a synchronous call gets its
own 5-second bound. Timing out a worker does not forcibly stop its thread.
Health hook lookup, execution, timeout, or validation failures produce only
`{"error": "health contributor failed"}` in that provider's namespace, without
exposing exception details or taking down `/health`.

## Registration and runtime contributions

Registration uses the selected provider's `register(registrar)` once, before
the frozen policy is published. The registrar is owner-bound; duplicate IDs,
names, job IDs, CLI commands, dashboard entries and routes fail rather than
replace another contribution. For example, the installed test-only provider in
`tests/fixtures/plugins/example/` registers:

```python
registrar.register_poller_hook("example-hooks", _hooks)
registrar.register_scheduler_job("example-tick", "example-tick", self.tick)
registrar.register_cli_command("example-hello", _configure_cli, _dispatch_cli)
registrar.register_route("GET", "/api/v1/plugins/example/status", _status)
registrar.register_dashboard_entry("example-page", DashboardExtensionManifest(
    id="example-page", route_path="/example", label="Example", bundle="example.v1.js",
))
registrar.register_prompt_provider("example_memory", "channel_memory", 4096, _applies, _render)
registrar.register_state_slot(ExampleState)  # a frozen dataclass type
```

The hook callable returns `PollerHooks` (for example, a
`recovery_relevance` factory). Plugin skill `pollers.json` is packaged under
the declared skill defaults; hook code comes from the selected provider module,
not from importing a script inside a skill directory. Core poller identities
remain reserved, and poller properties (`github_activity`, `github_ci_watch`,
`worklink_retained_checkout`) and the retained checkout operation are accepted
only from core or the selected first-party Cultivate owner; any other owner is
refused at registration. Poller service authority still requires
registered capabilities/profiles and `build_trigger_service_principal` checks.
Scheduler declarations are attached via `Scheduler.register_callable` after
core jobs and before reload/start; both name and job-ID conflicts reject boot.
CLI commands contribute an argparse `configure(subparsers)` function and a
`dispatch(args)` handler; core commands keep their parsers/behavior, including
the default `run`. `mimir plugins list` remains metadata-only even when plugins
are enabled. Backend route handlers are async aiohttp request handlers: use
`register_route(method, path, handler, role="user")`, with `role="admin"` for
admin-only routes. Routes must be under `/api/v1/plugins/<owner>/...` and are
authenticated; admin routes receive a separate server-side role check (nav
visibility is not authorization). Dashboard entries use the trusted-first-party
`DashboardExtensionManifest` with a unique `id` and in-app `route_path`;
enabled entries are shown in the existing dashboard shell.

### Turn prompt blocks and state

`register_prompt_provider(name, section, max_bytes, applies, render, static=False)`
requires a globally unique flat IFC-domain name without `:`, a positive byte
budget and one of `channel_memory`, `feedback`, `core_proposals`,
`session_summaries`, `usage`, `upcoming`, `commitments`, `self_state`. Providers
are sorted by name within a section. `applies(auth, event)` and
`render(auth, event, reader)` run per turn in worker threads; exceptions omit
that block rather than failing the turn. `reader(path)` reads only
server-owned files or home files accepted by `_prompt_file_is_trusted`. A
refused read omits the entire block and emits a content-free event; only
actually served resources receive host-authored `TRUSTED`/`INFORMATIONAL`
labels. Output is UTF-8 capped at a codepoint boundary with a visible suffix
within `max_bytes`, with one over-cap event for that provider/turn. Blocks are
inserted through the turn prompt's `use()` path, not graph or cached system
prompt reconstruction; synthesis-only and untrusted active-ingest paths do not
receive them. `static=True` disallows reader calls and caches the first rendered
text for the process lifetime; authors must supply genuinely byte-stable text.

`register_state_slot(FrozenDataclassType)` declares one typed slot per owner
before freeze. Host-mediated `auth.plugin_state(owner)` and
`auth.with_plugin_state(registrar, value)`, or `turn.plugin_state(owner)` and
`turn.set_plugin_state(registrar, value)`, validate the registrar's owner and
the declared type. Auth state travels with live subagent, shell-spawn and ACP
continuation carriers; turn state is live per turn and child snapshots. Poller
durable recovery does not serialize continuation state: it reconstructs live
authority instead. These checks protect host APIs, **not** against arbitrary
operations by trusted in-process Python.

## Package manifest contributions

Paths in the following keys are relative to the package containing the one
`mimir-plugin.toml`, not to the agent home. Package inventory and containment
are validated without importing a disabled provider. An enabled provider with
missing/escaping package resources fails validation. Use the
`tests/fixtures/plugins/example/mimir_example_plugin/` manifest and assets as
an executable reference (it is a test fixture, not a published Mimir plugin).

| Key | Shape |
| --- | --- |
| `themes` | Array of package-relative JSON skin paths, e.g. `["skins/example.json"]`. |
| `[frontend]` | `api_major` positive integer, required `module` ES-module resource, optional `css` resource and `assets` array of package-relative files. |
| `[dockerfile]` | `system_packages: string[]`, `build_args: {NAME: "default"}`, `users: string[]`, `directories: string[]` (absolute), `root_run: string[]`, `s6_services: string[]` (package-relative service directories). |
| `[defaults]` | Required string `version`, and optional arrays `skills` (directories), `prompts` (files), `scheduler_jobs` (files). |
| `[optional]` | `skills` is an array of tables with required package-relative directory `path` and optional `forge` tag (lowercase name, e.g. `{ path = "defaults/skills/github-poller", forge = "github" }`). Names must be unique across default and optional skills; unknown fields are rejected. |
| `[config.MIMIR_PLUGIN_<NAME>_<KEY>]` | Each declared key has `type = "string" | "integer" | "boolean"`, optional `description`, `secret` and `security` booleans. Hyphens in the plugin name become underscores in the prefix; normalized-name collisions are rejected. |

### Skins and frontend bundles

Each skin JSON needs `id`, `label`, `version`, `chrome`, `panel`,
`characterRenderer` and a **complete** set of the 66 `--mimir-*` token names
defined by `frontend/src/skins/types.ts` (including the eight trigger-color
tokens). The host maps `label` to the frontend `name` and token names to their
camel-cased bootstrap representation. `characterRenderer` declares a kind,
variant, `componentSlot: "agent-character"`, assets, state map, fallback state
and expression/motion capabilities; consult `skins/example.json` for the exact
structure. Optional `assets` and renderer asset `href` paths must be local
package files. Optional `fonts` provide a family and local `src` entries with
`url` and `format` (`woff2`, `woff`, `truetype`); only declare fonts actually
shipped in the distribution. Token values cannot contain CSS `url()` or
`@import`/external URLs; frontend CSS rejects external `@import` or
`url(http:|https:|//|data:)`. No third-party font or asset fetch is part of
this contract. Enabled files are served at
`/plugins/<name>/assets/<package-relative-path>?v=<manifest-version>`;
version-matching requests have immutable caching, others no-store. Path
containment and inventoried assets are checked on serve. **This repository
does not set a CSP header**: same-origin URL validation and serving are not a
sandbox or a deployment-wide CSP policy. Operators needing a CSP must configure
it separately.

One skin per provider can set `"default": true`. Effective default is the
process-owned `MIMIR_WEB_DEFAULT_SKIN` if set, else the unique enabled plugin
default, else `neon-terminal`. An unknown operator skin ID or multiple plugin
defaults without an override reject boot with a diagnostic. An explicit
`?skin=` preview and saved user skin preference take precedence over the
effective default. `/api/v1/web/bootstrap` supplies `skins.plugins`,
`ui.default_skin`, `dashboard_extensions` and `plugin_bundles` entries of shape
`{plugin, apiMajor, moduleUrl, cssUrl}` (`cssUrl` may be null). The auth gate
returns only public bootstrap fields before authentication.

For API major 1, an enabled compatible ES module runs with
`window.mimirPluginHost`: `apiMajor`, shared `react`, `reactDOM`,
`reactDOMClient`, `uiKit`, `themeTokens`, `authenticatedFetch`, `registerRoute` and
`registerNavEntry`. The example bundle registers
`{plugin: "example", id: "example-page", path: "/example", component: ExamplePage}`
and a matching `{plugin, id, label}` nav entry. The route must match that
owner's enabled dashboard manifest; registrations are owner-checked. Use the
host's authenticated same-origin fetch for backend APIs, not an external URL.
An incompatible `apiMajor` skips that bundle, shows an admin notice and leaves
core and other bundles running. A failed bundle is likewise isolated. Browser
plugins are trusted code in the existing page, not an isolated frame.

### Docker image assembly and services

`mimir plugins dockerfile [--stage base|build|runtime|services] [--all-installed]`
prints contributions in deterministic plugin-name order and stage order
base, build, runtime, services; it reads metadata, not provider modules.
Without `--all-installed`, only process-enabled providers contribute;
`--all-installed` explicitly includes disabled installed providers. The
`runtime` stage currently has no plugin-specific instructions. The existing
bundled skill fragments remain separate. `mimir scaffold-docker --all-installed`
uses the same explicit selection switch; otherwise the scaffold uses enabled
plugins and pins selected distribution versions. PyPI scaffolds install the
selected third-party pins after `mimir-agent`; provide private/local wheels to
the image build. Workspace scaffolds include/verify selected third-party pins at
startup. Cultivate is never installed from an index: PyPI scaffolds build core
and `plugins/cultivate` from `MIMIR_CONTROLLER_COMMIT`, and workspace scaffolds
sync the boot clone with `uv sync --all-packages`.
Generated service scripts are copied from installed package data into the
scaffold-owned `.mimir-scaffold/plugin-services/` build context; regeneration
removes stale service entries, rather than running mutable workspace scripts
as root at runtime.

Each `s6_services` directory must contain **only** executable `run` and
`type` containing `longrun`; symlinks, `finish`, dependencies, notification
files and escaping resources are rejected. Image assembly installs the script
under `/usr/local/libexec/mimir-plugin-services/<plugin>/<service>/run`, creates
root-owned `/etc/s6-overlay/s6-rc.d/<plugin>-<service>/{type,run}` and adds
the longrun to `user/contents.d`. The wrapper uses `s6-setuidgid mimir` to run
the provider script unprivileged. A scaffold with no selected services keeps
its tini entrypoint, `USER mimir` and existing `start.sh`. A service-bearing
scaffold installs s6-overlay 3.2.0.2 (noarch plus `TARGETARCH` archive),
supervises `mimir` and the selected longruns via root `/init`, with the Mimir
wrapper executing `s6-setuidgid mimir /usr/local/bin/start.sh`. `start.sh`
still ends by execing `mimir run`; it does not background plugin services.
Unsupported architecture fails the image build.

The repository-root production `Dockerfile` has s6 and the core `mimir` and
`watchdog` services. With `MIMIR_PLUGIN_SELECTION=cultivate` (or `all`) and
`CHAINLINK_ARTIFACT_STAGE=chainlink-build` at build time it also assembles the
trusted first-party fragment: route-selected pinned coding and factory adapters, UID 1002 Worklink user, data directories,
the exact `worklink-execd` s6 service and, on OpenCode routes only,
`worklink-opencode` (not a generic
prefixed plugin service). In explicit source mode both venvs run Cultivate built
from the verified source commit: the root executor venv overlays core and
`plugins/cultivate` from `MIMIR_EXECUTOR_COMMIT` with `--no-deps` (so the
plugin's exact `mimir-agent==` pin cannot replace the overlaid core), and the
user-owned controller venv installs core and `plugins/cultivate` together from
`MIMIR_CONTROLLER_COMMIT`, which the build requires to equal the executor commit.
In explicit PyPI mode, dedicated setup supplies two verified, exact-version
wheel archives and their SHA-256 hashes in a bounded local context; both venvs
install the same pair and configured extras. It cannot fall back to Git.
First-party package bytes are checked against retained root-owned wheels; any
bytecode under their package roots is drift, even with a self-consistent hash
in a mutable installed RECORD. Builds use explicit `pip --no-compile` and
`PYTHONDONTWRITEBYTECODE=1`. PyPI controller first-party package trees are also
root-owned and read-only: Python silently skips bytecode writes even when a
poller, skill smoke check or other subprocess drops that environment setting.
Source-mode controller packages retain their existing writable update flow.
Interpreter startup hooks (`*.pth`,
`sitecustomize.py`, `usercustomize.py`) must exactly match root-owned build-time
allowlists outside the controller venv. This includes uv's `_virtualenv.pth`
when present at build time; a new or modified hook is never authorized by a
new dist-info RECORD. Allowlist regeneration is a build operation, not runtime
repair. Dependency code in the user-owned controller venv is outside AC3's
first-party integrity guarantee; this is not a sandbox against arbitrary code
already executing as the controller. Transitive dependencies remain unpinned.
Setup reruns compare resolved wheel names/hashes to the saved manifest and
refuse changed files for the same version.
Without the selection the image is core-only: no executor venv, no `worklink`
user and no `worklink-execd` service. Third-party plugins are installed at
**build time** too: set `MIMIR_PLUGIN_PACKAGES` to comma-separated exact
`distribution==version` pins (never `mimir-cultivate`, which the build refuses),
`MIMIR_PLUGIN_SELECTION` to the selected names, and optionally
`MIMIR_PLUGIN_ALL_INSTALLED=1` to include disabled installed packages. The build
verifies installed versions/selection and assembles services; a non-installable
selected provider fails the build. Runtime `MIMIR_PLUGINS` alone neither installs
packages nor changes s6 definitions. Rebuild the image when adding services.
The PyPI self-update paths (the approved pending-update flag,
`request_mimir_update` and `mimir update --apply`) refuse core-only upgrades
of an installed Cultivate image pair, including malformed identity; source
images are also immutable. A refused startup update consumes the flag and boots
the current version, the same as a failed install. Rebuild the image from a new
verified release pair, or re-sync a source-mode checkout at the new commit.

### Reclaimed PR checkout recovery

Expired PR leases still expire and are reclaimed normally, including while idle.
Reclaim preserves unpublished history in `<pr-leases>/.recovery/*.bundle`.
New reclaims also write a private manifest binding the bundle digest, original
lease scope, branch, publication ref and producing-turn lineage to this home
(including a persistent `.pr-lease-recovery-home-id` in `MIMIR_HOME`).
Do not copy manifests between homes or delete that home identity.

On acquisition, an unconsumed bundle for the same repository/PR authority is
automatically offered as `candidate_commits` only when its publication ref is an
ancestor of (or equal to) the current published head and its PR branch strictly
descends from that head. Restoration is fast-forward only and still passes the
lease's ordinary author/lineage attestation. It does not publish commits or
restore dirty drafts. Dirty-lease refusals and test-completion lease extensions
are unchanged.

For operator inspection, run in the agent's environment with its `MIMIR_HOME`
and `MIMIR_PR_CHECKOUT_LEASE_ROOT`:

```bash
mimir cultivate pr-lease recovery list
mimir cultivate pr-lease recovery restore <bundle-id>
# Root host/container operator, outside an agent turn:
mimir cultivate pr-lease recovery restore --unverified <bundle-id>
```

`list` prints JSON containing each bundle's id, repository, PR, scope id, branch,
head, all advertised heads, creation time and availability/consumption status.
For unverified artifacts it includes the verification failure and any derivable
PR/branch hints, read-only. Legacy creation times use filesystem mtime.
`restore` targets exactly one current, idle, live lease of compatible authority.
Remediation head observations are re-derived at resume; the old publication
anchor must remain ancestral and the work must descend from the live publication.
All other scope authority remains exact. It refuses active turns,
pending test reservations, dirty checkouts and failed attestation; it does not
create new authority or bypass admission. Successful restoration persists HEAD
and lineage together, allowing normal admission on the next turn.

Rewritten publication history or a non-descendant work branch produces
`recovery_bundle_stranded`, including the bundle id, both heads and a precise
detail, in checkout recovery notices (`preserved_prior_work`) and events.
Multiple distinct candidates are also stranded rather than implicitly selected;
the operator may select one with `restore`. Changed event/PR/operation authority
never grants cross-scope restore authority. Successful restoration emits
`pr_checkout_lease_recovery_restored` with the bundle id and commit range, and
marks the manifest consumed so it cannot be reapplied even after an operator
discards the restored branch.

Bundles and associated archives are not deleted or given a shorter retention.
Older bundles without a reclaim manifest (or with failing provenance/integrity)
are listed as `unverified`, kept, and surfaced on lease resume with their
branch/head and an operator command. They are never automatically applied.
Ordinary restore still requires verified provenance.

`restore --unverified` requires real and effective root uid outside an agent
turn; a TTY, environment variable or the flag alone is not operator identity.
It displays heads and SHA256 before importing, requires one current idle lease
identifying the PR/branch, and checks that the imported commit descends from a
freshly fetched published head. A second fetch must still match before checkout.
It posts an audit comment on the PR and durably logs authorization/restoration
events to `.recovery/operator-events.jsonl` (no running server logger required).
Audit failure prevents checkout. Redirected paths and ambiguous identity refuse.

The result is a root-only `operator-<bundle-id>` checkout under `.recovery`, not
an agent lease. No missing lineage is invented, no attested bytes or authorized
head checks are weakened, and the original bundle/manifest remain untouched.
The operator must review and publish this untrusted work or rebuild it; normal
agent admission cannot discover or auto-apply the exported checkout. Failed
exports retain imported private objects for operator diagnosis; an existing
destination is never overwritten.

### Defaults and configuration

At setup and startup, selected plugins seed missing package defaults into
`skills/<plugin>-<skill>/`, `prompts/<plugin>/` and namespaced scheduler jobs;
existing operator files are not overwritten. Subsequent package versions
surface per-owner versioned defaults-upgrade proposals rather than refreshing
plugin files through the unconditional core built-in-skill path. Keep plugin
defaults separate from core-shipped defaults.
Optional skills are installed only on request. `mimir skills list-optional`
shows selected plugins' defaults and optional skills with their forge and install
state. Use `mimir skills install <plugin>:<skill>` or
`mimir skills install --forge github`; `--restore` backs up a modified plugin
skill to a timestamped directory under `<home>/.mimir/plugin-skill-backups/`
(outside skill-loader roots) before replacing it. Previously seeded skills
remain installed. An unselected plugin's skills are unavailable even if its
distribution is installed or a prior seed remains in the home.

The packaged GitHub poller `SKILL.md` files deliberately retain their
pre-optional bytes so existing, unedited home seeds keep matching the selected
inventory without a migration or new ownership path. Their legacy automatic
seeding instructions are superseded by this section and
[the agent development loop](agent-dev-loop.md): GitHub pollers and the companion
`cultivate:review` skill now require explicit installation on fresh homes.
Use `mimir skills install cultivate:github-ci-watch`,
`mimir skills install cultivate:github-poller`, or `mimir skills install --forge github`.

`plugin_config_rows(owner, manifests)` reads only declared keys of an enabled
owner, with secret/security values redacted and `mutable: false`;
`validate_plugin_config_write(owner, name, manifests)` rejects foreign, core,
undeclared or security-sensitive keys on host-mediated writes. The admin web
config view is read-only, server-side admin-gated and secret-redacted: it does
not provide an environment write endpoint. This API does not prevent trusted
provider Python from accessing the process environment directly.

## Testing a provider

The example under `tests/fixtures/plugins/example/` is installable for tests
only and excluded from the published `mimir-agent` wheel. It exercises tool,
poller/hook, scheduler, CLI, route/dashboard, prompt, skin/frontend, Docker/s6,
defaults, config and typed state contributions; disabled-provider nonimport is
checked in a child process. For repository CI, run
`env -u MIMIR_PLUGINS uv run pytest -q` for core only and
`MIMIR_PLUGINS=cultivate uv run --all-packages --extra dev --extra bench
pytest -q tests plugins/cultivate/tests` for the selected provider. Run both
with access control unset and enforced. Run each test-bearing directory under
`mimir/optional-skills/` and
`plugins/cultivate/mimir_cultivate/defaults/skills/` in its own pytest process
with `--all-packages`, then `npm ci`, `npm run test` and `npm run build` for
the frontend. `sh scripts/test_full_access_control.sh` runs this matrix.
For changes to a test file also run that file alone before the full suite.
None of these tests makes installed provider code untrusted or relaxes
no-plugin core policy parity.
