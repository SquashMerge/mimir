# Configuration reference

Every configuration environment variable mimir reads, with its type, default,
and what it does. **This is the complete list**, enforced by
`tests/test_config_docs_complete.py`. The gate scans exact `MIMIR_*` string
literals in core Python code, so new names must gain a reference entry. Prefixes
and regular expressions do not match the exact-name shape and are excluded by
construction rather than by an ignore list. A second AST scan covers non-Mimir
environment reads and explicitly excludes variables owned by the OS or an
external process.
[`.env.example`](https://github.com/SquashMerge/mimir/blob/main/.env.example) is a copy-paste starter that covers the common
ones; this file is the exhaustive reference.

**Not included** (owned/documented elsewhere; those that core reads are on the
test's allowlist):
standard OS vars (`HOME`); environment injected by the harness into poller/tool
subprocesses (`STATE_DIR`, `POLLER_NAME`, `ROOT_DIR`); and locators for external
CLIs mimir shells out to, defined by those tools (`CODEX_HOME`,
`CLAUDE_CONFIG_DIR`, `CHAINLINK_BIN`, `WORKLINK_RUN_BIN`, `OSV_SCANNER`).
Optional-skill poller variables are listed below for convenience but live in
their own skill subprocesses.

## How configuration is loaded

- **Process environment wins.** Anything exported into the process (your shell,
  a Docker `compose.env`, a systemd unit) takes precedence.
- **`<MIMIR_HOME>/.env` supplies defaults** for anything not already in the
  process environment, except channel scope keys, `MIMIR_PLUGINS`, and
  `MIMIR_WEB_DEFAULT_SKIN` (operator-only). It's loaded once at startup; the
  process env overrides it.
- **Unset optional flags fall back to the defaults below.**

To confirm what a running agent actually resolved, read `Config.from_env()` or
the startup banner — not the `.env` file, since the process env can override it.

Almost everything here is optional. The only things a minimal deployment needs
are an auth path (`ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` / a gateway) and,
for anything non-loopback, `MIMIR_WEB_HOST` + `MIMIR_API_KEY`.

## Channel scope (Discord and Slack)

Configure the bridge, rather than telling mimir in chat to stay in one channel:
chat instructions are not enforced. For **only channel X**, set
`MIMIR_DISCORD_ALLOWED_CHANNELS=<id>` (or the Slack equivalent); add
`MIMIR_DISCORD_REQUIRE_MENTION=true` to require a direct mention there. Threads
inherit their parent channel's policy. Scope is checked before intake, pairing,
profile lookups, and attachment downloads. DMs bypass channel lists and mention
requirements, retaining their existing identity/pairing gate. Group DMs are not
treated as DMs: channel lists and mention requirements apply to them.

Each of the following has a `MIMIR_DISCORD_` and a `MIMIR_SLACK_` form:

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_CHANNEL_SCOPE_FILE` | path | `/etc/mimir/channel-scope.yaml` if present | Protected YAML source for both bridges. Conflicts with platform scope environment keys reject both bridges. |

| Suffix | Default | Meaning |
|---|---|---|
| `ALLOWED_CHANNELS` | `*` | Comma-separated channel ids; unset or `*` allows all; an empty value allows none. |
| `IGNORED_CHANNELS` | empty | Excluded channel ids; wins over allowed, mentions, and free-response. |
| `REQUIRE_MENTION` | `false` | Require a direct bot mention in non-DM channels. Discord replies to the bot's message count too. |
| `FREE_RESPONSE_CHANNELS` | empty | Channel ids exempt from require-mention. |
| `ALLOW_BOTS` | `none` | `none` drops other bots, `mentions` allows directly mentioning bots, `all` allows other bots (subject to mention requirements). Unknown values reject startup. |
| `ALLOWED_BOT_IDS` | empty | Bot author ids always admitted after channel allow/ignore checks, even without a mention. |

Lists accept bare platform ids (`123`, `C0123`) or prefixed ids
(`discord-123`, `slack-C0123`); use comma-separated values in process env.
The order is: own-message filter; DM bypass of channel/mention rules; ignored;
allowed; bot-author rule; require-mention unless free-response. Every rejected
message produces one content-free `channel_scope_dropped` event with `platform`,
`channel_id`, `parent_channel_id`, `reason`, and `author_kind`.

For protected file configuration set `MIMIR_CHANNEL_SCOPE_FILE` to a YAML file,
or place it at `/etc/mimir/channel-scope.yaml` (auto-loaded if present):

```yaml
discord:
  allowed_channels: ["123"]
  ignored_channels: ["456"]
  require_mention: true
  free_response_channels: ["789"]
  allow_bots: none
  allowed_bot_ids: []
slack:
  allowed_channels: ["C0123"]
  ignored_channels: []
  require_mention: false
  free_response_channels: []
  allow_bots: none
  allowed_bot_ids: []
```

File lists are YAML lists. Discord ids may be quoted strings or unquoted YAML
integers, which are normalized to strings; booleans and floats are rejected.
Slack ids must be strings. A missing `allowed_channels` means all; an empty list
means none. The resolved file (including symlink targets) and **every ancestor
directory up to `/`** must be non-writable by the running process, and the file
must not be under `MIMIR_HOME`. **File-based scope requires a non-root runtime**:
running as root always rejects the scope file because root can write every path.
Root deployments must instead use operator-supplied process environment scope.
An unreadable, writable, or invalid file, or
mixing a file with any platform scope env key, rejects the configuration and
prevents **both** chat bridges from starting; the failure emits
`channel_scope_config_rejected` without file contents. A configured file is the
only scope source; otherwise process env applies, then defaults. Scope keys in
`<MIMIR_HOME>/.env` are ignored with a key-name-only warning: the running agent
can write that file. Scope is loaded once at bridge startup, never from chat or
tools. In production containers, bake the file into the image as `root:root 0644`
under `/etc/mimir/`, or bind-mount it read-only from the host; for simple setups,
use host-side `compose.env` process environment values.

## Feature flags that ship off by default

These gate real, already-built capabilities that are **disabled unless you set
the flag**:

| Flag | What it turns on |
|---|---|
| `MIMIR_AUTO_DELIVER_FINAL_TEXT_CHANNELS` | Deliver a turn's captured final text to the triggering channel even when the model never called `send_message`. Recommended for tool-shy models (e.g. Minimax M3) that write a reply but don't reliably fire the tool. `*` = all interactive channels. |
| `MIMIR_RESEND_NUDGE_CHANNELS` | Re-prompt a turn **once**, in-band, to call `send_message` when it produced text but delivered nothing. (Superseded by auto-deliver on channels where both are set.) |
| `MIMIR_ACTIVITY_PANEL_CHANNELS` | A passive, live-updating "working…" panel posted to the channel that accumulates the turn's steps and edits itself in place (Slack `chat.update` / Discord message edit). |
| `MIMIR_MIDTURN_INJECTION_CHANNELS` | Fold an inbound user message into the currently-running turn instead of queuing it for the next one. |
| `MIMIR_CHAT_SKILLS_ENABLED` | Chat slash-skill discovery + invocation from a channel. |

Coding is provided by the optional Cultivate plugin (`mimir-cultivate`), not a
feature flag: install `mimir-cultivate` from PyPI (via `mimir cultivate setup`)
or from the source workspace (`uv sync --all-packages`, or an image built with
`--build-arg MIMIR_PLUGIN_SELECTION=cultivate` and
`--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build`), then select `cultivate`
in `MIMIR_PLUGINS`. The retired `MIMIR_CODING_ENABLED` flag has no effect and
logs a warning at boot. See [coding prerequisites](#coding-prerequisites) and
[upgrading a coding deployment](plugins.md#upgrading-a-coding-deployment).

Installed Python plugins use an operator-owned process-environment enable
list. They are trusted in-process code, not a sandbox or a remote marketplace.
Unset or empty `MIMIR_PLUGINS` disables optional plugins only; existing core tools
remain available. Disabled providers are inspected through package metadata, not
imported. Set a comma-separated list of manifest names or `all` to enable them.
Invalid or duplicate disabled providers are diagnosed in the plugin listing;
selected missing, duplicate, invalid or incompatible providers fail startup.
Set `MIMIR_PLUGINS` in the supervisor's operator-owned process environment
(for example, a systemd unit). With the generated Docker scaffold, export it
in the operator's host shell for every Compose invocation: Compose interpolates
the process value into `environment:`. Neither the mounted agent home's `.env`
nor its `compose.env` is an authority source; both are agent-writable. In
particular, `compose.env` cannot override the scaffold's interpolated
`environment:` entry. The selection is captured at startup and cannot be
changed by chat, tools or a home dotenv. `mimir plugins list [--json]` inspects installed
metadata and the current process selection without starting the runtime; it
reports disabled-manifest diagnostics. See [plugins](plugins.md).

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_PLUGINS` | comma-separated plugin names or `all` | `""` (off) | Operator-owned process enable list for installed `mimir.plugins` providers; does not disable core tools. |
| `MIMIR_PLUGIN_` | per-plugin key prefix | no keys | Manifest-declared plugin config keys must start with `MIMIR_PLUGIN_<NAME>_`, where `<NAME>` is the owning plugin name uppercased with hyphens replaced by underscores. This is a namespace prefix, not a variable to set. It does not grant access to core or other plugins' keys. |
| `MIMIR_WEB_DEFAULT_SKIN` | skin id | unset | Operator process override for the dashboard's default skin. When unset, more than one selected plugin declaring a default skin fails startup; a saved user choice or explicit skin preview takes precedence over the default. This is not a plugin-writable setting. |

All channel-list flags take a comma-separated prefix allow-list (e.g.
`discord-,slack-`); `*` means all interactive channels; empty means off.

---

## Model & providers

### Optional OpenTelemetry tracing

Install `mimir-agent[otel]` to enable OTLP HTTP trace export. Tracing is off
unless explicitly enabled; installing the extra alone does not activate it.
`MIMIR_OTLP_ENDPOINT` is an HTTP(S) base URL (for example,
`https://collector.example.com`), not a URL ending in `/v1/traces`;
Mimir appends that path. Do not put credentials in this URL. Content capture
can include prompts, model responses, tool arguments and results; leave it off
unless your collector and retention policy are approved for that data.

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_TRACING_ENABLED` | bool | `false` | Enable optional OTLP GenAI tracing when the extra and endpoint are configured. |
| `MIMIR_OTLP_ENDPOINT` | HTTP(S) base URL | unset | OTLP HTTP collector base URL; do not append `/v1/traces` or embed credentials. |
| `MIMIR_OTEL_SERVICE_NAME` | str | `mimir` | Service name reported to the collector. |
| `MIMIR_TRACING_CAPTURE_CONTENT` | bool | `false` | Include redacted prompt/response/tool content in spans; sensitive even after redaction. |

### Model selection and retries

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_MODEL_SPEC` | str | `codex-plus:gpt-5.6-luna` | Active model selector, `provider:model`. `codex-plus:*` = Codex subscription OAuth; `claude-code:*` = Max-OAuth subprocess; `anthropic:*` / `openai:*` = langchain `init_chat_model`. Anthropic-compat gateways (Minimax/Kimi) use `anthropic:` + `ANTHROPIC_BASE_URL`. Each provider needs its extra installed (`pip install 'mimir-agent[codex-plus]'` for the default). |
| `MIMIR_MODEL` | str | `claude-opus-4-7` | Legacy model-name field tagged onto records; the operative selector is `MIMIR_MODEL_SPEC`. |
| `MIMIR_MODEL_MAX_RETRIES` | int | `6` | Per-call transient (429/5xx) retry budget for non-`claude-code` providers. The `claude-code` path ignores it. |
| `MIMIR_MODEL_MAX_TOKENS` | int | `0` | Per-call **output** token cap for non-`claude-code` providers. `0` = provider default. Raise for thinking-via-Anthropic-compat models whose reasoning counts against output. |
| `MIMIR_MODEL_REASONING_EFFORT` | str | `""` | Reasoning effort forwarded to supported model providers. Codex-Plus accepts `none`, `low`, `medium`, `high`, `xhigh`, `max`, or `ultra`; unset/`""` uses the model default. Other providers retain their provider-specific values and behavior. |
| `MIMIR_WORKLINK_MODEL_SPEC` | str | `""` | Model of the OpenCode builders (leaves, epics, coding spawns), in the form of `MIMIR_MODEL_SPEC`. Unset or empty: they follow `MIMIR_MODEL_SPEC`. Set it in the container environment. Cultivate setup writes it when an agent with OpenCode builders moves to `claude-code:*`. |
| `MIMIR_WORKLINK_HOST` | str | from the model | Who runs the builders: `opencode` or `claude_code`. Root images set it at build time; do not change it at runtime. When unset, `claude-code:*` agents use `claude_code` and all others `opencode`. |
| `MIMIR_WORKLINK_REASONING_EFFORT` | str | `""` | Optional override of `MIMIR_MODEL_REASONING_EFFORT` for everything OpenCode builds: Worklink leaves, `spawn_open_code`, and the default session model of the OpenCode daemon and factory epics. Exported env wins over `<home>/.env`; unset or empty falls back to the agent effort. With `none`, or with no effort set at all, no model variant is sent. OpenAI models accept Codex-Plus effort values; other providers use their own variant names. Feature-factory specialists use their declared efforts unless overridden by [operator factory profiles](#opencode-factory-profiles). |
| `OPENCODE_CONFIG` | path | `/var/lib/mimir-worklink/daemon/config/opencode/opencode.json` | Service-owned private daemon config; agent/project configs are not projected. Worklink translates `MIMIR_WORKLINK_MODEL_SPEC`, else `MIMIR_MODEL_SPEC`, to a session model; an explicit spawn model overrides it. |
| `MIMIR_EFFORT` | str | `high` | Effort level recorded on the config. |
| `MIMIR_EMBED_MODEL` | str | `BAAI/bge-small-en-v1.5` | Embedding model id. |
| `MIMIR_CONTEXT_1M` | bool | `true` | Opt into Anthropic's 1M-context beta header for Claude 4.x. Disable for accounts/models without the beta. |
| `MIMIR_USE_RESPONSES_API` | bool (tri-state) | auto | Force OpenAI Responses API on/off. Unset → derived from `OPENAI_BASE_URL`. |
| `MIMIR_CODEX_PLUS_TRANSIENT_RETRY_ATTEMPTS` | int | `3` | Max attempts for Codex-Plus transient connection-error retries (floor 1). |
| `MIMIR_CODEX_PLUS_TRANSIENT_RETRY_BASE_DELAY` | float | `0.5` | Base backoff (s) for Codex-Plus transient retries (floor 0.0). |
| `MIMIR_CODEX_PLUS_BUFFER_NONINTERACTIVE` | bool | `true` | Buffer Codex-Plus model steps for non-interactive turns so mid-response transient drops can be retried safely. Set to `0` or `false` to disable. |
| `MIMIR_LLM_RETRY_MAX_ATTEMPTS` | int | `3` | Max attempts in the shared provider-agnostic LLM retry layer (backoff + jitter on transient errors). |
| `MIMIR_LLM_RETRY_BASE_DELAY` | float | `0.5` | Base backoff (s) for the shared LLM retry layer. |
| `MIMIR_LLM_RETRY_MAX_DELAY` | float | `30.0` | Max backoff (s) cap for the shared LLM retry layer. |
| `MIMIR_TURN_TRANSIENT_RETRY_MAX` | int | `5` | Accepted poller-turn replays for transient provider failures before charging the normal content attempt (minimum 0). |
| `MIMIR_TURN_TRANSIENT_RETRY_BASE_S` | float | `120` | Initial poller-turn provider retry delay in seconds; doubles on subsequent retries with up to 50% jitter. |
| `MIMIR_TURN_TRANSIENT_RETRY_MAX_S` | float | `1800` | Maximum jittered poller-turn provider delay in seconds; provider Retry-After may extend it. |
| `MIMIR_CLAUDE_OAUTH_CREDENTIALS` | path | `$MIMIR_HOME/.claude/.credentials.json` | Anthropic OAuth credentials for the usage poller. Empty disables; auto-disabled on a non-Anthropic `ANTHROPIC_BASE_URL`. |
| `MIMIR_BILLING_MODE` | enum | auto-detected | Override billing mode: `quota` (demotes cost-rate spikes to advisory) or `pay-as-you-go`. |

## Delivery & recovery

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_AUTO_DELIVER_FINAL_TEXT_CHANNELS` | csv-list | `""` (off) | See [feature flags](#feature-flags-that-ship-off-by-default). Prefix allow-list; `*` = all interactive channels. |
| `MIMIR_RESEND_NUDGE_CHANNELS` | csv-list | `""` (off) | One in-band re-prompt to `send_message` when a turn produced text but delivered nothing. |
| `MIMIR_ACTIVITY_PANEL_CHANNELS` | csv-list | `""` (off) | Enable the live activity panel on matching channels. |
| `MIMIR_MIDTURN_INJECTION_CHANNELS` | csv-list | `""` (off) | Fold inbound `user_message` events into the running turn. Pollers / scheduled ticks excluded. |
| `MIMIR_CHAT_SKILLS_ENABLED` | bool | `false` | Chat slash-skill discovery and invocation. |
| `MIMIR_CHAT_SKILL_ALLOWLIST` | csv-list | `""` | Skill slugs allowed as chat slash-skills (companion to the flag above). |

## Concurrency, queue & timeouts

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_MAX_CONCURRENT_TURNS` | int | `10` | Dispatcher cap on concurrently-running turns. |
| `MIMIR_MAX_CHANNEL_QUEUE` | int | `100` | Per-channel event queue bound. |
| `MIMIR_WORKER_IDLE_TIMEOUT_S` | int | `60` | Idle seconds before a channel worker is torn down. |
| `MIMIR_MAX_CONCURRENT_POLLERS` | int | `8` | Semaphore cap on concurrent poller subprocesses (floor 1). |
| `MIMIR_TURN_TIMEOUT_SECONDS` | int | `3600` | Per-turn wall-clock timeout on the model stream. `0` = no timeout. |
| `MIMIR_POST_TURN_TIMEOUT_SECONDS` | int | `180` | Ceiling for finalize hooks after the model loop. Zero or negative values use the 180-second default, not an immediate timeout or an unlimited wait. Worklink continuation recovery uses a separate ceiling of 30 seconds, reduced to this value when positive and smaller. |
| `MIMIR_DRAIN_TIMEOUT_SECONDS` | int | `30` | Graceful-drain bound on SIGTERM for in-flight turns. `0` = unbounded. Keep HTTP shutdown timeout + drain timeout + cleanup margin below the supervisor stop grace. |
| `MIMIR_HTTP_SHUTDOWN_TIMEOUT_SECONDS` | float | `5` | Finite, positive aiohttp handler shutdown bound in seconds; zero, negative and non-finite values are rejected. HTTP timeout + drain timeout + cleanup margin must be below the supervisor stop grace. |
| `MIMIR_TOOL_CALL_BUDGET` | int | `400` | Per-turn tool-call budget. Nudges the model once at 75% and once at 90%; refuses further counted calls once the cap is reached. `0` disables the cap and nudges. |
| `MIMIR_MAX_TURN_ITERATIONS` | int | `200` | Per-turn model-iteration ceiling; nudges at 75%/90%, hard-stops at 100%. `0` disables. |
| `MIMIR_SEND_LOOP_SOFT_LIMIT` | int | `5` | `send_message` circuit-breaker soft limit. |
| `MIMIR_SEND_LOOP_HARD_LIMIT` | int | `10` | `send_message` circuit-breaker hard limit. |
| `MIMIR_SEND_LOOP_SIMILARITY` | float | `0.9` | Similarity threshold for send-loop duplicate detection. |
| `MIMIR_CHAT_STREAM_MAX_SUBSCRIBERS` | int | `8` | Max concurrent SSE subscribers per web-chat stream. |
| `MIMIR_LIVE_EVENTS_MAX_STREAMS` | int | `8` | Max concurrent live-events dashboard streams. |

## History & recent-activity context

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_HISTORY_GLOBAL_MAX` | int | `500` | Global in-memory message-buffer cap. |
| `MIMIR_HISTORY_PER_CHANNEL_MAX` | int | `250` | Per-channel message-buffer cap. |
| `MIMIR_RECENT_PER_CHANNEL` | int | `10` | Recent-activity messages rendered from the active channel. |
| `MIMIR_RECENT_AUTHOR_CROSS` | int | `10` | Cross-channel recent messages anchored to the initiating user. |
| `MIMIR_RECENT_CROSS_HOURS` | int | `24` | Lookback window (hours) for cross-channel recent activity. |
| `MIMIR_RECENT_SOURCES` | csv-list | `slack,discord,bluesky,web,stdin,acp` | Allowlist of `Message.source` values in Recent activity. `*`/`all` = allow all; `""` = none. |
| `MIMIR_ACP_JOURNAL_TTL_DAYS` | positive int | `7` | Days to retain replayable ACP session journals before expiry. |
| `MIMIR_ACP_ENABLED` | bool | enabled on POSIX with verifiable peer credentials | Start the owner-only Unix ACP daemon with `mimir run`. An explicit false value (`0`, `false`, `no`, `off`, or `n`, case-insensitive) prevents all ACP daemon construction; explicit enable fails on unsupported platforms. |
| `MIMIR_RECENT_MESSAGE_CHARS` | int | `4096` | Per-message render cap (chars) in Recent activity. `0` = no cap. |
| `MIMIR_RECENT_BOUNDARIES` | int | `3` | Recent session boundaries rendered under "Recent session summaries". `0` disables. |
| `MIMIR_UNFINISHED_STALE_AGE_HOURS` | int | `2` | Age (h) at which an Unfinished summary gets the `[verify before quoting]` suffix. |
| `MIMIR_UNFINISHED_STALE_TURNS` | int | `5` | Turns-since-boundary at which the staleness suffix fires. |
| `MIMIR_FEEDBACK_WINDOW_HOURS` | int | `24` | Window for the Recent-feedback prompt section. |
| `MIMIR_FEEDBACK_LIMIT` | int | `5` | Per-polarity cap on rendered feedback items. `0` disables the section. |
| `MIMIR_MAX_TURNS` | int | `5000` (clamp ≤ `50000`) | On-disk cap for `turns.jsonl`. |
| `MIMIR_MAX_EVENTS` | int | `75000` (clamp ≤ `750000`) | On-disk cap for `events.jsonl`. |
| `MIMIR_TURNS_ARCHIVE_DIR` | path | unset | If set, directory where trimmed turn records are archived. |

## SAGA / memory

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_SAGA_SESSION_IDLE_MINUTES` | int | `10` | Idle minutes before a SAGA session boundary. |
| `MIMIR_SAGA_SESSION_MAX_TURNS` | int | `10` | Max turns per SAGA session before a boundary. |
| `MIMIR_SAGA_CONSOLIDATE_CRON` | cron | `0 4 * * *` | SAGA consolidation cron. |
| `MIMIR_SAGA_PRE_MSG_MIN_TIER` | str | `""` | Confidence floor for the pre-message auto-fetch hook. `""` defers to SAGA config; override `low`/`medium`/`high`. |
| `MIMIR_SAGA_SQL_ENABLED` | bool (`1`) | off | Enable the `/api/saga/sql` read-only SQL console (`=1` only). |
| `MIMIR_SAGA_SQL_TIMEOUT_S` | float | `5.0` | Wall-clock budget per SQL-console statement. |
| `MIMIR_SAGA_SQL_MAX_VALUE_BYTES` | int | `10000000` | Caps any single string/blob via `SQLITE_LIMIT_LENGTH`. |
| `SAGA_CONFIG` | path | unset | Explicit path to `saga.toml` (highest-priority in the config search order). Set automatically to `<MIMIR_HOME>/saga.toml` when present. |
| `SAGA_DATA_DIR` | path | unset | Data directory searched for `saga.toml` (`$SAGA_DATA_DIR/saga.toml`). |
| `SAGA_QUIET_CONFIG` | non-empty string | unset | Any non-empty value suppresses the "no `saga.toml` found, using defaults" startup log. |
| `SAGA_PERSISTENT_CLAUDE_POOL_SIZE` | int (≥1) | SAGA default | Size of SAGA's persistent Claude-Code client pool (only relevant when SAGA's LLM `provider = "claude_code"`). |
| `SAGA_PERSISTENT_CLAUDE_RECYCLE` | int (≥1) | SAGA default | Recycle a pooled SAGA Claude-Code client after this many calls. |
| `VOYAGE_API_KEY` | str | unset | API key for Voyage AI embeddings (`provider = "voyage"` in `saga.toml`; default model `voyage-4-lite`). |
| `FASTEMBED_CACHE_PATH` | path | unset | Explicit directory for SAGA's local ONNX/fastembed model cache. Takes precedence over `XDG_CACHE_HOME`; created on first model load. |
| `XDG_CACHE_HOME` | path | unset | When no `FASTEMBED_CACHE_PATH` is set, SAGA caches the local model under `$XDG_CACHE_HOME/fastembed` (otherwise `~/.cache/fastembed`). Unwritable cache directories fall back to the temporary fastembed cache with a warning. |

> SAGA's substantive dials (retrieval, consolidation, embeddings, LLM provider)
> live in `<MIMIR_HOME>/saga.toml`. These variables locate that file, set the
> local model cache path, and tune the (opt-in) persistent Claude-Code pool.

## Web server & auth

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_WEB_PORT` | int | `8080` | HTTP listen port. |
| `MIMIR_WEB_HOST` | str | `127.0.0.1` | HTTP bind address. **Non-loopback (`0.0.0.0`/IP) requires `MIMIR_API_KEY`** or startup refuses. |
| `MIMIR_API_KEY` | str | `""` | Server-side key for `/api/*`; requests need a matching `X-API-Key` or 401. Empty = no auth (loopback only). Auto-generated by `mimir setup`. |
| `MIMIR_ALLOW_UNAUTHENTICATED` | bool | `false` | Suppress the empty-`MIMIR_API_KEY` startup warning (dev/localhost only). |
| `MIMIR_ATTACHMENTS_MAX_BYTES` | int | `26214400` (25 MiB) | Per-file cap on inbound chat attachments downloaded to disk. |

The browser session cookie is `Secure` only over HTTPS. Plain-HTTP remote access works, but sends the key unencrypted; use HTTPS or a tunnel when possible.

## Cost & usage limits

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_USAGE_BLOCK` | bool | `true` | Enable the Usage block in the turn prompt. |
| `MIMIR_USAGE_5H_LIMIT_USD` | float | `0.0` | 5h-window dollar ceiling for the "% of budget" annotation. `0` = skip. |
| `MIMIR_USAGE_WEEKLY_LIMIT_USD` | float | `0.0` | Weekly dollar ceiling for the annotation. `0` = skip. |
| `MIMIR_COST_HOURLY_LIMIT_USD` | float | `0.0` | Absolute hourly cost ceiling for cost-rate alerts. `0` disables. |
| `MIMIR_COST_RATE_SPIKE_RATIO` | float | `3.0` | Multiplier of the rolling-week per-hour baseline that trips a spike alert. `0` disables. |
| `MIMIR_COST_RATE_SPIKE_FLOOR_USD` | float | `5.00` | `rate_now` floor below which the spike check is silenced. `0` disables. |
| `MIMIR_COST_ALERT_COOLDOWN_MINUTES` | int | `60` | Minimum interval between `cost_rate_alert` events. |
| `MIMIR_CAPTURE_RATE_LIMITS` | bool | `true` | Read per-response `rate_limits` (SDK partial messages) for the Plan-windows section. |

## Scheduler, pollers, usage/quota & health

### `scheduler.yaml` operator chat shell declarations

The legacy top-level job list remains valid. To opt into bounded commands in a
tainted **admin operator chat** turn, use a mapping with `jobs:` (the original
list) and a separate `operator_shell_commands:` list:

```yaml
operator_shell_commands:
  - exec: gog
    path: /usr/local/bin/gog
    subcommands: [[calendar, events], [gmail, search]]
    options: [--from, --to, --limit]
    pass_env: [GOG_CONFIG_DIR]
jobs:
  - name: morning-briefing
    cron: "0 8 * * *"
    prompt: Prepare the morning brief.
```

Use only read-only verbs: **never declare** `gog gmail send`, `acli jira workitem
create/transition`, or another mutating command. This is an explicit chat grant,
not the union of jobs' `shell_commands`. Entries require a pinned, non-agent-writable
executable, nonempty subcommand prefixes, and an option allowlist. `external_send`,
`payload_args`, interpreter/script entries, and `gh` (including paths or symlinks
resolving to `gh`) are rejected. Any subcommand token with basename `gh` is
also rejected, including behind exec wrappers such as `nice` or `timeout`.
All these basename comparisons are case-insensitive (`gh`, `GH`, and `Gh`).
At execution the same refusal covers every argv element, before environment
construction or identity handling, and names the offending argument. This
fail-closed rule also refuses literal search arguments such as
`chainlink issue search gh`. GitHub access from operator chat after untrusted
ingest goes through a fresh untainted turn or the forge tools. A malformed grant
rejects the document at load. The agent cannot write `scheduler.yaml` with file
tools, even on an untainted admin turn. Scheduled turns continue to use their
own job declarations. The executable runs as server-bound argv, in a server-
selected `<MIMIR_HOME>` cwd (ignoring model cwd), with only its `pass_env` and the scrubbed `MIMIR_SHELL_PASS_ENV`
baseline; it never receives the whole process environment. `GH_*` overrides
remain rejected by the declaration parser.

Each subcommand prefix admits **every deeper verb**. Declare full read-only leaf
paths such as `[jira, workitem, search]`, never `[jira, workitem]`. This grant
intentionally includes authenticated admin ACP `user_message` turns as well as
bridge chat; interactive completion/continuation events do not inherit it.

An injected read query can still bring sensitive data into the turn. Command
output remains untrusted active ingest; outbound sinks retain their taint checks.
`operator_declared_shell_exec` audits the executable, subcommand, option **names**,
outcome, and taint source domains without logging option values.

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_SCHEDULER_TZ` | str | `UTC` | IANA timezone all cron expressions are interpreted in. Invalid → UTC + warning. |
| `MIMIR_COMMITMENTS_DUE_CHECK_CRON` | cron | `*/5 * * * *` | Commitments due-check sweep. Empty disables. |
| `MIMIR_COMMITMENTS_SNOOZE_PILEUP_THRESHOLD` | int | `3` | `snooze_count` at which `commitment_snooze_pileup` fires. |
| `MIMIR_INTROSPECTION_REPORT_CRON` | cron | `0 14 * * 5` | Weekly event-introspection report. Empty disables. |
| `MIMIR_INTROSPECTION_REPORT_DAYS` | int | `7` | Lookback days for the report. |
| `MIMIR_INTROSPECTION_HEALTH_THRESHOLD` | float | `0.80` | Health-score threshold in the report. |
| `MIMIR_INTROSPECTION_EMIT_ALGEDONIC` | bool | `true` | Whether the report emits algedonic events. |
| `MIMIR_OAUTH_USAGE_POLL_CRON` | cron | `*/3 * * * *` | Anthropic OAuth usage poller. Empty disables. |
| `MIMIR_CODEX_USAGE_POLL_CRON` | cron | `*/3 * * * *` | Non-generative Codex account quota refresh. Empty disables. |
| `MIMIR_OAUTH_REFRESH_WARN_DAYS` | int | `25` | Credential age (days) at which `oauth_refresh_token_age_warn` fires. |
| `MIMIR_MINIMAX_USAGE_POLL_CRON` | cron | `""` (off) | Minimax usage poller. Opt in with a cron + `MINIMAX_API_KEY`. |
| `MIMIR_MINIMAX_USAGE_MODEL` | str | `general` | Minimax `coding_plan/remains` bucket (`general` chat, `video`). |
| `MIMIR_HEALTH_PROBE_CRON` | cron | `* * * * *` | Bind-mount stale-inode health probe. Empty disables. |
| `MIMIR_HEALTH_PROBE_MAX_RESTARTS_PER_HOUR` | int | `3` | Guard: past N self-restarts/60min, stop and surface `bind_mount_stale_persistent`. |
| `MIMIR_LIVENESS_BEAT_SECONDS` | int | `60` | Interval to rewrite `.mimir/liveness.json` for the watchdog. `0` disables. |
| `MIMIR_LOOP_STALL_ALERT_SECONDS` | float | `300` | Daemon-thread threshold for a direct ntfy/webhook alert. `0` disables. |
| `MIMIR_LOOP_STALL_SELF_TERMINATE` | bool | `false` | After alerting, also send `SIGTERM` to PID 1. This does not restart a wedged agent in the standard images (see [Liveness watchdog](watchdog.md#in-process-loop-stall-fallback-and-complementary-layers)). |
| `MIMIR_IDENTITIES_POPULATE_CRON` | cron | `""` (off) | Identities populator (scrapes Discord/Slack into `state/identities.yaml`). Recommended `0 6 * * *`. |
| `MIMIR_QUOTA_RECHECK_SECONDS` | int | `180` (floor `30`) | Shared quota-pause recheck job cadence; Codex applies its own 15-minute throttle (see below). |
| `MIMIR_QUOTA_5H_BACKDERIVE_FACTOR` | float | `10.0` | Back-derive factor for the 5h quota-dollar estimator. |
| `MIMIR_QUOTA_7D_ANOMALY_CONFIRM_THRESHOLD` | int | `5` | Confirmations required before acting on a 7d quota anomaly. |
| `MIMIR_WATCHDOG_WEBHOOK_URL` | str | unset | Out-of-band webhook the watchdog POSTs `{"text": ...}` to on liveness down/recovered. |
| `NTFY_TOPIC` | str | unset | ntfy.sh topic for watchdog alerts (alternative sink). |
| `MIMIR_POLLER_ENV_ALLOWLIST` | csv-list | `""` | Extra env-var names (beyond the builtin allowlist) forwarded into poller subprocess environments; does not bypass secret-name or `MIMIR_` denies. |
| `MIMIR_HEAVY_LOCK_FILE` | path | unset (no lease) | Shared heavy-run lease path, implicitly forwarded to pollers so detached Worklink runs retain it. Worklink requires a normalized absolute path outside `/home/mimir`; malformed settings fail closed before worker/gate/session environment construction. Empty disables the lease. |
| `MIMIR_HEAVY_LOCK_TIMEOUT` | int | unset (`heavy_run.sh` uses `7200`) | The shell wrapper's total lease queue-and-run budget in seconds. Controller-owned Worklink gate leases use it as each leg's queue deadline, separate from the shared execution budget. The relay uses it as the shared queue deadline for focused repair steps. Implicitly forwarded to pollers; Worklink validates ASCII digits in `60..86400` and carries it to workers only with a configured lease path. |
| `MIMIR_HEAVY_TIER` | enum | unset (`medium`) | Standalone helper tier: `small`, `medium`, or `large`. Worklink accepts `medium` and `large` as ordinary operator or builder requests and carries the setting to workers only with a configured lease path. The relay's `small` tier is reserved for controller-configured PR repair steps that require selectors. |
| `MIMIR_HEAVY_EXCLUSIVE_CLASS` | token | unset (unclassed) | At most one medium job with this class can hold a main slot. A non-empty value must match `[a-z0-9][a-z0-9-]{0,31}`; invalid values fail closed with a configured lease. Large and small jobs ignore the class for admission. Forwarded like the tier. |
| `MIMIR_HEAVY_LABEL` | string | unset | Optional display label written to the participant's lease owner record as `label`, so operators listing the shared queue can see which project or job holds or waits for a slot (for example `gh:owner/repo tests #123`). Display-only: never used for ordering, staleness or ownership. Reduced to `[A-Za-z0-9 ._:/#@+=,()-]` (other characters become `?`) and capped at 120 characters; blank means no label. Not implicitly forwarded to pollers. |
| `MIMIR_HEAVY_MAIN_SLOTS` | int | `2` | Number of main-pool slots, 2 to 8 (`<lock>.lease`, `<lock>.lease2`, `<lock>.lease3`, …). A medium job holds one; a large job holds all of them and also waits for any higher-numbered slot another participant holds, and a medium takes slot k > 1 only while every lower slot is held by a medium. Participants may differ during a rollout, but raise it above 2 only once every participant runs a helper that knows this setting: older helpers ignore slots beyond 2. Worklink forwards the agent's setting with a configured lease. Invalid values fail closed; unset or empty uses the helper default. |
| `MIMIR_HEAVY_MEDIUM_CARGO_JOBS` | int | `8` | Upper bound on `CARGO_BUILD_JOBS` for medium jobs, 1 to 256. A caller's lower value is kept; unset, higher, negative or non-numeric values become the cap. Large jobs are not capped, and an explicit `-j` still wins. |
| `MIMIR_HEAVY_SMALL_SLOTS` | int | `2` | Number of small-lane slots. Unset or empty uses the default. Use the same positive value on every participant sharing the lease; a participant with a lower count only uses the lower slots, so a mismatch under-uses the lane but never over-admits. |
| `MIMIR_HEAVY_SMALL_MIN_FREE_GIB` | int | `0` (off) | Minimum host free memory in GiB to admit a job to a small slot. Must be a nonnegative integer. Set the same value for every participant sharing the lock directory; `25` is recommended on the shared 64 GiB host. Requires a macOS snapshot publisher for the gate to take effect. |
| `MIMIR_HEAVY_SMALL_MAX_S` | float | `900` | Small command wall-clock cap in seconds, excluding the queue wait. Unset or empty uses the default. Nonempty values must be finite and positive. |
| `MIMIR_HEAVY_SMALL_GRACE_S` | float | `20` | Seconds between TERM and KILL for a capped standalone small command group. Must be finite and positive. |
| `MIMIR_HEAVY_SMALL_CGROUP` | path | unset | Optional delegated cgroup v2 parent for the standalone helper on Linux, with the CPU controller enabled for its children and permission to migrate the command into a child. Defaults to trying the helper's current cgroup. |
| `MIMIR_HEAVY_HEARTBEAT_SECONDS` | float | `1` | Shared heavy-run helper heartbeat interval in seconds; must be finite, positive, and less than the stale threshold. Not implicitly forwarded to pollers. |
| `MIMIR_HEAVY_STALE_SECONDS` | float | `600` | Shared heavy-run helper stale threshold in seconds: a lease identity and heartbeat must remain unchanged for this interval before stale recovery. Must be finite, positive, and greater than the heartbeat interval. Not implicitly forwarded to pollers. A queue ticket whose owner record names this host, boot and pid namespace and whose process no longer exists is broken immediately instead, so a killed waiter (for example a cancelled CI job) does not stall the queue for this window. Held slots always wait out the window: a slot's payload runs in its own session and can outlive a killed helper. |
| `MIMIR_HEAVY_LOCK_HELD` | internal marker | unset | Set to `1` by the lease helper for its child and by the controller for a gate running under its owned lease. Any non-empty value makes `heavy_run.sh` skip reacquisition. Do not set manually to bypass lease acquisition; this is not an operator tuning knob and is not implicitly forwarded to pollers. |
| `MIMIR_HEAVY_REPORT_FD` | internal fd | unset | Set by the Worklink lease relay for the helper it runs on a builder's behalf: a private controller pipe on which `heavy_run` reports `queued`/acquired transitions, so builder deadlines are credited only for real queue time. It is never read from worker stdout. Do not set manually; this is not an operator tuning knob. |
| `WORKLINK_LEASE_SOCKET` | internal path | unset | Set by Worklink in a builder's environment when a heavy-run lease is configured: the controller-owned Unix socket through which `heavy_run.sh` asks the controller to acquire the shared lease for the builder's command. Without it, `heavy_run` acquires the lease directly as before. Do not set manually. |
| `WORKLINK_LEASE_AUTH` | internal token | unset | Per-run secret Worklink generates and passes to its builder with `WORKLINK_LEASE_SOCKET` for `medium` and `large` requests. The separate `small` credential is private to the configured-step service. Never set, log or reuse these credentials manually. |
| `MIMIR_HEAVY_TIMEOUT_TOOL` | path/command | auto (`gtimeout` on macOS, `timeout` on Linux) | Override the GNU `timeout` binary used by `scripts/heavy_run.sh` when a lease is configured. |
| `MIMIR_HEAVY_GTIMEOUT` | path/command | unset | Legacy fallback for `MIMIR_HEAVY_TIMEOUT_TOOL`, still honored when `MIMIR_HEAVY_TIMEOUT_TOOL` is unset. |
| `MIMIR_HEAVY_PYTHON` | path/command | `python3` | Python 3 interpreter used by `scripts/heavy_run.sh` and `scripts/heavy-small.sh`. |

### Heavy-run lanes

- **Small** (`sh scripts/heavy-small.sh`): lint, focused serial pytest, focused
  `cargo nextest` with explicit selectors on a warm target, and mutation-rig runs.
- **Medium** (`sh scripts/heavy_run.sh`, the default): full suites, browser lanes,
  release builds and other untimed heavy work. Uses one slot from the main
  pool, which has two slots by default. Use an
  [exclusivity class](#medium-job-exclusivity-classes) for memory-heavy jobs of
  the same kind. Cargo builds get `CARGO_BUILD_JOBS` capped at
  `MIMIR_HEAVY_MEDIUM_CARGO_JOBS` (default 8): each rustc can hold several GB,
  and two builds at one rustc per CPU push the shared host into swap.
- **Large** (`MIMIR_HEAVY_TIER=large`): only for timing and benchmark runs that
  need a quiet machine. Once it holds all main slots, it waits
  for running small jobs to finish before its command starts. A normal small
  run drains within its cap plus cleanup. While a large job holds or reserves
  a main slot (its published owner record says `large`), new **standalone**
  small jobs queue in the main FIFO as medium and run after it. They keep the
  small execution profile (`nice +10`, the tool limits, the Linux CPU quota
  where available) and drop the small wall-clock cap. Their
  metrics records carry `promoted_from: "small"`. A main slot whose owner record is
  not yet published does not promote anyone.

The main queue serves a runnable head first. If a medium at the head is
blocked by its class or has no usable slot, a free slot goes to the earliest
runnable medium, skipping other blocked mediums and large jobs behind the head.
For example, a three-slot medium can take the free third slot while a two-slot
medium waits for either of the first two. Main-pool tickets and holders record
their configured count as `main_slots`; tickets from older helpers without a
count are treated as two-slot waiters.

Large jobs keep their order and reach the front without passing earlier tickets. Once a
large is at the front, it captures each main slot as it frees. Later mediums
wait, even if the head large has yet to pick up a newly freed slot. The head
large waits for running jobs to finish or stale leases to be recovered. It
doesn't pre-empt running jobs or use a capture timer.

Small jobs use `<lock>.small.lease` and `<lock>.small.lease2` (two slots by default),
and the separate FIFO at `<lock>.small.queue/`. Older v1 and v2 helpers ignore
these paths.

For standalone small jobs, the 15-minute default cap starts when the command is
launched. At the cap the helper sends TERM to the process group, then KILL after
`MIMIR_HEAVY_SMALL_GRACE_S`, and exits `125`. Rerun as medium. If a killed
cargo/nextest run leaves link errors, run `cargo clean -p <pkg>`. The overall
queue-and-run timeout still applies.

#### Focused PR repair steps

With a shared lease configured, the Worklink controller admits only configured
PR repair test steps that require selectors to the relay's small tier. Setup,
selector-free steps, and ordinary builder jobs use their main tier; the builder
cannot choose the small tier or its cap. Both the builder and the payload run
without the small credential. Without a shared lease, focused steps keep the
suite's normal tier.

A focused step at the head of the small FIFO can start once memory and a small
slot are available and no large job holds or reserves a main slot. An earlier
large ticket alone does not block it. Every waiting focused step can take a
priority ticket in the main queue so later large jobs cannot keep overtaking
it. It keeps its small FIFO position but gives up its main-queue place while
memory blocks it or an earlier small waiter. It rejoins the main queue when
the memory gates clear and drops the main ticket once it acquires a small slot.
Medium jobs ignore these tickets and still wait behind a large at the head of
the main queue. Main slots can sit idle while the large waits for focused
steps to reach a small slot. Depending on how many small jobs are ahead, this
idle time can exceed one small-job time cap.

Upgrade all helpers sharing the lease together. Older queue-based helpers
may treat focused priority tickets as main-queue entries, blocking an
otherwise runnable medium or letting one overtake a head large. When an older
small waiter doesn't publish its memory threshold, a current helper can see
the memory hold only once the older waiter writes `host_memory` to its
`wait_reason` file, typically at the head of the small queue. Until then, a
focused step behind it can still hold up a large job and leave main slots
idle. Jobs also serialize within each repair session, so a queued
medium step in that session can hold up a focused step submitted after it.

Set `MIMIR_HEAVY_LOCK_FILE`, `MIMIR_HEAVY_SMALL_SLOTS`,
`MIMIR_HEAVY_SMALL_MIN_FREE_GIB` and `MIMIR_HEAVY_SMALL_MAX_S` in the agent's
deployment environment to configure repairs. The small settings pass through
the ready-queue poller and `pr-drain` to the controller relay. A leased focused
step queues directly with the shared scheduler, where its lease wait is
credited to the builder deadline. Its payload gets `nice +10` and
`CARGO_BUILD_JOBS`, `NEXTEST_TEST_THREADS`, and
`UV_CONCURRENT_BUILDS` capped at four. With or without a shared lease,
focused pytest commands run serially when invoked as `pytest` or `py.test`,
as `uv run pytest` or `uv run py.test` (including with `uv run` options or a
`--` separator before the executable), or as `uv run python -m pytest`,
`uv run python -W ignore -m pytest`, or `uv run python -Im pytest`. Without
`uv run`, `python`, `python3`, and `python3.<minor>` are recognized with
optional supported no-operand flags (such as `-I`, `-u`, `-B`, or `-IB`)
followed by separate `-m pytest` arguments. The direct forms with `-W ignore`,
`-X dev`, or compact `-Im pytest` are not recognized. For recognized commands,
Worklink removes xdist execution options from their arguments and
`PYTEST_ADDOPTS`, clears ini addopts, and preserves explicit xdist plugin loads
for fixtures. Leased wrappers also get the cleaned `PYTEST_ADDOPTS` and cleared
ini addopts; a wrapper can still pass its own xdist options to pytest.
Queue time is separate from the run cap. A capped step exits `125` and the job
service returns a `cap_notice` naming the step and its time limit. If the run
used several selectors, retry once with one relevant selector. If it was
capped with one selector, do not retry for the cap alone: name the step and
limit in the final report and mark the repair complete once all other work is
done. Hosted CI supplies the test evidence after publication. A test or compile
failure, memory kill, refusal, or cancellation still needs its usual handling.
This also applies to a failure reported before the cap. If the rerun of that
test after its fix is capped with one selector, the step counts as capped.
The relay releases the shared small lease at most five seconds after the cap,
plus helper shutdown, even if the client stays connected. Normally the job
service reaps the payload and releases the lease sooner.

If the last PR repair session exits normally and reports `complete: false`
solely because of these caps, Worklink can still publish through the usual PR
checks. The final line must report the finished work and list only the capped
configured step IDs as outstanding:

```text
WORKLINK_COMPLETE: {"complete": false, "acceptance_criteria": ["finished fix"], "pending_work": [], "pending_capped_step_ids": ["1"]}
```

Every ID must match a small-lane step that the job service recorded as capped
with one selector on this repair checkout. A failed rerun withdraws that
step's cap record, including a record carried forward into the continuation.
Free text and a cap exit code on its own cannot authorize publication.
Additional pending work, an unsuccessful session, or failed checkout
verification still prevents publication. A repair that only merges the base
branch can't use this form. Hosted CI on the published commit supplies the test
evidence.

#### Medium-job exclusivity classes

Set `MIMIR_HEAVY_EXCLUSIVE_CLASS` on the command that takes the lease to keep
memory-heavy builds of the same kind from overlapping:

```sh
env MIMIR_HEAVY_EXCLUSIVE_CLASS=rust-lib sh scripts/heavy_run.sh cargo test --lib
```

An unset or empty value leaves the job unclassed. Untagged medium jobs and jobs
with a different class can use another free slot. A waiter blocked by its class
keeps its ticket and heartbeat while an eligible medium backfills the slot,
even if a non-head large job is ahead of that medium. The blocked waiter
regains priority as soon as its class frees. A large job captures slots only
at the head, where no later medium can pass it. The class has no effect on
large jobs or on small jobs (including ones promoted into the main queue).
Queue and run limits are unchanged.

The lease and queue ticket `owner` records show the `exclusive_class` beside
the tier and label. While the class is held, the ticket's `wait_reason` file
contains `exclusive_class:<class>`. The file is removed when the class frees;
the job's final `<lock>.metrics` record retains the reason if it waited.
Stale holders free the class through ordinary lease recovery. A head large
holding a captured slot shows `large_capturing:1/2` in its ticket's
`wait_reason` (one of two configured slots). A backfilled medium records
`backfill` in `<lock>.metrics` with the queue ticket numbers it passed.

Worklink carries the class and main slot count to builders, the lease relay,
controller-owned gates and `repo_test` legs that use the shared lease. The lock
path, timeout, tier, class and main slot count, plus the three small repair
settings above, are exact-name implicit exceptions to the poller `MIMIR_` deny.
Older queue-based helpers can share the same lease. Helpers that predate
classes still follow strict FIFO, and class-aware helpers that predate this
backfill rule still stop at every queued large. An otherwise runnable older
medium in either case can leave a slot idle: newer mediums behind it also
honor its priority. Exclusivity is guaranteed only among class-aware helpers;
update every participant to get the full backfill behavior. A pre-queue large
helper using `<lock>.intent` still takes precedence over queue-based helpers.

#### Small-lane memory gate

The gate applies to standalone small-tier jobs and to Worklink's leased focused
PR repair steps. It does not affect medium or large jobs; see
[Sharing a host's heavy-run lease](plugins.md#sharing-a-hosts-heavy-run-lease)
for who it helps and what a deployer sets up.

To enable the gate, update all participants and set
`MIMIR_HEAVY_SMALL_MIN_FREE_GIB=25` on the shared 64 GiB host and in each
container sharing its lease. Run one publisher on the **macOS host**, using the
same lock base as the callers (the container path may be a bind-mount alias):

```bash
MIMIR_HEAVY_LOCK_FILE=/shared/heavy.lock sh scripts/heavy-small.sh --publish-host-memory
```

Keep this foreground process running under a host supervisor such as `launchd`.
It takes no lease and atomically replaces `<lock>.hostmem` every five seconds
with JSON fields `time` (Unix seconds), `free_gib`, and `source`
(`macos-memory-pressure`). Free GiB is the *System-wide memory free percentage*
reported by macOS `memory_pressure` multiplied by `sysctl -n hw.memsize`, divided
by 100 and by 2³⁰. Host and container jobs read the same snapshot; neither
substitutes a VM or container memory reading.

The head of the small queue keeps its ticket and heartbeat while a fresh
snapshot reports less than the threshold. The gate neither reserves a slot nor
uses up the payload's run cap. Standalone jobs can still promote to medium when
a large job holds the machine; focused repairs stay in the small queue.
A missing, unreadable, or invalid snapshot, one more than 60 seconds old, or
one more than five seconds ahead of the reader's clock permits admission as
usual. The standalone helper logs the first such reason per job. A failed host
sample leaves the last successful snapshot in place until it expires.

The head ticket's `<lock>.small.queue/<ticket>/wait_reason` file contains
`host_memory` while the gate is holding it. Focused followers also report
`host_memory` when free memory is below their own threshold. Ordinary FIFO and
slot waits have no such marker. A job delayed by its memory gate records
`wait_reason: "host_memory"` in its final metrics entry, even if it later also
waits on a slot.

#### Small-job execution and lease metrics

Small commands run at `nice +10`. `CARGO_BUILD_JOBS`, `NEXTEST_TEST_THREADS`,
and `UV_CONCURRENT_BUILDS` are capped at four, keeping lower positive values. The
standalone helper also uses a four-CPU quota on Linux where the cgroup CPU
controller is writable and migration is allowed. When launching pytest, the
standalone helper refuses `-n`/xdist options in the command or `PYTEST_ADDOPTS`.
For other payloads it strips ambient xdist options before launch. It also clears
configured pytest `addopts` and disables the xdist plugin. Pass any needed
serial test options explicitly. The standalone helper applies the profile even
without a shared lease; Worklink applies it only to leased focused repair steps.
A wrapper invoked inside an already-held lease executes directly to avoid a
nested lease.

Leased jobs append JSON lines to `<lock>.metrics`: completion time, tier, wait
seconds, run seconds (including any cap grace), whether the cap fired, and for
attribution the participant's `MIMIR_HEAVY_LABEL` (`label`, when set) and the
launched program's name (`cmd`: the final path component of the command's first
word, so a wrapper such as `env` or `sh` is recorded as itself). No argument is
ever recorded: the file is world-readable and arguments can carry credentials. A
job that never started has a null run duration and is excluded from the report's
percentiles and cap rate. For leased Worklink repairs the record describes the
controller's lease holder; the payload's cap exit is reported by `worklink-job`.
Review a week of records before changing the small slot count:

```bash
python3 scripts/heavy-run-report.py --days 7 /shared/heavy.lock
```

The report shows per-tier p95 wait and run times and the small cap-hit rate.
The small-lane p95 wait target is under two minutes.

### Codex quota-pause recovery

`MIMIR_QUOTA_RECHECK_SECONDS` remains the shared recheck-job interval (default
180 seconds, floor 30); Anthropic and other providers keep their existing
recovery behavior. The Codex path adds a separate 15-minute throttle and limits
canaries to 4 per hour. It runs only while a Codex quota pause is active.

Each Codex recheck refreshes `/wham/usage`. Only an explicit server verdict
`allowed=true` with `limit_reached` not true permits a minimal `ping` generation
canary; a usage read alone cannot clear the pause. When `MIMIR_MODEL_SPEC` is
`codex-plus:<model>`, that configured model is used. Otherwise (for example, an
Anthropic agent whose Saga or Worklinks use Codex), the first model in the live
`/codex/models` listing is selected using the chat adapter's configured client
version. The canary never hardcodes a model and omits reasoning effort.

Canary success clears generation-sourced rejection snapshots and the matching
pause. `quota_pause_recheck` records `success`, `still_limited`, or `error` for
canary outcomes; error diagnostics contain only exception type/classification,
not exception text. Usage-denied rechecks record `still_limited` with
`stage=usage`. Clearing the pause emits `quota_pause_cleared` with
`reason=recheck_succeeded` and schedules recovery through the normal arbiter.
Failed canaries leave the pause intact; the recorded reset remains the fallback.

## Git, state, update & files

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_HOME` | path | cwd (with warning) | Agent home. `<home>/.env` is loaded as runtime defaults (process env wins). |
| `MIMIR_AGENT_ID` | str | `mimir` | Logical agent name tagged on every turn/event (multi-agent disambiguation). |
| `MIMIR_GIT_TRACKING_ENABLED` | bool | `true` | Post-turn git commit + debounced push of the home. Disable for CI/transient containers. |
| `MIMIR_STATE_REPO` | str | unset | Remote repo URL for home git bootstrap. Paired with `GITHUB_TOKEN`. |
| `MIMIR_SOURCE_REPO` | path | unset | Repository branches are pushed from, where the pre-push staleness hook is installed. Distinct from `MIMIR_SOURCE_DIR`; skipped if not a dir. |
| `MIMIR_REACT_APP_DIST` | path | packaged `mimir/react_app/dist` | Live Vite build output to serve instead of the frontend packaged beside `web_ui.py`. |
| `MIMIR_PYPI_PACKAGE_NAME` | str | `mimir-agent` | Distribution name for update-on-start + daily version check (forks/pre-release). |
| `MIMIR_DEFAULTS_UPGRADE_AUTO_SUBMIT_CLEAN` | bool | `false` | Auto-submit a conflict-free defaults-upgrade proposal PR immediately. |
| `MIMIR_PROMPTS_DIR` | path | unset | Operator prompt-override directory. |
| `MIMIR_SYSTEM_PROMPT_OVERRIDE` | str | unset | Full system-prompt override (replaces the rendered prompt entirely). |
| `MIMIR_FOLDERS` | csv `name:mode` | built-in | Per-subdir write permissions under home (`state:rw,logs:ro,...`). Unknown modes → `ro`; unsafe names rejected. |
| `MIMIR_FILE_OP_ROOTS` | retired tripwire | unset | Retired and ignored. If still present, startup warns to migrate every required root to `MIMIR_FILE_TOOL_ROOTS` and remove the old deployment setting; it grants no access. |
| `MIMIR_FILE_TOOL_ROOTS` | csv `/absolute/path[:ro\|:rw]` | `""` | Legacy projection of `repositories.yaml` repository and allowed roots. When the YAML inventory is declared, an omitted value is derived and a disagreeing value is a startup error. Without that inventory, it retains the legacy behavior. `/tmp` is always derived as `rw`. See [file-tool access](../README.md#file-tool-access-outside-the-home). |
| `MIMIR_PR_CHECKOUT_LEASE_ROOT` | absolute path | unset | Existing, non-symlink directory writable by the runtime user, on the same filesystem as the repository root for hardlinks. Not created automatically. GitHub activity receives write authority only for its active lease path, not this root generally or the live source checkout. |
| `MIMIR_PR_CHECKOUT_LEASE_REAPER_CRON` | cron | `*/15 * * * *` | Expired PR checkout lease reclamation cadence. Each lease's recorded `expires_at` determines eligibility; an empty value disables the scheduled sweep. |
| `MIMIR_PR_CHECKOUT_RECOVERY_RETENTION_DAYS` | positive integer | `14` | Minimum age of the bundle and its record before the reaper deletes a PR checkout recovery bundle. Recorded bundles also require GitHub to confirm the PR is closed or merged. An empty value means the default; a non-positive or invalid value skips bundle pruning. |
| `MIMIR_FETCH_URL_DISABLED` | bool | off | Truthy disables the `fetch_url` tool. |
| `MIMIR_BACKGROUND_WRITE_TODOS` | bool | off | Include the `write_todos` tool and its planning prompt on poller and heartbeat turns. Interactive turns retain their plan UI regardless of this flag. |
| `MIMIR_OUTBOUND_PII_JEV` | bool | off | Opts locally clean outbound text into TypeSafe Jev PII classification when `JEV_KEY` is also set. |
| `JEV_KEY` | string | `""` | TypeSafe API bearer key used only when `MIMIR_OUTBOUND_PII_JEV` is enabled. |
| `MIMIR_FETCH_PDF_MAX_PAGES` | positive int | `100` | Maximum pages extracted from a fetched `application/pdf`; invalid or non-positive values use the default. |
| `MIMIR_FETCH_PDF_MAX_TEXT_BYTES` | positive int | `1000000` | Maximum UTF-8 bytes written to a fetched PDF's text sibling; invalid or non-positive values use the default. |
| `MIMIR_MCP_SERVERS_JSON` | json | `""` | Inline MCP server config list (wins over `_PATH`). MCP is opt-in. |
| `MIMIR_MCP_SERVERS_PATH` | path | `""` | Path to a JSON MCP server config file. |

## Access control & authz

See the [authorization reference](authorization.md) for the requester-resource
model, trusted-service matrix, resource and IFC layers, extension obligations,
and the shadow-first enablement runbook. Human roles are canonical-level policy
in `<MIMIR_HOME>/state/identities.yaml`: `user` admits normal inbound use and
`admin` admits admin-required operations. Generic `/event` API credentials
authenticate transport only; they do not create a named requester.

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_ACCESS_CONTROL_ENFORCED` | bool | `false` | Enforce tool, sink and IFC policy; also keeps the bridge author gate closed even if `MIMIR_OPEN_BRIDGE=true`. Compatible with every `MIMIR_MODEL_SPEC` provider: on `claude-code:*` too, Mimir runs every tool call itself. |
| `MIMIR_OPEN_BRIDGE` | bool | `false` | Explicit opt-out of the default `identities.yaml` author gate for external `user_message` and generic HTTP `/event` intake when access control enforcement is off. Unknown, missing and non-allowlisted authors are otherwise refused before queueing; trusted internal sources and other triggers keep their existing behavior. Does not change tool, sink or IFC enforcement. |
| `MIMIR_OUTBOUND_PRIVACY_ENFORCE` | bool | `false` | Refuse external-sink writes containing an exact operator term from `<MIMIR_HOME>/private-terms.txt`. When false, private-term matches are shadow-logged and proceed. Credential matches are always refused independently of this flag and `MIMIR_ACCESS_CONTROL_ENFORCED`. |
| `MIMIR_EGRESS_APPROVED_URLS` | URL or JSON array | `""` | URLs approved for application network egress. A URL without a wildcard is exact. Use an explicit trailing `/*` to approve a path prefix such as `https://arxiv.org/abs/*`; scheme and host are matched exactly and path prefixes match only at the `/` segment boundary. Exact/session-approved `fetch_url` destinations remain available after untrusted active ingest, while scope-only destinations are turn-taint gated because their path and query suffixes are model-selected. Configure multiple entries as a JSON array, for example `["https://hooks.example/a", "https://arxiv.org/abs/*"]`; comma-separated URL lists are not supported. |
| `MIMIR_HEARTBEAT_APPROVED_URLS` | URL or JSON array | `""` | URLs the heartbeat service may fetch, using the same exact URL and explicit trailing `/*` scope forms as `MIMIR_EGRESS_APPROVED_URLS`. Configure multiple entries as a JSON array; comma-separated URL lists are not supported. |
| `MIMIR_PROJECT_TEST_COMMAND` | JSON object | unset | Operator-owned project test invocation for trusted-service turns: `{"argv":["/absolute/root-owned/test-runner","fixed","arguments"],"cwd":"/configured/project/root"}`. The executable must be an absolute, executable, non-symlink file outside service-writable roots; `cwd` must be within `MIMIR_FILE_TOOL_ROOTS`. The model may append only bounded relative test paths/selectors, never options or a different command. Interpreter commands are rejected. Unset preserves the ordinary shell-profile refusals. |
| `MIMIR_SHELL_PASS_ENV` | comma-separated exact env names | `""` | Grant named process variables to interactive `shell_exec` children in either mode. No globs; only present names are passed and logged (names only) as `interactive_shell_env_passthrough`. By default these shells receive HOME, LANG, TZ, LC_*, TERM, TMPDIR, USER, LOGNAME, MIMIR_HOME and a pinned PATH; credentials are excluded. Use declared service commands or forge tools for sanctioned authenticated flows. The literal secret-store/procfs operand screen is best effort: globs (`.e*v`), braces (`{.env,x}`), variable indirection (`f=.env; cat $f`) and interpreter code (`python -c "open('.env')"`) can bypass it. The environment scrub plus non-dumpable Linux mimir CLI processes (including server, watchdog and Worklink) are the real controls for their ambient credentials, not filesystem isolation. Non-dumpable processes disable same-uid procfs inspection and core dumps; the server reapplies this after pending-update exec. Non-mimir same-uid processes with inherited secrets (such as codex-auth-sync and dev vite/esbuild watchers) remain readable; minimize their environments or isolate identities. Root/CAP_SYS_PTRACE bypasses the procfs protection. |
| `GOG_HOME` | path | unset | Optional gogcli secret-store root. Interactive shell operands under this root are refused; the variable is not passed into the shell unless explicitly named in `MIMIR_SHELL_PASS_ENV`. |
| `MIMIR_CROSS_PLATFORM_PULL` | bool | `true` | Cross-platform recent-context pull. `false` stops canonical cross-platform history matching, but does not isolate authorization roles: aliases still share their canonical identity's access metadata. |
| `MIMIR_OPERATOR_ALERT_CHANNEL` | str | `""` | Channel id for high-priority operator alerts, including pairing digests. With enforced Discord/Slack intake, an empty channel warns at startup; review pending users at `/app/admin/users` or with `mimir identities list`. |
| `MIMIR_PAIRING_PENDING_MAX` | int | `100` | Max pending pairing requests retained. |
| `MIMIR_PAIRING_OPERATOR_DIGEST_DELAY_SECONDS` | float | `1.0` | Coalesce window for operator pairing-notification digests. |
| `MIMIR_PAIRING_DM_AUTO_REPLY_ENABLED` | bool | `true` | Send a one-time pairing code to unpaired DM users. |
| `MIMIR_PAIRING_DM_AUTO_REPLY_INTERVAL_SECONDS` | float | `30.0` | Global rate limit between DM auto-replies. |
| `MIMIR_PAIRING_DM_AUTO_REPLY_TEXT` | str | `` I don't recognize you yet, so I can't reply until the operator approves you. Your pairing code is `{code}` (valid for 1 hour). Send it to the operator; after approval, send your message again. `` | DM reply template; `{code}` is replaced, or a code line is appended if absent. |

## Spawn (subagent) controls

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_SPAWN_MAX_CONCURRENT` | int | `3` (floor 1) | Max concurrent spawned CLI subprocesses. |
| `MIMIR_SPAWN_MAX_PER_HOUR` | int | `20` (floor 1) | Sliding-window per-hour spawn cap. |
| `MIMIR_SPAWN_MAX_DEPTH` | int | `2` (floor 1) | Recursion-depth cap on nested spawns (fork-bomb guard). |
| `MIMIR_OPENCODE_SPAWN_ARGS` | str (shell) | `""` | Extra flags appended to `opencode run` (e.g. `--format json`); shlex-split. |

> `MIMIR_SPAWN_DEPTH` is set by the harness on child subprocesses to track
> recursion depth — it is not an operator setting.

## Worklink / chainlink / factory

Worklink reads deployment settings from `<MIMIR_HOME>/worklink.yaml`. The test
gate and OpenCode executor shell policy must agree. When
`backends.opencode.bash_allowlist` is omitted, Worklink conservatively derives
the effective default as `git *` plus only the approved build runner named by
`defaults.test_command`. The built-in Python-oriented configuration is therefore
`test_command: "uv run pytest -q"` with `bash_allowlist: ["git *", "uv *"]`.
Supported derived runners are `uv`, `npm`, `pnpm`, `yarn`, `bun`, `mvn`, Maven
Wrapper, `gradle`, Gradle Wrapper, `cargo`, and `go`. General launchers such as
`bash`, `sh`, `env`, `make`, and language interpreters are not derived.

An operator-set allowlist replaces the derived default and must admit the
configured test command. Empty lists deny all executor shell commands and thus
fail configuration reconciliation for a non-empty test command. The catch-all
`"*"` is always rejected. Startup logs the effective list; a refused command
reports `backends.opencode.bash_allowlist` and those effective patterns.

Node deployment:

```yaml
defaults:
  test_command: "npm test"
backends:
  opencode:
    bash_allowlist: ["git *", "npm *"]
```

Java deployment using Gradle Wrapper:

```yaml
defaults:
  test_command: "./gradlew test"
backends:
  opencode:
    bash_allowlist: ["git *", "./gradlew *"]
```

Both examples use explicit lists for auditability; omitting `bash_allowlist`
derives the same two patterns. The setting is operator configuration only:
repository files and model-generated values never add permission entries.

| Flag | Type | Default | Description |
|---|---|---|---|
| `GITHUB_REPOS` | csv `owner/repository` | unset | Legacy projection of `repositories.yaml` `repositories[].slug`. When the repository inventory is declared, an omitted value is derived and a disagreeing value is a startup error. Without the inventory, it retains the legacy repository allowlist behavior. |
| `MIMIR_WORKLINK_REPO` | str | unset | Dedicated base repository Worklink branches from (back-compat alias of `WORKLINK_REPO`, which wins). Never inferred from cwd or the Mimir installation. |
| `MIMIR_WORKLINK_AGENT_ID` | str | `agent_id` in the home's `.chainlink/agent.json` | Deployment's Chainlink lock owner. If both are set, they must match. If neither is available, a home with `worklink.yaml` logs a startup warning; orphan lock reconciliation is skipped and recovery cannot reclaim retained locks. The generated claim-comment owner does not substitute for the lock claimant. |
| `MIMIR_WORKLINK_CLAIM_OWNER` | str | process-generated | Internal process-scoped owner recorded in claim comments and inherited by detached Worklink controllers. |
| `MIMIR_WORKLINK_GATE` | `1` | unset | Internal marker exported by the enabled Worklink leaf executor. It identifies commands running in the build-gate sandbox; operators and repository configuration must not set it. |
| `PYTEST_ADDOPTS` | pytest arguments | unset | Existing pytest options are preserved by the Worklink gate alongside its fresh JUnit/cache reporting options. Failed-node reruns override selection and use `-n 0`, retaining execution settings such as warning policies. |
| `MIMIR_WORKLINK_REAPER_CRON` | cron | `*/30 * * * *` on homes with `worklink.yaml` | Cultivate's scheduled stale-claim reaper also reconciles merged Worklink leaves. The runtime default applies to fresh setups and upgrades without changing `compose.env` or operator values; an explicitly empty value disables the job. Homes without `worklink.yaml` register no reaper job. |
| `MIMIR_WORKLINK_CODEX_RECONCILE_CRON` | cron | `*/15 * * * *` | Cultivate's periodic Codex OAuth credential reconciliation schedule (`worklink-codex-reconcile`). Empty disables. |
| `MIMIR_WORKLINK_GATE_TMPDIR` | path | unset | Optional temporary directory override for Worklink gate JUnit/evidence artifacts. It must be an existing absolute directory, owned by the worker user (`worklink`), with mode `0700`; Worklink never creates or repairs it, and a gate fails when the directory doesn't qualify. |
| `MIMIR_PR_WRITE_RETIREMENT` | str | unset | Cultivate process-env toggle for retiring or rolling back the legacy PR write path; managed with `mimir cultivate pr-retirement` (see [PR checkout recovery](pr-checkout-recovery.md)). |
| `MIMIR_NPM_REGISTRY` | URL | `https://registry.npmjs.org` | Operator-owned npm registry URL used by Cultivate's package-comparison review tooling. |
| `MIMIR_SCRATCH_JANITOR_CRON` | cron | `13 4 * * *` (on) | Daily scratch-retention sweep of the home's ephemeral roots; empty disables. |
| `MIMIR_MALLOC_TRIM_CRON` | cron | `*/5 * * * *` (on) | `mimir run` trims freed glibc heap every five minutes on Linux; empty disables. No job is registered on other platforms or with jemalloc/tcmalloc in `LD_PRELOAD`. Changes require a restart; only RSS drops of at least 16 MB emit `malloc_trim`. |
| `MIMIR_SCRATCH_TTL_DAYS` | int | `1` | Age (newest contained mtime, days) before a scratch entry is swept; the recency check keeps in-use checkouts. `<= 0` disables the janitor. |
| `MIMIR_SCRATCH_JANITOR_ROOTS` | list | `scratch,attachments/fetch-cache` | Comma-separated home-relative roots to sweep (nested paths allowed, e.g. `state/worklink/transcripts`); absolute or `..` entries are rejected. |
| `MIMIR_CHAINLINK_AUTOINIT` | bool | `1` (on) | Auto-run `chainlink init` on boot if `.chainlink` absent and the CLI is present. |
| `MIMIR_FACTORY_EPICS_ENABLED` | bool | on | Factory epic dispatch in the chainlink-orchestrator poller (`worklink:epic`). Only explicit `0`/`false`/`no`/`off` (case-insensitive) disables it; unset and other values enable it. |
| `MIMIR_FACTORY_ENTRYPOINT` | absolute path | `/opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js` | Package-bound feature-factory 0.15.1 launcher. Worklink rejects relative, missing, unpinned, or adapter-version-mismatched entrypoints. |
| `MIMIR_FACTORY_MAX_CONCURRENT` | positive int | `1` | Factory-only concurrent Chainlink claim cap. The ordinary leaf cap remains `defaults.max_concurrent` with default `2`. |
| `MIMIR_FACTORY_MAX_RETRIES` | ASCII decimal integer | `5` | Factory `/feature` retry budget. Accepts exactly ASCII `[0-9]+` valued from `1` through `9007199254740991`; absent or invalid values fall back to `5`. |
| `MIMIR_FACTORY_RUN_TIMEOUT_S` | float | `43200` (12h) | OpenCode process liveness backstop. Expiry cancels only the verified process group. |
| `MIMIR_FACTORY_STALE_HEARTBEAT_S` | float | `900` (15m) | Diagnostic threshold for stale factory lock observations. It never authorizes dispatch, lock stealing, cancellation, or deletion. |
| `MIMIR_FACTORY_STARTUP_STATUS_TIMEOUT_S` | float | `300` (5m) | How long the controller waits for the factory to publish its first status before failing the attempt. The window must cover OpenCode's boot, config and plugin loading, one model round trip, and `factory init`; the former hardcoded `120` killed runs that were still starting. Raising it only slows detection of a factory that never starts, since a started run is bounded by `MIMIR_FACTORY_RUN_TIMEOUT_S`. Absent is silent; a non-numeric or non-positive value is announced and the default used. |
| `MIMIR_WORK_ITEM_JSON` | JSON object | unset | Internal factory-dispatch payload set by Worklink for a claimed Chainlink epic. The repository resolver emits it unchanged and skips GitHub issue lookup; operators should not set it for direct local runs. |
| `MIMIR_SOURCE_DIR` | path | unset | Editable controller source checkout, used by pollers and by Worklink's base-overlap refusal. Leave unset for a PyPI install with no source checkout. |
| `MIMIR_WORKLINK_MAX_STDOUT_BYTES` | positive int | `67108864` (64 MiB) | Maximum stdout retained from a Worklink backend subprocess. Invalid or non-positive values use the default; exceeding the cap terminates the subprocess. |
| `MIMIR_WORKLINK_MAX_STDERR_BYTES` | positive int | `16777216` (16 MiB) | Maximum stderr retained from a Worklink backend subprocess. Invalid or non-positive values use the default; exceeding the cap terminates the subprocess. |

The daemon receives command `feature` with exactly `--autonomous --max-retries 5
chainlink-<id>`. `MIMIR_FACTORY_MAX_RETRIES` defaults to `5`, accepts exactly ASCII
`[0-9]+` in range `1..9007199254740991`, and falls back to `5` for absent or
invalid values. feature-factory stages the workflow inside the run
directory; exact token `--auto` is never passed. Worklink's base selects the
checkout start point and PR target; it is not factory `--base`, which is never
passed.

Before factory initialization, Worklink reads the effective checkout
`git config --get user.name` and `git config --get user.email`. Both must be
nonblank. Trusted captured Git settings enter the session environment; ambient
`GIT_*` values and agent authentication homes do not.

Worklink requires canonical `MIMIR_FACTORY_PUBLISHING_IDENTITY`, without control
characters. A legacy `.factory.json.publishing_identity` key refuses admission
even when that environment variable is valid; remove the key through a reviewed
repository edit. There is no repository fallback. For GitHub publication Worklink
verifies the credential this process is already bound to, `GITHUB_TOKEN`, rather
than selecting among candidates: `GH_TOKEN` is a child-only alias for `gh`, and
verifying a second credential in a process that already verified one is refused
by the forge identity memo before `/user` is ever reached. That token's owner is
compared against the selected identity before dispatch, then both child aliases
are normalized to it. `GH_TOKEN` and `GITHUB_TOKEN` set to different values fail
dispatch as an operator ambiguity rather than one being preferred, and a missing
`GITHUB_TOKEN` fails naming that variable - in both cases without disclosing
values.

The daemon projects canonical `MIMIR_FACTORY_PUBLISHING_IDENTITY` as
`FACTORY_PUBLISHING_IDENTITY`; operators do not configure a second precedence
source. Epic admission still requires the original agent `GITHUB_TOKEN`. A
GH-only daemon configuration never manufactures that parent credential.

## Worklink YAML

Worklink reads `<MIMIR_HOME>/worklink.yaml`. This is separate from `.env`: YAML
selects Worklink execution behavior and backends, while the environment table
above configures the Mimir process. Omitted keys use the defaults below.

| Top-level key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `defaults` | mapping | `{}` | Holds routing, execution, autonomy, and compatibility defaults described below. | `defaults: {backend: opencode}` |
| `repository` | `owner/repository` | unset | Names Worklink's target from the neutral `repositories.yaml` inventory. | `repository: owner/service` |
| `routes` | list[mapping] | `[]` | Selects tool/compute backends using first-match-wins rules. | `routes: [{label: worklink:epic, backend: feature_factory}]` |
| `backends` | mapping | `{}` | Configures the shipping tool-backend adapters. | `backends: {opencode: {bin: opencode}}` |
| `opencode` | mapping | `{}` | Operator-only private daemon settings; accepts `factory_profiles`. | `opencode: {factory_profiles: {builder: {variant: high}}}` |
| `compute_backends` | mapping | `{}` | Configures compute substrates (`local_subprocess` and `opencode_daemon`, each accepting an empty block `{}` only). | `compute_backends: {local_subprocess: {}}` |
| `publication` | mapping | `{}` | Optional commit trailers (`commit_trailers`) and PR footer (`pr_footer`, up to 200 printable chars) added by Worklink publication. | `publication: {commit_trailers: ["Signed-off-by: Bot <bot@example.com>"]}` |
| `tracker` | mapping | unset | External issue-tracker integration (GitHub Issues, Linear, or Jira triage and optional `close_on_merge`). | `tracker: {kind: github-issues}` |
| `tool_pins` | list[mapping] | `[]` | Records operator-owned external-tool pins for drift and bump issue generation. | `tool_pins: [{name: opencode, category: coding-cli, pin: "2.5.1", smoke: "opencode --version"}]` |

### Cultivate operator overrides

Prefer `<MIMIR_HOME>/worklink.local.yaml` over hand-editing setup-owned
`worklink.yaml`. The optional overlay is operator-owned: setup never writes or
deletes it, and never includes it in generated-file edit detection. Setup still
refuses hand edits to `worklink.yaml`, and validates the effective configuration.
Homes without an overlay keep their existing behavior.

Only these keys are allowed:

- `defaults.timeout_s`, `defaults.reaper_ttl_s`, `defaults.max_claim_attempts`,
  `defaults.ci_wait_timeout_s`, `defaults.ci_requests_per_hour`, and
  `defaults.max_concurrent`: positive integers
  overriding the generated values.
  The CI request budget defaults to 1,800 per hour, shared by Worklink waits and
  recovery probes in this home.
- `backends.<name>.bash_allowlist_extra`: a list appended to that backend's
  configured (or derived) allowlist. Supported allowlist backends are `opencode`
  and `claude_code`; entries use each backend's existing permission grammar.
  Catch-all OpenCode `*` rules remain forbidden.

```yaml
# worklink.local.yaml
defaults:
  timeout_s: 7200
  reaper_ttl_s: 86400
  max_concurrent: 3
  ci_wait_timeout_s: 7200
backends:
  opencode:
    bash_allowlist_extra:
      - "npm *"
      - "npx *"
```

Every other key is an error, not an unrestricted YAML merge. Effective values
must satisfy all config invariants, including `reaper_ttl_s >= 2 * timeout_s`
and `factory_resumable_retention_s >= reaper_ttl_s`. Invalid overrides fail
loading with an error naming `worklink.local.yaml`; unlike legacy base configs,
an overlay's unsafe reaper TTL is not silently raised.

Run `mimir worklink config-describe --home /path/to/home` to validate and display
each overridden key, its effective value, and its `worklink.local.yaml` source.
For `bash_allowlist_extra`, the display shows the complete appended allowlist.
Restart/reload the deployment through the normal operator procedure after
changing settings that a running process has already loaded.

To migrate existing hand edits:

1. Back up both the edited `worklink.yaml` and the last setup-written version.
2. Move the supported default changes into `worklink.local.yaml`. For allowlist
   changes, list only the additional rules under `bash_allowlist_extra`; the
   generated rules are retained. Unsupported edits cannot be migrated through
   this closed overlay surface.
3. Restore `worklink.yaml` byte-for-byte from the setup-written backup, including
   comments/formatting (and matching setup's recorded digest).
4. Run `config-describe`, then re-run `mimir cultivate setup` without `--force`.
   The overlay remains intact. Do not use `--force` as a substitute for migrating
   operator changes; it replaces the generated file.

### Granting one leaf another attempt

Prefer a per-leaf grant over increasing deployment-wide `max_claim_attempts`
when only one exhausted plain leaf or `worklink:epic` leaf needs another try:

```bash
mimir worklink grant-attempt 1131 --reason "Infrastructure fault consumed the last attempt" --home /path/to/home
```

The command refuses leaves labelled `worklink:in-progress`, issues with active
claims or controllers, and leaves with an ordinary or already-granted attempt
available. Any retained factory driver for an epic must be verified dead;
archived records do not hold up a grant. Each successful invocation authorizes
exactly the next claim ordinal for that leaf, even if historical usage already
exceeds today's configured limit. Once used, another invocation can grant one
more. Grants do not raise the global limit or reset history.

Every grant records the reason and a shared grant ID in a durable
`worklink_attempt_granted` event and a `WORKLINK_ATTEMPT_GRANTED` Chainlink
comment before activating operator-owned state under
`state/worklink/attempt-grants/`. Bare comments cannot authorize grants; keep
this state with the home and do not hand-edit it. Audit failure leaves the
allowance unchanged. Legacy claim resets start a new generation and invalidate
unused grants from the old generation.

Granting changes no labels, retained state, or incident holds. Resolve the
underlying fault, clear any incident through the existing operator recovery
procedure, and re-arm explicitly. For a retained epic session, follow the
existing `rearm-session` or `resume-session` procedure as appropriate. A Worklink
grant covers a claim attempt only; the factory's `grant-retry` and
`grant-remediation` commands manage the run's own slice and remediation budgets.

### Repository Inventory

The neutral repository and file-root inventory lives in
`<MIMIR_HOME>/repositories.yaml`, separate from Worklink's execution settings:

```yaml
repositories:
  - slug: owner/service
    root: /workspace/service
    mode: rw
    origin: https://github.com/owner/service.git
    base_branch: trunk
    test_command: npm test
    test_timeout_s: 5400  # Optional; implicit default suite otherwise uses 1800s.
    build_output_dirs: [target, node_modules]  # Optional; these are the defaults.
allowed_roots:
  - root: /benchmark
    mode: rw
  - root: /mimir-results
    mode: ro
```

Worklink names its target in its own file:

```yaml
# worklink.yaml
repository: owner/service
```

Declaring either inventory key enables the new source. Startup derives omitted
`GITHUB_REPOS`, `MIMIR_FILE_TOOL_ROOTS`, and, when Worklink names a target,
`WORKLINK_REPO` values; if a legacy value is still present, its effective value
must agree exactly or startup fails with both values. This permits
one-variable-at-a-time migration without widening file scope.

Every repository root must exist, be the checkout top level, and have a local
`remote.origin.url` exactly equal to `origin`. Duplicate slugs or roots and
an overlap between repository and allowed roots are fatal. A Worklink target
that is absent from the neutral inventory is also fatal. Run
`MIMIR_HOME=/path/to/home mimir run` after editing either file; the preflight
runs before application construction or socket binding and names the repository,
expected origin, and observed origin on failure.

`build_output_dirs` lists rebuildable top-level directory names to reclaim from
ended Worklink attempts, independently of checkout TTL holds. Only ignored,
untracked real directories are removed; source and preservation inputs stay.
Use `[]` to opt out. `mimir worklink config-describe` reports retained-attempt
and build-output allocated bytes. See [build-output retention](worklink-build-output-retention.md)
for safety, executor-image requirements, and operator verification.

#### Starved CI Exception for GitHub Review Approval

`pr_submit_review` can approve with runner-starved Actions jobs only if the
repository's entry in `repositories.yaml` explicitly opts in. Omit
`review.starved_ci_exception` to keep requiring green CI. For example:

```yaml
review:
  starved_ci_exception:
    min_queued_minutes: 90
    required_passing_checks:
      - checks (ubuntu-latest)
      - tests (ubuntu-latest)
      - browser (ubuntu-latest)
      - checks (macos-latest)
```

List the exact GitHub Actions check names that must succeed, with at least one
from each required platform. All listed checks must report `success` at the
reviewed head. Other completed checks may also be neutral or skipped. Any
failed check or non-passing commit status blocks approval. All unfinished
checks must still be queued with no runner assigned and no steps run. A queued
rerun cannot hide an earlier failure at that head. The minimum is 90 minutes
(the default); a repository can require a longer wait.

On a scoped review turn for an opted-in PR, the reviewer attempts approval if
there are no blocking source findings, all completed checks passed, and the
remaining checks are queued. The forge verifies the evidence; if approval is
refused, the reviewer comments with the reason. The GitHub poller offers the
review as soon as CI completes, or after `min_queued_minutes` plus five minutes
of waiting. If the forge reports that a job has not been queued long enough,
the poller can offer one extra review on that head after another such wait.

The supervisor's PR conversation comment must attest that full `./tools/verify`
passed with `CARGO_INCREMENTAL=0` under a medium heavy-run lease and name the
full SHA of the verified qualifier commit. The existing supervisor
local-verify report format is supported. A minimal comment is:

```markdown
**Supervisor local-verify attestation**

- **Qualifier:** `0123456789abcdef0123456789abcdef01234567`
- **Local verify:** `./tools/verify` passed (CARGO_INCREMENTAL=0, medium lease).
```

GitHub must identify the commenter as a trusted collaborator with repository
admin permission. The qualifier must be visible to GitHub's Compare API, which
must confirm that it equals or descends from the exact PR head. Tree equivalence
alone does not establish commit ancestry. An approval using the exception
records `ci-exception: starved-attested qualifier=<sha> attestation=<comment-id>`
in its review body. Worklink publication and GitHub's required-check and merge
rules still apply.

#### Repository Formatting

Declare a formatter explicitly in the repository's `repositories.yaml` entry:

```yaml
format_command: cargo fmt --all
# Optional: same allowed names and values as a test leg's env.
format_env: {CARGO_HOME: /opt/mimir-rust/cargo, RUSTUP_HOME: /opt/mimir-rust/rustup}
```

`format_command` is a non-empty command string split into shell-free argv with
the same executable resolution and `env -u NAME` rules as test legs. No shell
expansion or ambient credentials/environment are inherited. `format_env` uses
the test-leg allowlist (including the validated image Rust paths); it cannot
set `HOME`, `PATH`, credentials, or arbitrary process hooks.

`repo_format(repository, pull_request)` requires `repo.commit` for that exact PR
and an active, author-attested checkout lease. It runs **in the lease**, not in
the disposable `repo_test` snapshot, with the same worker identity, heavy lease
and run timeout as repository tests. Network access is denied, Git metadata is
not writable, and descendant processes are retired before returning the lease.
This formatter-only executor operation requires a rebuilt matching executor
image, Linux Landlock ABI 3+ and `libseccomp.so.2`; missing containment fails
closed. It does not enable general shell writes, review-only formatting, or
additional scope grants.

The result reports `changed_paths` and a bounded `diff_stat`. Only the published
PR's changed files relative to its observed base are eligible; local drafts
cannot expand this set. An edit anywhere else (including ignored or newly created
files) returns `format_outside_pr_paths` and `offending_paths`, after reverting
**all** formatter edits. Pre-existing staged/unstaged/untracked drafts are
preserved. Failed, timed-out, output-limited or cancelled formatting also rolls
back. The private rollback copy is bounded to 50,000 entries / 256 MiB, with
`format_tree_limit` refusing larger worktrees before execution.

Without a declaration the tool refuses with `format_not_configured`, naming
`repositories[].format_command` in `repositories.yaml`. It never stages or
commits: after lint reports formatting, run `repo_format`, review `repo_diff`,
commit with `repo_commit`, then rerun `repo_test(suite="lint")` (or the declared
lint suite). `repo_review` shell access remains read-only and `repo_test`
continues to use disposable snapshots.

#### Repository Test Suites

Set repository-level `test_timeout_s` next to `test_command` to change the
implicit `default` suite's timeout. It must be an integer from 60 to 10800
seconds inclusive; booleans, strings, fractional values and null are rejected.
It also sets `repo_format`'s run timeout and participates in `repo_exec`'s
maximum configured suite cap. Declared suites keep their own `timeout_s`.
Omitting it leaves existing timeout behavior unchanged. Cultivate setup preserves
this operator-maintained key, including reruns with `--test-command` or `--force`.

Each repository can declare `test_suites` (default `[]`) in
`repositories.yaml`. Each entry uses the `RepositoryTestSuite` fields:

| Field | Type | Default | Effect |
|---|---|---|---|
| `name` | str | required | Unique suite name matching `[A-Za-z0-9][A-Za-z0-9_.-]*`. The name `default` is reserved when the repository has a non-null `test_command`. |
| `command` | str | one of `command` or `legs` required | Non-empty, operator-configured test command, POSIX-split into fixed arguments. |
| `legs` | list[leg] | one of `command` or `legs` required | Ordered list of 1–4 named legs; stops at the first failed leg. Each leg's `command` is shell-free. |
| `setup` | list[step] | `[]` | Up to four named shell-free commands run before the legs, without selectors. Each has its own 1800-second bound, separate from the test budget. |
| `timeout_s` | int | `1800` | Run-only budget, 60–10800 seconds inclusive. Used for single commands and shared across focused legs. Also the fallback for selector-free multi-leg runs (see below). Booleans, strings and fractional values are rejected. |
| `tier` | str | `medium` | Local compile scheduler weight: `medium` takes 1 of 2 slots; `large` takes both. Focused Rust runs hold these slots across setup and all test legs. |
| `ci_gated` | bool | `false` | Operator assertion that hosted CI covers the same lane; labels the local run advisory. Not a publication authorization or a test pass. |
| `default` | bool | `false` | Select this suite when neither a suite name nor selectors are supplied. At most one suite may set `default: true`. |
| `selector_prefixes` | list[str] | `[]` | Non-empty literal prefixes used to route selector paths to this suite. |
| `selector_suffixes` | list[str] | `[]` | Non-empty literal suffixes used to route selector paths to this suite. |

For Mimir, a two-suite inventory entry looks like this (adjust the root to the
registered checkout):

```yaml
repositories:
  - slug: SquashMerge/mimir
    root: /workspace/mimir
    mode: rw
    origin: https://github.com/SquashMerge/mimir.git
    base_branch: main
    test_suites:
      - name: python
        command: uv run --extra dev --extra bench pytest -q
        default: true
        selector_prefixes: [tests/]
        selector_suffixes: [.py]
      - name: frontend
        command: npm run test:ci
        selector_prefixes: [frontend/]
        selector_suffixes: [.test.ts, .test.tsx]
```

To run core tests followed by the Cultivate leg in the same selected suite:

```yaml
test_suites:
  - name: python
    default: true
    selector_prefixes: [tests/, plugins/cultivate/tests/]
    selector_suffixes: [.py]
    legs:
      - name: core
        command: env -u MIMIR_PLUGINS uv run --extra dev --extra bench pytest -q
      - name: cultivate
        command: uv run --extra dev --extra bench pytest -q
        env: {MIMIR_PLUGINS: cultivate}
        default_paths: [tests, plugins/cultivate/tests]
```

Each leg requires a unique safe `name` and a non-empty `command`; `env`,
`default_paths` and a per-leg `timeout_s` are optional. `env` accepts `MIMIR_PLUGINS` and
`MIMIR_ACCESS_CONTROL_ENFORCED`, with string values matching
`^[A-Za-z0-9_,.-]{0,64}$`, plus the Rust allowlist: `RUSTUP_HOME`, `CARGO_HOME`,
`RUSTC_WRAPPER`, `SCCACHE_DIR`, `SCCACHE_CACHE_SIZE`. Rust paths must be absolute
without traversal; the wrapper must be exactly `/usr/local/bin/sccache`, and
cache size a positive size such as `20G`. Invalid configuration refuses `repo_test` with
`test_config_invalid` before any leg runs. Each leg starts from the runner's
fresh environment, plus its own declared `env`. A Rust leg or setup step
(command `cargo …`, including absolute cargo paths, or declared env containing
`CARGO_HOME`/`RUSTUP_HOME`) also defaults `RUSTC_WRAPPER` and `SCCACHE_DIR` from the
deployment environment when both are supplied, along with `SCCACHE_CACHE_SIZE`
when set. Explicit values win. The wrapper must be the executable, canonical
setup path `/usr/local/bin/sccache`; invalid defaults are ignored with a
`repo_test_sccache_ignored` event. No repository file, tool argument or PATH
lookup supplies these defaults. Non-Rust legs are unaffected. The wrapper
selects the persistent cache and socket directory for its effective UID.
A custom `SCCACHE_DIR` must also be a private directory owned by that UID.
Target directories remain private to each snapshot. Selectors are validated and
appended to **every** leg; a leg's `default_paths` are used only when no
selectors are given. All paths must exist in the authorized checkout. Results
include bounded per-leg output and pytest summaries, plus `failed_leg` on
failure. A wrapper fallback adds `cache: fallback` and a bounded, redacted
`cache_cause` to the affected leg or setup step, even if it succeeds.

Commands configured for focused PR repair, including wrappers, must accept and
honor the appended selectors. For example, configure a `make` wrapper only if
it forwards those arguments to the test runner and selects just those tests;
otherwise the full suite may run in the small lane and hit its cap.

When a suite has multiple legs and no selectors, each leg starts
with a fresh run budget. A leg's explicit `timeout_s` (integer, 60–10800
seconds) overrides the suite fallback. Without an override, named legs
`core` and `cultivate` get at least 3000 and 4200 seconds respectively; other
legs use the suite's timeout. Lease waiting does not use the leg's run-only
budget. A leg deadline reports `leg_deadline_exceeded`, `failed_leg` and
`progress_percent` (null when no percentage was reported).

For a conflict-remediation background job that ended only because of a leg
deadline, repeat the same selector-free default suite in the same clean
checkout at the same commit. Setup runs again, and passed legs from that
suite can be reused. The retry records their original job IDs in
`reused_legs`; publication still requires every leg to pass. Retry eligibility
is process-local and is not restored from job records after a restart.

With selectors, the legs share the suite's `timeout_s`, measured from the
first leg's start; subsequent legs receive only the remaining budget. A
shared-budget or single-leg timeout returns `test_timeout`; `failed_leg` names
the timed-out leg (or the next leg if the shared budget expired before it could
start). A focused Rust timeout with
compile output but no test-start/compile-completion output additionally reports
`timeout_phase: compile` and a hint naming whether sccache was active. Re-run
that focused command: completed compilations warm the cache when enabled; this
is incomplete validation, not a test failure or permission to publish.
More than four legs is a
`test_config_invalid` refusal before execution. The single-`command` form
retains its existing behavior.

For large Rust crates with memory-intensive compiles, set `tier: large` on the
focused suite to serialize `repo_test` against other local builder/focused jobs.
With a shared lease, the PR repair controller still puts selector-bearing test
steps in the small lane:

```yaml
test_suites:
  - name: focused
    command: cargo test
    selector_suffixes: [.rs]
    tier: large
```

This is a concurrency knob, not a memory reservation. The local scheduler and
host heavy lease are independent; other builds can still overlap. Repository
tools and Worklink heavy jobs report `oom_killed` when the controller-visible
cgroup v2 `memory.events` counter increases during execution. This is
container-wide evidence of memory exhaustion, not attribution to that job.
Missing/unreadable counters are unknown and add no field. Re-run once capacity
frees or reduce parallelism. The sccache wrapper reports signal statuses (254 or
negative signals without compiler JSON diagnostics) as
`worklink_sccache_compiler_signal`, without retrying the compile.

For a slow lint lane, for example:

```yaml
test_suites:
  - name: lint
    command: ./tools/verify --lane lint
    timeout_s: 5400
    ci_gated: true
```

Set `ci_gated: true` **only after the operator verifies that hosted CI runs the
same lane and is an acceptable publication gate**. This is a trusted assertion
in `$MIMIR_HOME/repositories.yaml`, not something PR content or an agent may set
to waive checks. An absent/false flag means parity is **not declared**, not that
CI is known to lack the lane. `repo_test` tool and remediation guidance list
coverage per suite, including synthesized defaults. The flag does not change
execution, turn failures into passes, grant push authority, or satisfy existing
full-test evidence requirements without a successful default-suite run. Scoped
tests and repository/operator publication policies still apply.

Lane timeouts report `timeout_phase` (`compile` for an explicit Cargo
build/check/clippy command, otherwise `unknown`) and `timeout_s`, the configured
suite limit, not the lease-extended worker deadline. Empty output alone is not
proof of compilation. The repair guidance distinguishes an infrastructure
limit from a failed check: raise `timeout_s`, or use hosted CI for that lane
only if operator guidance allows. Setup time is separate and cannot consume the
legs' budget. Focused Rust scheduling tiers and compile concurrency bounds are
unchanged; suite timeouts do not widen those bounds.

`repo_test` resolves the command and suite as follows:

- Without suites, legacy behavior is unchanged: the repository `test_command`
  wins, otherwise `defaults.test_command` supplies the deployment fallback. This
  command is exposed as the default suite named `default`.
- With suites, a declared `default: true` wins. If none is declared but the
  repository has a `test_command`, that command is synthesized as a default suite
  named `default`. Deployment configuration does not supply a default when suites
  are declared.
- An explicit `suite` selects by name. Otherwise, when selectors are supplied,
  every selector's path must match a prefix **or** suffix of the same single
  suite. Matching uses the path before any pytest `::` node suffix, not globs.
- With neither an explicit suite nor selectors, the default suite is selected.
  If there is no default, or selectors do not identify exactly one suite, the
  request is refused with `test_suite_selection_refused`. A valid explicit name
  that has no configured suite produces `test_suite_unavailable`. Both refusals
  list available suites.

Selection does not relax selector validation: frontend selectors must be bounded
relative `.ts` or `.tsx` file paths, with no pytest-style `::` node selectors.
For example, `frontend/src/example.test.tsx` routes to `frontend` in the sample;
it cannot be combined with `tests/test_example.py` in an automatically routed run.

The runner POSIX-splits the selected command and launches it without a shell.
For declared suites using `npm run` scripts, it inserts `--` before appended
selectors when needed, producing e.g.
`npm run test:ci -- frontend/src/example.test.tsx`. Mimir's root `package.json`
defines `test:ci` as `npm ci && vitest run`: npm interprets that script, not the
runner's command parser. The script runs only in the disposable snapshot under
the existing containment policy, with a fresh `HOME` per execution and no shared
npm cache. Suite configuration does not grant live-checkout execution or widen
containment permissions.

Results include the selected suite, resolved command, and whether the command
came from `repository` or `deployment` configuration. Only a run of the default
suite **without selectors** records the existing full-test evidence. In the
sample, running the frontend suite, even without selectors, does not satisfy or
bypass that gate; the default Python suite remains required.

### Defaults

| Key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `defaults.backend` | backend name | `opencode` | Selects the tool backend when no route or category override matches. | `backend: opencode` |
| `defaults.timeout_s` | int | `1800` | Maximum seconds allowed for the backend/compute run. | `timeout_s: 3600` |
| `defaults.test_command` | command string | `uv run pytest -q` | Command Worklink uses for observed test evidence. Granting the typed `repo_test` capability lets a remediation turn run this same configured command, shell-free, in its authorized PR checkout lease. | `test_command: "/usr/bin/npm test"` |
| `defaults.gate_rerun_max_failures` | nonnegative int | `10` | Maximum failed pytest node IDs eligible for one serial rerun per gate observation; `0` disables reruns. Above the bound, unsupported commands, collection errors, or incomplete rerun reports retain the failed gate. A complete rerun separates `flaky_tests` from persistent `failed_tests` and emits `worklink_gate_flaky_tests`. Both pre-commit and post-commit gate observations retain their evidence. | `gate_rerun_max_failures: 10` |
| `defaults.max_ci_repair_rounds` | nonnegative int | `3` | Maximum CI-gated repair rounds attempted per leaf before escalating. | `max_ci_repair_rounds: 3` |
| `defaults.ci_wait_timeout_s` | positive int | `3600` | Maximum seconds Worklink waits for CI checks in CI-gated mode. | `ci_wait_timeout_s: 3600` |
| `defaults.ci_requests_per_hour` | positive int | `1800` | Hourly GitHub API request budget shared by Worklink CI waits and recovery probes in this home. | `ci_requests_per_hour: 1800` |
| `defaults.ci_starved_reruns` | nonnegative int | `2` | Maximum runner-starved CI reruns before labelling `worklink:ci-runner-starved`. | `ci_starved_reruns: 2` |
| `defaults.max_new_untracked_files` | nonnegative int | `200` | Cap on newly created untracked files allowed in an attempt checkout. | `max_new_untracked_files: 200` |
| `defaults.backend_by_category` | mapping | `{}` | Selects a backend by tool category after no route matches. | `backend_by_category: {coding-cli: opencode}` |
| `defaults.category_defaults` | mapping | `{}` | Compatibility alias for `backend_by_category`; ignored when that key is non-empty. | `category_defaults: {coding-cli: opencode}` |
| `defaults.compute_backend` | compute name | `local_subprocess` | Selects where the tool backend runs (`local_subprocess` or `opencode_daemon`). | `compute_backend: local_subprocess` |
| `defaults.compute` | compute name | `local_subprocess` | Compatibility alias for `compute_backend`; ignored when that key is present. | `compute: local-subprocess` |
| `defaults.base_branch` | str | `main` | Branch attempt checkouts are based on and leaf PRs target. | `base_branch: release/0.7` |
| `defaults.base_fetch` | bool | `true` | Refreshes `origin/<base_branch>` before creating an attempt checkout without moving the source checkout. | `base_fetch: false` |
| `defaults.max_concurrent` | positive int | `2` | Caps claims across autonomous poller/tool dispatch; the operator CLI is uncapped. | `max_concurrent: 4` |
| `defaults.reaper_ttl_s` | positive int | `86400` | Lost-heartbeat recovery grace in seconds. Minimum `2 * timeout_s` (3600 for a 1800-second leaf); lower values warn and are raised at load. Backend waiting and finalization, including gate reruns, heartbeat throughout; this is not a total-runtime bound or atomic publication fence. Factory claims are excluded from the leaf reaper. | `reaper_ttl_s: 86400` |
| `defaults.workspace_min_free_gib` | nonnegative int | `0` | Minimum free GiB threshold for Worklink workspace disk-pressure alerts (`0` disables; see [Worklink build output retention](worklink-build-output-retention.md)). | `workspace_min_free_gib: 20` |
| `defaults.factory_resumable_retention_s` | positive int | `86400` | Seconds to retain resumable factory run state (must be `>= reaper_ttl_s`). | `factory_resumable_retention_s: 86400` |
| `defaults.preserved_attempts_keep` | positive int | `3` | Number of unpublished attempt refs (`refs/worklink/<issue>/<attempt>`) retained per issue; pruned on close. | `preserved_attempts_keep: 3` |
| `defaults.allow_autonomous_local_subprocess` | bool | `false` | Allows autonomous use of `local_subprocess`, which has shared filesystem access and no network isolation. This accepts that blast radius; the operator CLI is unaffected. | `allow_autonomous_local_subprocess: true` |
| `defaults.epic_branch_prefix` | str | `epic/` | Compatibility-only field retained after integrated epic execution was removed; no 0.15.1 runtime consumes it. | `epic_branch_prefix: "epic/"` |
| `defaults.max_review_retries` | positive int | `3` | Compatibility-only parsed field; no 0.15.1 runtime consumes it. | `max_review_retries: 3` |
| `defaults.max_claim_attempts` | positive int | `3` | Maximum claim attempts per issue before autonomous dispatch stops retrying (overridable in `worklink.local.yaml` or per leaf via `mimir worklink grant-attempt`). | `max_claim_attempts: 5` |
| `defaults.tiered_review` | mapping | framework defaults | Compatibility-only parsed review classifier; its child keys are described below. | `tiered_review: {multi_vote_reviewer_count: 5}` |

Worklink dispatch from a poller or scheduled tick uses that trigger's priority.
`worklink-ready-queue`, `github-activity`, and `github-ci-watch` ship at `high`.
Use `pollers-overrides.yaml` to retune them, or `scheduler.yaml` to set a tick's
priority. A turn that continues after a background job keeps the priority of the
turn that started the job. A turn started by an HTTP `/event` call counts as
`normal`. Interactive turns (chat and editor sessions) and the operator CLI bypass
quota arbitration.

`defaults.trusted_test_retries` is **retired**, not an operator setting in
0.15.1. It belonged to the removed distributed trusted-test runner. A value in
YAML has no effect and must not be used as a retry guarantee; for example,
remove `trusted_test_retries: 1` from an older deployment file.

The remediation parser for `defaults.test_command` uses POSIX argument splitting
and a fixed system `PATH`; it does not run a shell. Use an executable available
there or an absolute path. Pipelines, redirects, glob expansion, `&&`, and
environment assignments are not interpreted. A leading `env -u NAME` (or
`env --unset NAME`) is supported, but `env NAME=value` is not. Thus this is a
valid non-Python configuration:

```yaml
defaults:
  test_command: "env -u NODE_OPTIONS /usr/bin/npm test -- --runInBand"
```

### Tiered review compatibility fields

These keys are parsed for old deployment files but are currently inert. If a
list is supplied, it replaces rather than extends the framework default.

| Key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `defaults.tiered_review.high_risk_scope_patterns` | list[str] | migration/schema, auth/credential, generated/lockfile, workflow/Docker/Terraform globs | Retains the old high-risk path patterns for config compatibility; no current reviewer consumes them. | `high_risk_scope_patterns: ["src/auth/**"]` |
| `defaults.tiered_review.high_risk_labels` | list[str] | `risk:high`, `security`, `auth`, `migration`, `prod-data`, `generated-code`, `hotspot` | Retains the old high-risk labels for config compatibility; no current reviewer consumes them. | `high_risk_labels: ["security"]` |
| `defaults.tiered_review.multi_vote_reviewer_count` | positive int | `3` | Retains the old reviewer count for config compatibility; no current reviewer consumes it. | `multi_vote_reviewer_count: 5` |

### Routes

`routes` defaults to `[]`; entries are evaluated in order and the first match
wins. Each route needs `backend` and at least one selector to be useful.

| Key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `routes[].backend` | backend name | required | Tool backend selected by this route. | `backend: feature_factory` |
| `routes[].label` | str | unset | Matches when the issue has this label. | `label: worklink:epic` |
| `routes[].repo` | str | unset | Matches this `owner/repo`. | `repo: acme/service` |
| `routes[].tool_category` | str | unset | Matches the requested backend tool category. | `tool_category: coding-cli` |
| `routes[].compute_backend` | compute name | `defaults.compute_backend` | Overrides the compute backend for this route. | `compute_backend: local_subprocess` |

Example:

```yaml
routes:
  - label: worklink:epic
    backend: feature_factory
    compute_backend: local_subprocess
```

### Backend blocks

`backends` defaults to `{}`. `opencode`, `claude_code`, and `feature_factory` ship in
0.15.1. An unknown referenced backend fails configuration loading; stale settings
for an unreferenced backend are warned and dropped.

| Key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `backends.opencode.bin` | str | `opencode` | Executable used for `opencode run`. | `bin: /usr/local/bin/opencode` |
| `backends.opencode.args` | list[str] | `[]` | Adds arguments not owned by Worklink. `-m`/`--model`, `--variant`, `--dir`, and `--` are rejected because Worklink supplies them. | `args: ["--format", "json"]` |
| `backends.opencode.test_env` | mapping[str, str] | `{}` | Exports allowed test/toolchain settings into the executor: `PYTEST_ADDOPTS`, `RUSTUP_HOME`, `CARGO_HOME`, `UV_PYTHON_INSTALL_DIR`, `RUSTC_WRAPPER` (`/usr/local/bin/sccache`), `SCCACHE_DIR`, `SCCACHE_CACHE_SIZE`, `PLAYWRIGHT_BROWSERS_PATH`, plus installed `.mimir/tools.toml` `project_tool_env` exports. Values must be printable plain text without newlines or control characters; path keys must be absolute without `..`. | `test_env: {PYTEST_ADDOPTS: "-n 6"}` |
| `backends.opencode.bash_allowlist` | list[str] | `["git *", "uv *"]` | Replaces the deny-first shell command grants sent through `OPENCODE_PERMISSION`. Empty denies all shell commands; catch-all `*` is rejected. This is not a process sandbox. | `bash_allowlist: ["git *", "npm test*"]` |
| `backends.claude_code.model` | str | unset | Optional model override for the Claude Code Worklink backend. | `model: claude-sonnet-4-6` |
| `backends.claude_code.bash_allowlist` | list[str] | derived from `test_command` | Shell command allowlist enforced for the Claude Code Worklink backend. | `bash_allowlist: ["git *", "uv *"]` |
| `backends.claude_code.pass_env` | list[str] | `[]` | Exact environment variable names forwarded to the Claude Code Worklink backend. | `pass_env: ["RUST_LOG"]` |
| `backends.feature_factory.entrypoint` | absolute path | `MIMIR_FACTORY_ENTRYPOINT` or the fixed image path | Exact `feature-factory/bin/factory.js` used by every `node` control command and retained recovery record. | `entrypoint: /opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js` |
| `backends.feature_factory.host` | `opencode` \| `claude_code` | `opencode` | Selects which coding host executes feature-factory runs. | `host: claude_code` |
| `backends.feature_factory.model` | str | unset | Model override for feature-factory runs (valid only when `host: claude_code`). | `model: claude-sonnet-4-6` |

The retired `backends.feature_factory.bin`, `args`, `ready`, and `reviewer` keys are rejected with migration guidance. The image installs `feature-factory@0.15.1` and `opencode2-feature-factory@0.15.1` under one npm prefix and registers only the OpenCode adapter. Its exact factory dependency must match; managed V1 siblings are refused. The optional Claude adapter is not required. Runtime controls are `status`, `resume`, `heartbeat`, and run-ID-first `lock` actions; cancellation uses `mimir worklink stop` and never invokes a factory cancel transition or shared-daemon database maintenance.

### OpenCode factory profiles

Configure `opencode.factory_profiles` in the trusted deployment file
`<MIMIR_HOME>/worklink.yaml` (`/home/mimir/worklink.yaml` when unset). This is
a daemon-wide operator setting, not a repository or checkout setting. It is
not part of the closed `worklink.local.yaml` overlay surface.
The daemon reads it during preparation and emits the feature-factory plugin's
`options.profiles` alongside the existing deployment `options.profile.model`.
Apply changes through the normal operator daemon restart/recreation procedure;
the generated private config is not the editable source.

Each entry accepts only `model` and `variant`, either optional:

- `model`: a literal `provider/model` ID, such as `openai/gpt-6.2-sol`.
  Use OpenCode provider IDs, not Mimir's `codex-plus:model` syntax.
  Whitespace, `#variant` suffixes and `{env:...}` / `{file:...}` substitutions
  are rejected.
- `variant`: one of `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`,
  or `ultra`. This is the effort name passed to the plugin, not the leaf CLI's
  special `none` handling. Choose an effort supported by the selected model:
  the pinned plugin drops variants a model's advertised variant list does not offer.

Allowed keys are the agent IDs `feature-factory`, `run-orchestrator`,
`story-writer`, `codebase-researcher`, `design-interpreter`,
`spec-writer`, `work-decomposer`, `work-reviewer`, `test-verifier`,
`implementation-validator`, `backend-builder`, and `frontend-builder`;
the roles `story`, `research`, `design`, `planning`, `reviewer`, `test`, and
`builder`; and `default`. Unknown keys, fields and invalid values fail daemon
preparation with a config error.

Feature-factory 0.15.0 removed `story-reader`; the driver now writes the story
for an existing issue. Worklink drops a legacy `story-reader` profile with one
migration warning per process. Remove that entry from `worklink.yaml`.

The plugin selects the first nonempty profile in this order: agent ID → role →
`default` → deployment `profile`. Profiles are **not merged field by field**.
A model-only profile keeps the agent's declared effort; a variant-only profile
uses the daemon default model, not a less-specific profile's model. An empty
entry falls through. Omitting the setting (or using an empty mapping) leaves
generated config unchanged. Project OpenCode config remains disabled with
`OPENCODE_DISABLE_PROJECT_CONFIG=1`; neither profiles nor other daemon options
are loaded from a checkout.

Example multi-model project allocation:

| Agents | Model | Effort |
|---|---|---|
| Both drivers, spec-writer, work-decomposer, implementation-validator | `openai/gpt-6.2-sol` | `xhigh` |
| Both builders, work-reviewer, story-writer, design-interpreter | `openai/gpt-6.2-sol` | `high` |
| codebase-researcher, test-verifier | `openai/gpt-6.1-terra` | `high` |

```yaml
# <MIMIR_HOME>/worklink.yaml (deployment configuration, not a repository file)
opencode:
  factory_profiles:
    planning: {model: openai/gpt-6.2-sol, variant: xhigh}
    builder: {model: openai/gpt-6.2-sol, variant: high}
    reviewer: {model: openai/gpt-6.2-sol, variant: high}
    implementation-validator: {model: openai/gpt-6.2-sol, variant: xhigh}
    story-writer: {model: openai/gpt-6.2-sol, variant: high}
    design: {model: openai/gpt-6.2-sol, variant: high}
    research: {model: openai/gpt-6.1-terra, variant: high}
    test: {model: openai/gpt-6.1-terra, variant: high}
```

### Backend test environment

For example, to bound pytest runs launched by the model (including through bash):

```yaml
backends:
  opencode:
    test_env:
      PYTEST_ADDOPTS: "-n 6"
```

Pytest precedence is **pyproject addopts < PYTEST_ADDOPTS < command line**.
The gate still runs `defaults.test_command` unchanged, so an explicit `-n` on
that command wins. An executor command can likewise override this default; this
setting is not a hard resource limit. Values are exported literally, without
shell expansion or host environment lookup. Secret and model-selection variable
names are not accepted. The selected `test_env` keys and values are recorded in
run state, evidence JSON, and the `WORKLINK_EVIDENCE` comment, including recovered
runs; do not put secrets in test options.

`compute_backends` defaults to `{}`. Shipping compute blocks are
`compute_backends.local_subprocess` (hyphenated `local-subprocess` is normalized
to the same name) and `compute_backends.opencode_daemon`; each defaults to `{}`
and accepts no child settings.
Example: `compute_backends: {local_subprocess: {}}`.

### Tool pins

`tool_pins` defaults to `[]`. It is operator inventory for drift/bump tooling,
not an installer. Every item needs `name`, `category`, `pin`, and `smoke`; the
remaining fields are optional and default to unset.

| Key | Type | Default | Effect | Example |
|---|---|---|---|---|
| `tool_pins[].name` | str | required | Stable local tool name. | `name: opencode` |
| `tool_pins[].category` | str | required | Tool class used in maintenance output. | `category: coding-cli` |
| `tool_pins[].pin` | str | required | Expected version, tag, or SHA. | `pin: "2.5.1"` |
| `tool_pins[].smoke` | str | required | Command recorded as bump evidence; issue rendering does not execute it. | `smoke: "opencode --version"` |
| `tool_pins[].source` | str | unset | Upstream lookup strategy. | `source: npm` |
| `tool_pins[].package` | str | unset | Upstream package identifier. | `package: "@opencode/cli"` |
| `tool_pins[].repo` | str | unset | Upstream repository identifier. | `repo: anomalyco/opencode` |
| `tool_pins[].install` | str | unset | Human-readable install surface. | `install: scaffold Dockerfile` |
| `tool_pins[].risk` | str | unset | Human-readable upgrade risk. | `risk: high` |

## Optional-skill pollers (gmail / social / github)

These settings apply to opt-in poller skills and only matter once the
corresponding skill is installed. `MIMIR_SOCIAL_OUTBOX_APPROVERS` is also read
by the core proposals helper that verifies social-outbox merge approval.

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_GMAIL_QUERY` | str | `in:inbox newer_than:1d` | Gmail poller search query. |
| `MIMIR_GMAIL_MAX_FETCH` | int | `50` (clamp 1–200) | Max messages per gmail poll. |
| `MIMIR_SOCIAL_PLATFORMS` | csv-list | `bsky,x` | Platforms the social-cli pollers sync. |
| `MIMIR_SOCIAL_LIMIT` | int | `50` (clamp 1–200) | Per-sync item limit for the mentions poller. |
| `MIMIR_SOCIAL_FEED_LIMIT` | int | `50` (clamp 1–200) | Per-sync item limit for the feed poller. |
| `MIMIR_SOCIAL_USERS_DIR` | path | unset | Directory of tracked social users. |
| `MIMIR_SOCIAL_OUTBOX_APPROVERS` | csv-list | unset (withhold all) | Comma-separated list of GitHub logins allowed to approve social-outbox dispatch by merging the rolling outbox PR; entries are trimmed and compared case-insensitively. Unset or empty (including whitespace/comma-only) withholds every dispatch with `no_approvers_configured`; any malformed login entry withholds with `invalid_approvers_configured`; a merger outside the list is withheld with `merger_not_approved`. Both social-cli pollers forward this setting via `pass_env`. Accepted risk: an agent holding an allowlisted operator's token could self-merge; the allowlist authorizes the forge actor, not an independent human. A separate agent GitHub identity is needed to close that risk. |
| `MIMIR_GITHUB_SELF_LOGIN` | str | `""` | GitHub login to self-filter from poller events. Also the identity `GITHUB_TOKEN` must belong to before an authorized service-shell `gh` command runs; when unset, those `gh` commands are refused. |
| `MIMIR_GITHUB_TRUSTED_BOT_LOGINS` | csv exact logins | `""` (none) | Operator action: explicitly trust PR authors that are GitHub bots/apps, e.g. `dependabot[bot]`, on both forge reads and github-poller event payloads. The github-poller forwards this setting via `pass_env`. Case-insensitive exact match only; other bots remain untrusted. Set only for bot identities whose repository output you intend to attest. |
| `MIMIR_GITHUB_AGENT_LOGINS` | csv exact logins | `""` (none) | GitHub accounts of other agents (e.g. another Mimir bot) that may comment on PRs this agent reads. Their comments never vouch for earlier untrusted comments in a PR thread, just as this agent's own (`MIMIR_GITHUB_SELF_LOGIN`) and `[bot]` accounts never do. Case-insensitive exact match. |
| `MIMIR_GITHUB_REPOS` | str | unset | Non-secret repository selector available to pollers that explicitly forward it; the bundled GitHub poller uses `GITHUB_REPOS`. |
| `MIMIR_GITHUB_PRELOAD_REVIEW_SKILL` | legacy bool | unset | Retired by the bundled GitHub poller. Core still treats this value as non-secret if an older poller manifest forwards it. |
| `MIMIR_GITHUB_REVIEW_SKILL_PATH` | legacy path | unset | Retired by the bundled GitHub poller. Core still treats this value as non-secret if an older poller manifest forwards it. |

GitHub activity turns use short event briefs. The Cultivate review skill is
available on demand at `<home>/skills/cultivate-review/SKILL.md`.

## Bridges & social skill credentials

| Flag | Type | Default | Description |
|---|---|---|---|
| `DISCORD_TOKEN` | str | unset | Discord bot token (intents enabled in the developer portal). |
| `SLACK_BOT_TOKEN` / `SLACK_APP_TOKEN` | str | unset | Slack socket-mode app (both required). |
| `BSKY_HANDLE` / `BSKY_APP_PASSWORD` | str | unset | Bluesky handle + app password for the optional `social-cli` skill (not a bridge; do not use your main account password). |

## Auth (LLM & forge)

| Flag | Type | Default | Description |
|---|---|---|---|
| `ANTHROPIC_API_KEY` | str | unset | Pay-per-token Anthropic key. |
| `ANTHROPIC_AUTH_TOKEN` | str | unset | Anthropic Max-plan OAuth token (`claude setup-token`) or a gateway token. |
| `ANTHROPIC_BASE_URL` | str | unset | Gateway / Anthropic-compat base URL (LiteLLM, OpenRouter, Minimax, Kimi). |
| `ANTHROPIC_MODEL` | str | unset | Reader model override. |
| `ANTHROPIC_CUSTOM_MODEL_OPTION` | str | unset | Extra model option passed through to the gateway. |
| `CLAUDE_CODE_OAUTH_TOKEN` | str | unset | OAuth token for the Claude Code subprocess path (alternative to a `claude login` credentials file). |
| `CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS` | str | unset | Passed through to the Claude Code CLI to disable its experimental beta headers. |
| `OPENAI_API_KEY` | str | unset | Used for `openai:*` models and for SAGA embeddings + consolidation; without it SAGA falls back to local fastembed. |
| `GH_TOKEN` / `GITHUB_TOKEN` | str | unset | GitHub credentials. `GITHUB_TOKEN` is the process credential: it supports home git push, GitHub-backed tools/pollers, `MIMIR_STATE_REPO`, and factory publication verification against `MIMIR_FACTORY_PUBLISHING_IDENTITY`. `GH_TOKEN` is a child-only alias for `gh` and is never preferred over `GITHUB_TOKEN`; setting them to different values fails dispatch as an ambiguity, and a missing `GITHUB_TOKEN` fails naming that variable. Worklink sets both child aliases to the verified value. |
| `MIMIR_FACTORY_PUBLISHING_IDENTITY` | str | unset | Required canonical GitHub login for factory publication. Must be nonblank without control characters and match the `GITHUB_TOKEN` owner before dispatch. Any legacy `.factory.json` `publishing_identity` key refuses admission even when this variable is valid (remove it via a reviewed repository edit). |
| `FACTORY_PUBLISHING_IDENTITY` | str | unset | Projected by the Worklink daemon from `MIMIR_FACTORY_PUBLISHING_IDENTITY` to the factory child (for example `maintainer-login` locally or `my-agent-bot` in a deployment), where the driver compares it against `gh api /user`. Operators configure `MIMIR_FACTORY_PUBLISHING_IDENTITY` rather than setting a second precedence source. Must never be derived from `gh`, the token, or any command result. |
| `MINIMAX_API_KEY` | str | unset | Enables the Minimax usage poller (with `MIMIR_MINIMAX_USAGE_POLL_CRON`). |

## Tool & skill integration keys

Optional keys that enable specific tools/skills; unset = the tool/skill is off.

| Flag | Type | Default | Description |
|---|---|---|---|
| `TAVILY_API_KEY` | str | unset | Enables the `web_search` tool (Tavily). Unset = `web_search` disabled. |
| `TAVILY_SEARCH_URL` | str | `https://api.tavily.com/search` | Override the Tavily search endpoint (SSRF-checked). |
| `OPENWEATHER_API_KEY` | str | unset | API key for the bundled `weather` skill. |

---

## Build- & scaffold-time variables

These are consumed by the Docker scaffold / build (`start.sh`, Dockerfiles,
`compose.env`). Build arguments do not enable a provider at runtime.

| Flag | Type | Default | Description |
|---|---|---|---|
| `MIMIR_GIT_URL` | str | `https://github.com/SquashMerge/mimir.git` | `start.sh` clone URL for the runtime source (change for forks). |
| `MIMIR_DEFAULT_BRANCH` | str | `main` | Branch `start.sh` clones. |
| `MIMIR_INSTALL_MODE` | `source` \| `pypi` | required (root `Dockerfile`) | Selects source-SHA or hash-verified PyPI wheel assembly in the root `Dockerfile` (omitting it fails the build). |
| `MIMIR_WORKLINK_HOST` | `opencode` \| `claude_code` | `opencode` | Selects the Cultivate Worklink coding host baked into the image. Must agree with `MIMIR_ENABLE_OPENCODE` / `MIMIR_ENABLE_CLAUDE_CODE`: `claude_code` needs `MIMIR_ENABLE_CLAUDE_CODE=1` and `MIMIR_ENABLE_OPENCODE=0`, and `opencode` with `MIMIR_ENABLE_CLAUDE_CODE=1` needs `MIMIR_ENABLE_OPENCODE=1`. Any other mix with Claude Code fails the build. |
| `MIMIR_ENABLE_CLAUDE_CODE` | bool (`0`/`1`) | `0` | Build arg: `1` installs the Claude Code model adapter. The root image also gets the pinned `@anthropic-ai/claude-code` CLI under `/opt/mimir-claude`: with `MIMIR_WORKLINK_HOST=claude_code` together with `claude-code-feature-factory@0.15.1`, and with `MIMIR_ENABLE_OPENCODE=1` (a Claude agent with OpenCode builders) without the Claude factory. A workspace scaffolded with `--worklink-host claude_code` gets the CLI too; in all other scaffolded images it is operator-provided. |
| `MIMIR_ENABLE_OPENCODE` | bool (`0`/`1`) | `0` | Image build arg: `1` installs pinned OpenCode and writes the root-owned installed marker. Runtime activation also requires selected trusted Cultivate; environment variables cannot override the built bit. Private daemon config is generated at service startup, never seeded from agent auth. |
| `MIMIR_EXTRAS` | csv-list | `anthropic,discord,slack,mcp` | pip extras build arg (`mimir-agent[...]`) in the PyPI-mode Dockerfile. |
| `MIMIR_QUOTA_POLL_ENABLED` | bool (`0`/`1`) | unset | Setup-generated compatibility marker for subscription routes. Provider-side polling is not implemented for all routes, so do not treat this marker alone as evidence that quota polling is active. |
| `MIMIR_CULTIVATE_*` | setup env vars | unset | Unattended `mimir cultivate setup` defaults (including `MIMIR_CULTIVATE_BRANCH`, `MIMIR_CULTIVATE_GITHUB_TOKEN`, and `MIMIR_CULTIVATE_OTLP_ENDPOINT` / `MIMIR_CULTIVATE_OTLP_HEADERS` / `MIMIR_CULTIVATE_OTEL_SERVICE_NAME` / `MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT`); see [Set up a Cultivate agent](plugins.md#set-up-a-cultivate-agent). |

### Coding prerequisites

Coding stays disabled by default. Install Cultivate (`mimir-cultivate`) from
PyPI via `mimir cultivate setup` or from the in-repo `plugins/cultivate`
workspace member (`uv sync --all-packages`), then set `MIMIR_PLUGINS=cultivate`
in the supervisor process environment; an unselected or absent provider supplies
no coding tools. For root image builds, select Cultivate at build time with
`--build-arg MIMIR_PLUGIN_SELECTION=cultivate` and
`--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` as described in
[plugins](plugins.md#docker-image-assembly-and-services).
`MIMIR_ENABLE_OPENCODE` is a build argument for the pinned daemon installation, not
a runtime coding switch. Compose reads its project `.env` for build argument
interpolation, not `compose.env`; place runtime `MIMIR_PLUGINS` in the process
environment. Regenerate scaffolds and rebuild images after changing installed
plugins. Selected Cultivate images never bake agent OpenCode config; the daemon
generates its own private config. Core-only generic scaffolds retain their
optional config-baking compatibility flag.

Activation requires both runtime-selected trusted Cultivate and image marker
`/opt/cultivate-docker/opencode-enabled` equal to `1`. Missing/`0` bypasses native
login/workload requirements and reports `daemon_enabled:false`; invalid marker
or an enabled image with a missing binary fails closed. Core/unselected paths
do not import Cultivate or read daemon state. Installed-bit changes require
rebuild and recreation. Bot token/identity/telemetry changes require
`docker compose up -d --force-recreate <actual-agent-service>` using the project's
normal env/interpolation options. Host env-file edits alone are not watched;
Compose restart/s6 restart use the already-effective container environment.
Agent effective values differing from the daemon launch snapshot report
`bot_token_stale` without values, hashes or prefixes.

Before an operator chooses to enable coding, provision all prerequisites:

- Install the pinned OpenCode CLI from
  `mimir_cultivate.worklink.tool_pins` on the runtime `PATH`. Regenerate older
  scaffolds and **rebuild the image** after selecting Cultivate for the image
  (`docker compose build`, then `docker compose up -d`). A restart
  alone cannot install the CLI. Hand-maintained images must supply the same
  prerequisites themselves; a runtime/build mismatch with a missing CLI is
  caught at startup rather than exposing broken tools.
- Provide the executable pinned Git path `/usr/bin/git` (the pin is the path,
  not a Git release version).
- Provision `MIMIR_PR_CHECKOUT_LEASE_ROOT` as an absolute, existing, non-symlink
  directory in the runtime container or host namespace. Set ownership and
  permissions for the actual runtime UID/GID, including mount permissions:
  that user must be able to create and write files there. Startup probes this
  as the runtime user; it does not create the root or repair ownership.
- Place the lease root on the **same filesystem as the repository root** because
  checkout leases use hardlinks. Separate Docker volumes can break that contract
  even when their paths look adjacent. Startup's write probe does not verify
  cross-root hardlink support.
- Configure the target repository and its local root in `repositories.yaml`
  (or the legacy `GITHUB_REPOS` / `MIMIR_FILE_TOOL_ROOTS` projections), plus
  `MIMIR_GITHUB_SELF_LOGIN` matching the authenticated GitHub account and usable
  GitHub credentials. Identity verification retains its intentional degraded
  behavior: an unverified identity hides coding registration, but does not
  excuse missing local coding prerequisites.

Startup reports all missing local prerequisites in one error, including CLI,
pinned Git, and lease-root configuration/writability. Satisfy the entire list
before retrying. Provisioning a lease root grants no general agent write
authority over it or the live source checkout.

With Cultivate selected, trusted heartbeat turns can use the typed Git tools for
checkout, conflict resolution, merge/rebase, revert, commit, and push. Raw shell
policy is unchanged. Authority comes from a fresh GitHub snapshot of an open PR
in a configured repository, authored by `MIMIR_GITHUB_SELF_LOGIN`; model tool
arguments only select a candidate, never its author, refs, SHA, or permissions.
The server pins those fields and refuses incompatible cached scopes or changed
heads with named reasons. Rebased publication uses an exact-head force-with-lease,
not unrestricted force, with the existing protected-ref restrictions intact.

With Cultivate selected, the validated lease root is also derived into file-tool
read scope automatically. Do **not** duplicate it in `MIMIR_FILE_TOOL_ROOTS`.
Existing active-lease authorization and protected-file checks still apply; this
does not add a general writable root. The startup `filesystem_read_scope` event
records the derived lease root and effective non-admin read roots for auditing.

The following code-visible names are explicitly **internal, not operator
environment variables**:

| Name | Classification |
|---|---|
| `MIMIR_HOME_GIT_TRACKING` | Historical internal design-document/implementation label; runtime configuration is `MIMIR_GIT_TRACKING_ENABLED`. |
| `MIMIR_COMPATIBILITY` | Optional model-adapter module attribute inspected with `getattr`; it is not read from the environment. |
| `MIMIR_CONFIG` | Reserved future alias mentioned by the internal SAGA loader; it is not implemented. Use `SAGA_CONFIG`. |
| `MIMIR_SPAWN_DEPTH` | Harness-owned recursion-depth marker set on child processes; it is not an operator setting. |

> `MIMIR_GIT_USER_NAME` / `MIMIR_GIT_USER_EMAIL` appear in scaffold comments as
> committer-identity overrides, but are **not currently wired to an env read** —
> the home-commit identity uses the built-in `mimir` / `noreply@mimir-agent.local`
> default. Track before relying on them.
