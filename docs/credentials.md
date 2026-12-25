# Credentials, Verification, and Rotation

This guide classifies every credential Mimir consumes, explains how to verify credentials with `mimir verify-cred` / `mimir verify-creds`, covers named web keys and OAuth reconciliation, and documents automated single-variable rotation via `mimir rotate`.

Each Mimir deployment rotates its own credentials independently.

## Credential classification

Rotation cost depends on how a consumer reads its credential:

| Type | Consumer behavior | Rotation cost | Recovery from stale value |
|---|---|---|---|
| **A. Subprocess re-spawn** | Re-reads the environment variable on each invocation (CLI subprocess or ephemeral HTTP client) | Low — update `compose.env` and recreate the container | Next invocation succeeds |
| **B. Long-lived bridge client** | Holds an open WebSocket/HTTP session authenticated at startup | Higher — reconnect window causes 5–30s of missed inbound events | Recreate forces reconnect |
| **C. OAuth refresh flow** | Holds a refresh token and rotates short-lived access tokens automatically | Run the provider's login flow instead of swapping an env var | Re-authenticate via login flow |
| **D. Static API key** | Read by Mimir in-process at startup or per call | Low — same as Type A | Next call succeeds |

For Types A, B, and D in Docker Compose deployments, always **recreate** the container after editing `compose.env`:

```bash
docker compose up -d --force-recreate
```

`docker compose restart` does **not** reload `env_file` changes; container recreation is required.

---

## Credential inventory

Automated subprocess probes run in a minimal, secret-free child environment (see [Probe execution policy](#probe-execution-policy)). CLI commands listed below that are not registered probes are manual operator checks.

### Type A — Subprocess re-spawn

| Env var(s) | Consumer | Upstream rotation | Verification |
|---|---|---|---|
| `GITHUB_TOKEN` | Git push to home repo, GitHub skills/tools, Worklink | GitHub PAT settings or `gh auth refresh` | `mimir verify-cred GITHUB_TOKEN` (core checks token presence/format; with `MIMIR_PLUGINS=cultivate`, runs a live in-process GitHub `/user` check) |
| `ACLI_TOKEN` (+ `ACLI_EMAIL`, `ACLI_SITE`) | Atlassian Jira CLI (`acli`) | Atlassian API token settings | Manual: `acli auth status` |
| `GOG_KEYRING_PASSWORD` | `gog` keyring decryption | Operator-set (rotates with keyring) | Manual: `gog list` succeeds without prompting |
| `OPENWEATHER_API_KEY` | Bundled `weather` skill | OpenWeather API keys console | Manual: `curl -fsSL "...?appid=$OPENWEATHER_API_KEY"` returns HTTP 200 |
| `OP_SERVICE_ACCOUNT_TOKEN` | 1Password CLI (`op`) | 1Password Service Accounts | Manual: `op whoami` |
| `NTFY_TOPIC` | Watchdog and alert notifications | Choose a new topic name (ntfy.sh has no revoke API) | Send a test message and confirm delivery |

### Type B — Long-lived bridge clients

| Env var(s) | Consumer | Upstream rotation | Verification |
|---|---|---|---|
| `DISCORD_TOKEN` | Discord bridge (`discord.py`) | Discord Developer Portal → Bot → Reset Token | After recreate, confirm `bridge_ready` in `logs/events.jsonl`; a bad token logs `discord_bridge_login_failure` |
| `SLACK_BOT_TOKEN` + `SLACK_APP_TOKEN` | Slack Socket Mode bridge (`slack-bolt`) | Slack App settings → OAuth & Permissions / Socket Mode | After recreate, send the bot a message: Slack logs no success event. A bad token logs `slack_bridge_auth_failure`, a missing scope `slack_bridge_scope_failure` |

Schedule Type B rotations during low-traffic windows because inbound messages can be missed while the bridge reconnects.

### Type C — OAuth refresh flows

| Storage / env var | Consumer | Upstream rotation | Verification |
|---|---|---|---|
| `$MIMIR_HOME/.claude/.credentials.json` (or `MIMIR_CLAUDE_OAUTH_CREDENTIALS`; falls back to `$HOME/.claude/.credentials.json` if `MIMIR_HOME` is unset) | Claude Max OAuth subprocess and usage poller | `claude login` (or `claude setup-token`) | Confirm `claude -p 'ping'` succeeds and check `oauth_usage_ok` in `logs/events.jsonl` (a failed poll logs `oauth_usage_failed`) |
| `gog` keyring (Gmail / Google Workspace) | `gmail-poller` and `gog` CLI | `gog auth login <account>` | Manual: `gog gmail search 'newer_than:1h' --max 1 --account <account>` |
| `/var/lib/mimir-worklink/daemon/data/opencode/opencode.db` | Cultivate Worklink OpenCode 2 daemon (`openai` / `chatgpt-browser` OAuth; also accepts `chatgpt-headless`) | Seeded from the agent's `~/.codex/auth.json` (`$CODEX_HOME/auth.json` if set) via `codex login --device-auth` | Controller reconciles via authenticated `/api/credential` (equivalent to pinned 2.5.1 `auth export`/`import`); sanitized local health inspects the DB read-only as `worklink`. `locally_unexpired` and `refreshable_unverified` permit workloads but do not prove revocation or subscription status. |

**Anchor OAuth storage on persistent mounts.** Keep OAuth files inside the bind-mounted `MIMIR_HOME` (which Mimir's `_oauth_credentials_path()` does by default for `$MIMIR_HOME/.claude/.credentials.json`); otherwise container rebuilds wipe refresh tokens. For `claude-code:*` inference, a CLI-managed `claude login` (including macOS Keychain) works when `claude -p 'ping'` succeeds, though quota polling still requires a readable `.credentials.json` file.

#### Cultivate Claude Code OAuth route

Cultivate's `claude-code:*` subscription route is separate from the OpenCode daemon flow below. Supply an OAuth token from `claude setup-token` via `--claude-token-file PATH` (mode `0600`), `--claude-token-stdin`, or the hidden setup prompt. Setup stores it only as `CLAUDE_CODE_OAUTH_TOKEN` in private `compose.env` (never in YAML, manifests, build args, or logs) and strips stale `ANTHROPIC_API_KEY`. Stored Claude login files, API keys, and OpenCode auth are never used as fallbacks.

Claude leaves and coding spawns receive `CLAUDE_CODE_OAUTH_TOKEN` explicitly and refuse `GH_TOKEN`, `GITHUB_TOKEN`, and `FACTORY_PUBLISHING_IDENTITY` even if listed in `pass_env`. Factory epics admit the OAuth token plus the explicit publishing token and identity, preserving alias and conflict checks. Private worker `HOME` projections exclude host login state, **but launch-time env filtering is not a same-UID secret boundary**: Claude leaves, spawns, and factory epics share `worklink_uid` and the PID namespace without `PR_SET_DUMPABLE=0`. Arbitrary leaf or test code can read a concurrent factory's `/proc/<pid>/environ`, including its publishing token and identity, and its `CLAUDE_CONFIG_DIR`. Leaves also receive the subscription OAuth token directly and can read and exfiltrate it: `network_isolated=False` means that network exfiltration is not prevented. Do not run mutually untrusted workloads together, and do not treat the narrower environment of an epic as protection from another worker. Rotating a saved token requires updating `compose.env` and recreating the container. Changing who runs the builders requires a fresh deployment. An agent with OpenCode builders can switch between Codex and Claude, and setup removes the token when the agent leaves Claude (see [Move an existing agent to or from Claude](plugins.md#move-an-existing-agent-to-or-from-claude)).

#### Cultivate OpenCode 2 daemon credential reconciliation

The controller (`mimir` UID) reconciles Codex OAuth credentials at startup, before leaf builds and factory epic launches, and on `MIMIR_WORKLINK_CODEX_RECONCILE_CRON` (default `*/15 * * * *`):

- **Conflict resolution:** for the same account, newest access-token JWT expiry wins when migrating legacy credentials. Newer daemon tokens update only the agent's access/refresh/account fields and `last_refresh`, preserving `id_token`, `oauth_provenance`, `login_owner_id`, and unknown keys.
- **Different account:** after `codex login` changes the agent to another ChatGPT account, automatic reconciliation refuses and reports `agent_opencode_account_mismatch`. Run `mimir worklink codex-reconcile --adopt-agent-account` as the `mimir` controller in that deployment. It lists account fingerprints and active status only, then removes the differing active credential and seeds the agent's login through the credential API.
- **No-refresh sentinel:** all daemon imports write `expires: 0` (OpenCode 2.5.1's no-refresh sentinel, reverified in `tests/fixtures/worklink/opencode_2_5_1/PROVENANCE.md`). Equal expiries normalize legacy positive-expiry entries; unchanged normalized bundles skip disk writes.
- **Locking and coordinated refresh:** reads, atomic mode-`0600` write-backs, and daemon propagation hold the same exclusive `auth.json.lock` flock as `codex-plus` and re-read after locking. Only `codex-plus` performs refresh HTTP requests. When the access JWT expires within 20 minutes, the controller releases its flock, calls the coordinated refresh API (which acquires the lock itself and adopts any intervening rotation), then reacquires and propagates the refreshed bundle. Keep `MIMIR_WORKLINK_CODEX_RECONCILE_CRON` below the 20-minute margin. No exported payload is logged or written to temporary files.
- **Security boundary:** the daemon API password has a controller-only mode-`0600` copy at `/run/mimir-worklink/agent/api.json` inside a `mimir`-owned `0700` directory and never appears in argv. Preserve the `worklink-daemon` volume across container recreation. Daemon directories are `worklink`-owned `0700` and sensitive files `0600`. Because OpenCode builds run under the same `worklink` UID, builds **can read** the daemon API password, native Codex login, and bot publishing token (including leaves and spawns) — this is not a same-UID secret boundary. Other agent secrets, `compose.env`, `MIMIR_HOME`, `/home/mimir`, the agent Codex file, and OTLP headers remain `mimir`-private.
- **Rotation safety:** the no-refresh sentinel prevents simultaneous rotations by the agent and daemon. Local health checks the real JWT expiry for sentinel credentials and refuses expired tokens (`0` does not mean infinite validity). Do not share one deployment's login with another deployment.
- **Forge tokens:** the daemon projects equal `GH_TOKEN`/`GITHUB_TOKEN` aliases and optional `FACTORY_PUBLISHING_IDENTITY` from `MIMIR_FACTORY_PUBLISHING_IDENTITY` (conflicting non-empty tokens fail startup). Apply rotated tokens with `docker compose up -d --force-recreate <service>`.

### Type D — Static API keys

| Env var | Consumer | Upstream rotation | Verification |
|---|---|---|---|
| `ANTHROPIC_API_KEY` | `anthropic:*` models | Anthropic Console → API Keys | `mimir verify-cred ANTHROPIC_API_KEY` (format check: `sk-ant-`, len >= 20) + live turn test |
| `MINIMAX_API_KEY`, `OPENROUTER_API_KEY` | Anthropic-compatible gateways | Provider console | Live turn test |
| `VOYAGE_API_KEY` | Voyage AI embeddings (`saga.toml`) | Voyage AI dashboard | `mimir verify-cred VOYAGE_API_KEY` (format check: `pa-`, len >= 20) |
| `OPENAI_API_KEY` | `openai:*` models and OpenAI embeddings | OpenAI platform API keys | `mimir verify-cred OPENAI_API_KEY` (format check: `sk-`, rejects `sk-ant-`, len >= 20) |
| `TAVILY_API_KEY` | `web_search` tool | Tavily dashboard | `mimir verify-cred TAVILY_API_KEY` (format check: `tvly-`, len >= 20) |
| `MIMIR_API_KEY` | Mimir HTTP server auth gate | `mimir regenerate-api-key` or operator-chosen | `mimir verify-cred MIMIR_API_KEY` (format check: len >= 16) or authenticated `GET /api/v1/whoami` |
| `X_API_KEY`, `X_API_SECRET`, `X_ACCESS_TOKEN`, `X_ACCESS_TOKEN_SECRET` | `social-cli` X provider (OAuth 1.0a) | X Developer Portal | Manual: `social-cli whoami -p x` (rotate all four together; partial updates break signing) |
| `ATPROTO_APP_PASSWORD` (alias `BSKY_APP_PASSWORD`) | `social-cli` Bluesky provider | Bluesky → Settings → App passwords | `mimir verify-cred` (when `social-cli` is installed) or `social-cli whoami -p bsky` |

---

## Named web keys

Unlike the shared `MIMIR_API_KEY` transport key, named web keys authenticate a specific canonical identity. One identity can hold multiple labeled keys:

```sh
mimir identities issue-key --home /absolute/server/mimir-home CANONICAL --label CLIENT_NAME
```

- **Additive by default:** issuing a key does not revoke existing keys or change existing roles. New identities default to `user`; pass `--admin` only when granting admin access (required for ACP).
- **One-time display:** the server stores only the key hash and prints the raw key once. Never place raw keys in argv, environment variables, editor configs, or version control.
- **ACP client enrollment:** run `mimir acp credential add PROFILE` or `mimir acp credential replace PROFILE` in a controlling terminal (prompts without echo; does not read stdin pipes). Replacing a local keychain entry does not revoke the old server key (see [ACP profiles and credentials](acp.md#profiles-and-credentials)).
- **Single-client rotation:** issue a new labeled key, update the client, reconnect to verify, then revoke only the old label:

```sh
mimir identities revoke-key --home /absolute/server/mimir-home CANONICAL --label OLD_CLIENT_NAME
```

Omitting `--label` revokes all keys for that identity while keeping its roles. `issue-key --rotate-only` immediately invalidates every prior key and issues one replacement; coordinate that outage across all affected clients. List labels without key material via `mimir identities list --home /absolute/server/mimir-home`.

---

## Manual rotation checklists

- **Types A and D:** snapshot `compose.env` (`cp compose.env compose.env.bak.$(date +%s)`), atomically write the updated value (tmp file + `fsync` + `rename`), run `docker compose up -d --force-recreate`, and verify with `mimir verify-cred <NAME>`. On failure, restore the backup and recreate again.
- **Type B (bridges):** follow the Type A/D flow during a low-traffic window, then check the bridge as described in its row above.
- **Type C (OAuth):** run the provider's interactive login flow and confirm the refreshed token landed on the bind-mounted home path. No container recreate is needed when storage is anchored on `MIMIR_HOME`.
- **Multi-var bundles (X OAuth 1.0a):** update all four `X_*` variables in `compose.env` before running `docker compose up -d --force-recreate`, then verify with `docker exec <service> social-cli whoami -p x`.

### Common rotation pitfalls

- Running `docker compose restart` instead of `docker compose up -d --force-recreate` leaves the old `compose.env` values active in the container.
- A GitHub token missing `repo` scope returns HTTP `404` (not `403`) on private repositories.
- Putting `MIMIR_CLAUDE_OAUTH_CREDENTIALS` outside the bind-mounted `MIMIR_HOME` loses refresh tokens on container rebuild.
- Git's `store` credential helper erases entries from `.git-credentials` on auth failure.

---

## Credential probe registry

`mimir verify-cred <NAME>` and `mimir verify-creds [--type A|B|C|D]` build their registry strictly from installed package code — never from writable `<home>/skills/` files:

1. **Core manifest:** `mimir/credentials.yaml` registers core model, HTTP, embedding, web-search, bridge, and GitHub presence/format checks.
2. **Packaged optional skills:** directories under `<home>/skills/<skill>` or `<home>/.mimir_builtin_skills/<skill>` act only as selection signals; their `credentials.yaml` and probe scripts are loaded exclusively from the installed `mimir/optional-skills/<skill>/` directory.
3. **Selected plugins:** trusted plugins can register in-process probes via `registrar.register_credential_probe(...)` (for example, Cultivate overrides the core `GITHUB_TOKEN` format probe with a live GitHub `/user` API check when `MIMIR_PLUGINS=cultivate` is set).

### Probe kinds

- **`subprocess`** — runs `cmd` (short-circuits to `unavailable` if `binary` is missing); exit `0` passes. Declared `env_vars` are checked for presence in the parent only and are not forwarded to the child.
- **`format`** — validates presence plus optional `prefix`, `disallowed_prefix`, `min_len`, `length`, and `charset` (`hex`). Format checks do not prove live authentication.
- **`all_env_set`** — requires every variable in `env_vars` to be non-empty.
- **`python`** — runs a packaged callable `(ok: bool, detail: str)` located strictly inside the packaged manifest directory (path traversal and symlink escapes are rejected).
- **`not_implemented`** — reports the credential type and is skipped by `mimir rotate` verification.

### Probe execution policy

Subprocess probes execute inside `mimir.cred_verify.shell_gate_environment()`, which provisions a temporary mode-`0700` `HOME` and XDG directories with a fixed minimal environment (`USER`, `LOGNAME`, `SHELL`, `PATH`, `LANG`, `LC_ALL`, `HOME`, `XDG_*`). No parent credentials or auth variables are forwarded, even those listed in `env_vars`.

Python probes run in-process with access to the Mimir environment (package path confinement is not a Python sandbox). When Cultivate is enabled, `mimir verify-cred GITHUB_TOKEN` runs a fixed-endpoint (`https://api.github.com/user`) in-process check without inheriting proxy or `.netrc` settings; it confirms token validity and login identity, not per-repository push permissions.

---

## Automated rotation with `mimir rotate`

Run `mimir rotate` from the deployment directory containing `compose.env` and `compose.yml` (or pass `--deployment-dir`):

```bash
mimir rotate --env GITHUB_TOKEN                    # reads value from stdin (hidden if TTY)
mimir rotate --env GITHUB_TOKEN --from-file new.txt
mimir rotate --env GITHUB_TOKEN --service agent    # required when compose has multiple services
mimir rotate --env GITHUB_TOKEN --no-recreate      # update compose.env only; skip Docker + verify
```

### Execution sequence

1. **Resolve files and service:** locates `compose.env` and `compose.yml` / `compose.yaml` / `docker-compose.yml` / `docker-compose.yaml`; auto-detects the service if only one is defined.
2. **Match registry entry:** finds the owning credential and probe kind (unregistered env vars still rotate and audit, skipping post-rotation verification).
3. **Prune and snapshot:** retains the newest 10 backups and creates a unique snapshot `compose.env.bak.<timestamp_ns>.<random>` before modifying `compose.env`.
4. **Atomic replace:** writes the updated line to a sibling temp file, `fsync`s, and renames over `compose.env`, preserving all comments, ordering, and other lines.
5. **Audit start:** appends `credential_rotation_started` to `./rotations.jsonl` (enforced mode `0600`) with a random UUID `rotation_id` — no secret values, hashes, or prefixes are logged.
6. **Recreate container:** runs `docker compose up -d --force-recreate <service>` (skipped if `--no-recreate`).
7. **Wait for running (`wait_for_running`):** polls `docker compose ps --format json` up to 60 seconds until `State=running`.
8. **Verify in container:** runs `docker compose exec -T <service> mimir verify-cred <cred-name>` (skipped if the probe kind is `not_implemented` or the env var is unregistered).
9. **Complete or roll back:** on success, appends `credential_rotation_completed` with `rotation_id`, `duration_s`, and `verify`. On failure at `recreate`, `wait_for_running`, or `verify`, restores `compose.env` from the backup, recreates the container back to the prior state, appends `credential_rotation_failed` with `rolled_back: true`, and exits non-zero.

### Audit log format (`rotations.jsonl`)

```jsonl
{"timestamp": "2026-12-19T12:00:00+00:00", "type": "credential_rotation_started", "env": "GITHUB_TOKEN", "cred": "GITHUB_TOKEN", "cred_type": "A", "rotation_id": "a1b2c3d4e5f6...", "backup": "compose.env.bak.1797681600000000000.abcd1234", "service": "agent"}
{"timestamp": "2026-12-19T12:00:18+00:00", "type": "credential_rotation_completed", "env": "GITHUB_TOKEN", "rotation_id": "a1b2c3d4e5f6...", "duration_s": 18.4, "verify": "GitHub authenticated as my-agent-bot"}
{"timestamp": "2026-12-19T12:05:12+00:00", "type": "credential_rotation_failed", "env": "GITHUB_TOKEN", "rotation_id": "f6e5d4c3b2a1...", "stage": "verify", "detail": "...", "rolled_back": true}
```

### Current limitations of `mimir rotate`

- Rotates one environment variable per invocation (rotate multi-variable bundles such as X OAuth 1.0a manually).
- Does not pause event dispatch before recreating (rely on graceful drain or rotate Type B bridges during low traffic).
- Credentials whose registry probe is `not_implemented` (Type B bridges and `CLAUDE_OAUTH`) skip post-rotation verification.
