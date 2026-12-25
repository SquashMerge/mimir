# Chat Bridges, MCP Servers, and Optional Skills

This guide covers connecting Discord and Slack chat bridges, configuring stdio MCP servers, and installing Mimir's core optional skills.

---

## 1. Discord bridge

Install the `discord` extra (`pip install "mimir-agent[discord]"`) and set `DISCORD_TOKEN` in `<home>/.env` or `compose.env`.

### Discord Developer Portal setup

1. Create an application and add a **Bot** user.
2. Under **Privileged Gateway Intents**, enable **Message Content Intent** (required to read guild messages).
3. Invite the bot to your server with **View Channels**, **Send Messages**, **Read Message History**, **Add Reactions**, and **Attach Files** permissions.
4. Copy the bot token into `DISCORD_TOKEN`.

### Channel IDs and scoping

- Guild channels and threads use `discord-<channel_id>`; DMs use `dm-discord-<channel_id>`.
- Outbound messages are automatically chunked at Discord's 2,000-character limit; `@everyone` and `@here` mentions are disabled by default.
- Restrict which channels the bot answers by setting channel-scope env vars (`MIMIR_DISCORD_ALLOWED_CHANNELS`, `MIMIR_DISCORD_REQUIRE_MENTION`, or an operator-owned scope file) in the **process environment** — scope keys in `<home>/.env` are ignored (see [Configuration reference](configuration.md#channel-scope-discord-and-slack)).

---

## 2. Slack bridge (Socket Mode)

Install the `slack` extra (`pip install "mimir-agent[slack]"`) and set **both** `SLACK_BOT_TOKEN` (`xoxb-...`) and `SLACK_APP_TOKEN` (`xapp-...`).

### Slack App setup

1. Create a Slack app and enable **Socket Mode** under **Settings → Socket Mode**, generating an App-Level Token (`xapp-...`) with the `connections:write` scope.
2. Under **OAuth & Permissions → Bot Token Scopes**, grant `app_mentions:read`, `channels:history`, `channels:read`, `chat:write`, `files:read`, `files:write`, `im:history`, `im:read`, `im:write`, `mpim:history`, `reactions:read`, `reactions:write`, `users:read`, and `users:read.email` (add `groups:history` and `groups:read` for private channels).
3. Under **Event Subscriptions**, enable events and subscribe to `app_mention`, `message.channels`, `message.im`, `message.mpim`, and `reaction_added` (and `message.groups` for private channels).
4. Install the app to your workspace and copy the Bot User OAuth Token (`xoxb-...`) into `SLACK_BOT_TOKEN` and the App-Level Token (`xapp-...`) into `SLACK_APP_TOKEN`.

### Channel IDs and scoping

- Public and private channels use `slack-<channel_id>` (`C...`); DMs use `dm-slack-<channel_id>` (`D...`).
- Restrict channel admission via process-environment scope keys (`MIMIR_SLACK_ALLOWED_CHANNELS`, `MIMIR_SLACK_REQUIRE_MENTION`, or a scope file; see [Configuration reference](configuration.md#channel-scope-discord-and-slack)).

---

## 3. MCP servers (stdio)

Mimir can connect to external Model Context Protocol (MCP) stdio servers and expose their tools alongside native tools as `mcp_<server>_<tool>` (up to 64 tools per server; full names must be ASCII `[A-Za-z0-9_-]` and at most 64 characters).

### Install and configure

1. Install the optional `mcp` extra:

```bash
pip install "mimir-agent[mcp]"
```

2. Supply server definitions via **either** `MIMIR_MCP_SERVERS_JSON` (inline JSON, wins if both are set) or `MIMIR_MCP_SERVERS_PATH` (path to a JSON file). Mimir accepts three shapes:

**Claude Desktop object shape** (copy-pasteable from `claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "docs": {
      "command": "npx",
      "args": ["-y", "@example/mcp-docs"],
      "env": {
        "API_TOKEN": "Bearer ${DOCS_API_TOKEN}"
      }
    }
  }
}
```

**Bare or wrapped list shape:**

```json
[
  {
    "name": "docs",
    "command": "npx",
    "args": ["-y", "@example/mcp-docs"],
    "env": {
      "API_TOKEN": "${DOCS_API_TOKEN}"
    }
  }
]
```

### Runtime behavior and policy

- **`${VAR}` expansion:** `env` values support `${VAR_NAME}` placeholders anywhere in a string (such as `"Bearer ${TOKEN}"`). Resolved secret values are never included in provenance digests or logs.
- **Fault isolation & timeouts:** each MCP server runs in its own exit stack (a failing server is logged and skipped without blocking startup or other tools). Default timeouts are `30s` initialize, `60s` tool call, and `10s` shutdown.
- **Authorization & Admin UI:** configured MCP servers register resource adapters at startup, run schema/config drift checks (`validate_mcp_policy` / `check_stale_policy_on_startup`), and can be managed (including per-tool `argument_egress` / authorization policies) from **`/app/admin/mcp`** (see [Admin UI](admin-config-ui.md) and [Authorization](authorization.md)).

---

## 4. Core optional skills

Core Mimir ships four opt-in skills under `mimir/optional-skills/` that are not enabled automatically during `mimir setup`. Inspect and install them with `mimir skills`:

```bash
mimir skills list-optional --home ~/mimir-home
mimir skills install <skill-name> --home ~/mimir-home
```

| Optional skill | Purpose | Prerequisites |
|---|---|---|
| `gmail-poller` | Watches a Gmail inbox via `gog` and emits turns for new message IDs (filtered by `MIMIR_GMAIL_QUERY`). | `gog` CLI installed and authenticated (`gog auth login`); accounts configured in `state/pollers/gmail-inbox/config.json` (or `GOG_ACCOUNT`). |
| `social-cli` | Polls Bluesky and X mentions/feeds and proposes posts via rolling `social-outbox` proposal PRs (dispatched only after operator merge). | `social-cli` installed; `ATPROTO_HANDLE` / `ATPROTO_APP_PASSWORD` (Bluesky) and/or `X_API_*` (X); `MIMIR_SOCIAL_OUTBOX_APPROVERS` set. |
| `dependency-advisory-watch` | Scans `uv.lock` and `package-lock.json` with `osv-scanner` and emits structured advisory records. | `osv-scanner` binary on `PATH` (or `OSV_SCANNER` env var); optional `ROOT_DIR`. |
| `gepa` | Evaluator-backed optimization workflow for bounded textual artifacts (prompts, rubrics, tool descriptions) via proposal PRs. | `pip install "mimir-agent[gepa]"` (`requires_extras: [gepa]`). |

After installing or updating optional skills in a Docker deployment, re-run `mimir scaffold-docker` so per-skill `dockerfile.fragment` dependencies and `compose.env` placeholders are updated. Check required extras across all installed skills with `mimir skills required-extras --home ~/mimir-home`.
