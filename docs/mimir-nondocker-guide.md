# Running Mimir Outside Docker

You can run Mimir directly on Linux or macOS without Docker. Because containers pre-install host binaries and fix `MIMIR_HOME` (`/home/mimir/agent` in the root `Dockerfile`, or `/mimir-home` in `mimir scaffold-docker`; see [Docker deployment guide](docker.md)), a host deployment requires setting up Python, system tools, an explicit local home directory, and process supervision yourself.

---

## 1. Install Python, Mimir, and host tools

### Install Mimir from PyPI

Mimir requires **Python 3.11+**. Install the model-provider extra that matches the model you plan to run:

```bash
# Default model (codex-plus:gpt-5.6-luna):
pip install "mimir-agent[codex-plus]"       # add discord,slack,mcp as needed
mimir setup --home ~/mimir-home
mimir run --home ~/mimir-home

# Anthropic API key path (pass --model to match the [anthropic] extra):
pip install "mimir-agent[anthropic]"
mimir setup --home ~/mimir-home --model claude-sonnet-4-6
mimir run --home ~/mimir-home
```

Without `--model`, `mimir setup` writes `MIMIR_MODEL_SPEC=codex-plus:gpt-5.6-luna`, which requires the `[codex-plus]` extra. See the [README Quickstart](../README.md#quickstart) for the full extras table, Claude Max setup, and Anthropic-compatible providers. From a source checkout, run `uv sync --extra dev`.

### Coding (the Cultivate plugin)

**Cultivate (Worklink) bots must run in Docker** — use `mimir cultivate setup` to generate the container deployment (see [Docker deployment guide](docker.md) and [Set up a Cultivate agent](plugins.md#set-up-a-cultivate-agent)). Manual non-Docker Cultivate deployment is unsupported, and native macOS hosts cannot run Worklink because its privilege checks use Linux-only `/proc/self/status`, `prctl` capability dropping, and `setresuid`/`getresuid`.

If you build a custom bare-Linux deployment outside Docker, you must provision everything the Cultivate image provides yourself:

- **OS accounts and groups:** a `mimir` user/group (UID/GID `1001` in the image, with supplementary group `worklink`) and a distinct non-root `worklink` user/group (UID/GID `1002`, shell `/usr/sbin/nologin`, no home directory); `get_identities()` raises if `mimir`, `worklink`, or group `worklink` is missing.
- **Root-run executor service:** `worklink-execd` (`mimir_cultivate.worklink.worker_exec`) listening on `/run/mimir-worklink/socket/worklink-execd.sock`, plus root privilege preparation for the OpenCode daemon supervisor (`daemon_service.exec_worklink()` refuses to run unless UID and EUID are `0`).
- **Privilege drop with zero capabilities:** before executing any worker, the executor must clear supplementary groups, drop real/effective/saved UID and GID to `worklink`, and drop all Linux capability sets (`CapInh`, `CapPrm`, `CapEff`, `CapAmb`, `CapBnd`); `assert_worklink_identity()` verifies this from `/proc/self/status`.
- **Directory ownership:** `/home/mimir` (`0700`), `/var/lib/mimir-worklink` (`root:root 0711`), `/var/lib/mimir-worklink/{checkouts,repo-test-checkouts,opencode-checkouts}` (`root:mimir 0771`), and `/var/lib/mimir-worklink/homes` (`root:worklink 0710`).

To install `mimir-cultivate` locally in a source checkout (for running `mimir cultivate setup` or tests), run `uv sync --all-packages` (a plain `uv sync` removes it). `MIMIR_PLUGINS=cultivate` must be set in the process or container environment, never in `<home>/.env`. If migrating from the retired `MIMIR_CODING_ENABLED` flag, see [Upgrading a coding deployment](plugins.md#upgrading-a-coding-deployment).

### Install host CLI tools

Mimir shells out to several host tools. Missing tools cause autonomous command-not-found errors or slow fallbacks:

| Tool | Requirement | Purpose |
|---|---|---|
| `ripgrep` (`rg`) | Strongly recommended | Backs file search (`grep`). Without `rg`, Mimir falls back to a pure-Python directory walk that can stall the event loop on large trees. |
| `git` | Recommended | Proposal PR workflows (`memory/core/*`, `prompts/*`) and Git-backed skills. |
| `jq` | Recommended | JSON/JSONL parsing in pollers and shell workflows. |
| `poppler-utils` | Optional | PDF text extraction during document ingest. |
| `tesseract-ocr` + `tesseract-ocr-eng` | Optional | OCR for scanned PDFs. |
| Node.js 22+ + `npm` | Source installs only | Building the React web console (`npm run build`). PyPI and Docker installs ship the bundle prebuilt. |
| `@opencode/cli`, `@anthropic-ai/claude-code` | Optional | `@opencode/cli` powers Cultivate's `spawn_open_code` and OpenCode Worklink host. `@anthropic-ai/claude-code` powers the `claude-code:*` model provider (with `mimir-agent[claude-code]`) and Cultivate's `claude_code` host. `codex-plus:*` reads `~/.codex/auth.json` directly and does not need the Codex CLI at runtime. |

```bash
# Debian / Ubuntu
sudo apt-get update && sudo apt-get install -y ripgrep git jq poppler-utils tesseract-ocr tesseract-ocr-eng

# macOS (Homebrew)
brew install ripgrep git jq poppler tesseract
```

---

## 2. Configure a local `MIMIR_HOME`

Always pass `--home` or set `MIMIR_HOME` explicitly:

```bash
export MIMIR_HOME=/absolute/path/to/mimir-home
mimir run
```

- **`mimir run` refuses to start without an explicit home** (`--home` or `MIMIR_HOME`).
- **Keep `MIMIR_HOME` on a local disk.** SAGA uses SQLite WAL mode (`.db-wal`/`.db-shm`), which fails with `disk I/O error` on iCloud Drive, Dropbox, OneDrive, NFS, or SMB mounts.
- **Non-loopback binds require `MIMIR_API_KEY`.** `mimir run` refuses to bind `0.0.0.0` or any non-loopback address unless `MIMIR_API_KEY` is set.

### How `<home>/.env` is loaded

`Config.from_env()` loads `<home>/.env` as defaults; process environment variables always take precedence. Process-only keys (`MIMIR_PLUGINS`, `MIMIR_WEB_DEFAULT_SKIN`, and channel-scope variables) are ignored in `<home>/.env` and must be set in the shell or service environment. See [Configuration reference](configuration.md) for every setting.

### First-run onboarding

On a new home, `mimir setup` creates `memory/core/01-init.md` pointing the agent at its onboarding skill. Send a message on any enabled bridge to start conversational setup; the agent then opens one proposal that adds its persona, communication, and schedule blocks and removes `01-init.md`. Core memory is read-only during a turn, so onboarding repeats until you review and merge that proposal.

---

## 3. Configure embeddings and re-index after changes

If a configured embedding API call fails (missing key or unsupported model), SAGA falls back to the local 384-dimension ONNX model (`BAAI/bge-small-en-v1.5`). Mixing vectors from different models or dimensions causes retrieval errors such as `pack expected 1024 items for packing (got 384)`.

Mimir calls embedding REST APIs directly — no `voyageai` SDK is used. Choose one working setup:

- **Hosted embeddings:** set `OPENAI_API_KEY` (default) or `VOYAGE_API_KEY` and verify access with `mimir verify-cred`. Set `[embedding] model = "..."` in `<MIMIR_HOME>/saga.toml` if your account uses a different model.
- **Fully local embeddings (no API key):** set `[embedding] provider = "onnx"` in `<MIMIR_HOME>/saga.toml`.

### Re-indexing after changing embedding providers or models

Stop `mimir run` first so nothing writes concurrently, then re-embed stored vectors:

```bash
# Export provider credentials in your shell (mimir reindex does not load <home>/.env).
mimir reindex --home "$MIMIR_HOME" --target both          # dry-run preview + cost estimate
mimir reindex --home "$MIMIR_HOME" --target both --apply  # write new embeddings
```

Know the difference between `mimir reindex` and `mimir saga-reembed`:

- **`mimir reindex`** updates SAGA live atoms (`--target atoms`), the `file_search` index (`--target files`), or `--target both`. `--target files` skips rows already matching the active model/dimension and commits per row; `--target atoms` re-embeds **every** live (non-tombstoned) atom in batches without skipping already-current rows, and does not update `sessions` or `triples`. It does not load `<home>/.env`.
- **`mimir saga-reembed`** (see [SAGA recall health and re-embedding](saga.md)) is an offline, resumable dimension repair tool for SAGA. It loads `<home>/.env`, skips rows already matching the target dimension, and repairs stale or `NULL` embeddings across atoms, sessions with summaries, and embedded triples (it does not touch `file_search`).

---

## 4. File-tool access outside the home (`MIMIR_FILE_TOOL_ROOTS`)

By default, Mimir's file tools (`read_file`, `ls`, `glob`, `edit_file`) are confined to `MIMIR_HOME` plus `/tmp` (`rw`). Set `MIMIR_FILE_TOOL_ROOTS` to a comma-separated list of `path[:ro|:rw]` entries (bare `path` defaults to `rw`) to grant access to external directories:

```bash
MIMIR_FILE_TOOL_ROOTS="/workspace/myrepo:rw,/srv/reference:ro"
```

- **Validation:** roots must be existing absolute directories (symlinks are resolved). Invalid entries (`~`, `..`, `/`, `/etc`, or anything overlapping `MIMIR_HOME`) are logged and skipped rather than crashing startup.
- **Denied access:** accessing a path outside all configured roots returns `outside_file_tool_roots` (`"The path is not under any configured file-tool root. Check the path spelling or ask the operator to configure its root."`).
- **Docker:** bind-mount each host directory into the container and point `MIMIR_FILE_TOOL_ROOTS` at the **in-container** path:

```yaml
services:
  mimir:
    environment:
      MIMIR_FILE_TOOL_ROOTS: "/workspace/myrepo:rw,/data/reference:ro"
    volumes:
      - /path/to/myrepo:/workspace/myrepo
      - /path/to/reference:/data/reference:ro
```

Use `:ro` whenever write access is unnecessary (and pair it with a `:ro` Docker bind mount). `MIMIR_FILE_TOOL_ROOTS` scopes file tools only, not `shell_exec`.

---

## 5. Build the React web console (source installs)

PyPI and Docker installs ship the React UI bundle (`mimir/react_app/dist`) prebuilt. From a git clone, build it once from the repository root (`package.json` and `vite.config.ts` live at the root):

```bash
npm ci
npm run build
```

Rebuilding the bundle takes effect immediately without restarting `mimir run`. Expose the web port beyond localhost only with `MIMIR_API_KEY` set; manage per-user keys in **Admin → Users** (see [Web UI authentication](web-ui-auth.md)).

---

## 6. Channel IDs, MCP, and optional skills

- **Channel IDs are platform-prefixed:** use `discord-<id>`, `slack-<id>`, `web-<id>`, `acp-*`, or DM conversation IDs (`dm-discord-<id>`, `dm-slack-<id>`). Passing a bare numeric ID to a poller or `MIMIR_OPERATOR_ALERT_CHANNEL` drops replies with `UnknownChannelError`.
- **MCP servers (optional):** install `pip install 'mimir-agent[mcp]'` and configure `MIMIR_MCP_SERVERS_JSON` or `MIMIR_MCP_SERVERS_PATH`. Ignore the missing-`mcp` startup warning if you do not use MCP.
- **Optional skills and pollers:** only install core optional skills (`gmail-poller`, `social-cli`, `dependency-advisory-watch`, `gepa`) or Cultivate skills after their host CLIs and required environment variables are ready. (`chainlink` is a bundled core skill; Mimir auto-runs `chainlink init` when the `chainlink` binary is present unless `MIMIR_CHAINLINK_AUTOINIT=0`.)

---

## 7. Run as a long-lived host service

Without Docker's `s6-overlay` supervisor, wire these four pieces:

1. **Process supervision:** run `mimir run` under systemd with `Restart=on-failure` and `OnFailure=` alerting (see [systemd deployment](systemd.md)).
2. **Graceful drain:** on `SIGTERM`/`SIGINT`, Mimir drains in-flight turns up to `MIMIR_DRAIN_TIMEOUT_SECONDS` (default `30`). Keep your supervisor stop timeout above that budget (see [Graceful restarts](graceful-restart.md)).
3. **Liveness watchdog:** run `mimir watchdog` as a cron or separate service to monitor `.mimir/liveness.json` and alert via `NTFY_TOPIC` or `MIMIR_WATCHDOG_WEBHOOK_URL` (see [Liveness watchdog](watchdog.md)).
4. **Runaway-turn cap:** `MIMIR_MAX_TURN_ITERATIONS` (default `200`; `0` disables) hard-stops runaway turns.

---

## 8. Quick troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `disk I/O error` on `memory_get` / `memory_query` | `MIMIR_HOME` is on a cloud-synced or network filesystem. Move `MIMIR_HOME` to a local disk and verify with `sqlite3 <home>/.mimir/saga.db "PRAGMA integrity_check;"`. |
| Agent received message but never replied | Check `<home>/logs/events.jsonl` and `logs/turns.jsonl`. No turn means the event was dropped before dispatch; a turn without `send_message_sent` means the model did not emit a send call (see `MIMIR_RESEND_NUDGE_CHANNELS` and `MIMIR_AUTO_DELIVER_FINAL_TEXT_CHANNELS` in [Configuration reference](configuration.md)). |
| `outside_file_tool_roots` on a real file | The path is outside `MIMIR_HOME`, `/tmp`, and `MIMIR_FILE_TOOL_ROOTS`. Add its directory to `MIMIR_FILE_TOOL_ROOTS` (§4). |
| Poller errors in logs | Search `logs/events.jsonl` for `poller_invalid_*` or `*_misconfigured` and verify required CLIs and environment variables. |
