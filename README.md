# Mimir

[![PyPI](https://img.shields.io/pypi/v/mimir-agent.svg)](https://pypi.org/project/mimir-agent/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A memory-centric agent harness built on [deepagents](https://github.com/langchain-ai/deepagents) (LangGraph). Install with `pip install mimir-agent`.

Mimir wraps an LLM agent loop with everything a long-running agent needs to operate across channels and sessions: persistent memory (the in-process `mimir.saga` backend), on-demand skills, cron-backed autonomous ticks, message bridges (Discord, Slack, web chat, and benchmark stdout), and a homeostat layer that regulates cost and quota usage.

Core Mimir ships without repository coding tools. Autonomous code-building workflows (Worklink and the feature factory) live in the optional [Cultivate plugin](./docs/plugins.md#set-up-a-cultivate-agent) (`mimir-cultivate`).

The name comes from Norse myth — Mímir, the keeper of memory and counsel.

## What Mimir provides

- **Persistent memory (SAGA).** Every turn is recorded and consolidated into structured atoms with embedding and triple representations. Relevant context is retrieved automatically at the start of each turn.
- **On-demand skills.** Skills are Markdown files an agent loads when needed to follow multi-step workflows, decision frameworks, and failure-mode checklists.
- **Scheduled work with quota regulation.** A cron-backed scheduler runs recurring ticks (`heartbeat`, `reflect`, and custom jobs), while the homeostat suppresses ticks when your plan window saturates or cost limits trip (see [FEEDBACK-LOOPS.md](./FEEDBACK-LOOPS.md)).
- **Multi-channel bridges with unified identity.** Connect Discord, Slack, web chat, and benchmark stdout under one identity map (`state/identities.yaml`). Social posting (such as Bluesky) is handled by the optional `social-cli` skill rather than a bridge.
- **Reflection and proposal PRs.** Weekly reflection audits behavior and memory structure, opening reviewable [proposal PRs](./docs/proposals.md) for protected core-memory and prompt changes.
- **Predictions and calibration.** The agent logs structured predictions about future outcomes; weekly review compares predictions against observed results.

## Quickstart

Requires **Python 3.11+**. Mimir also invokes a few host CLI tools — install at least **`ripgrep`** (backs the file-search tool), `git`, and `jq`, plus `poppler-utils` and `tesseract-ocr` if you ingest PDFs. Docker images bundle these tools; for host installs, see [Non-Docker deployment guide](./docs/mimir-nondocker-guide.md).

### Install from PyPI

```bash
# Install the adapter for your model (codex-plus is the default)
pip install "mimir-agent[codex-plus]"

# Initialize an agent home (creates directories, seeds skills, generates MIMIR_API_KEY)
# Without --model, setup writes MIMIR_MODEL_SPEC=codex-plus:gpt-5.6-luna.
mimir setup --home ~/mimir-home

# Configure model authentication — pick one:
#   Codex subscription (default): `codex login` (or `codex login --device-auth` on headless hosts)
#   Anthropic API key:            install [anthropic], run `mimir setup --home ~/mimir-home --model claude-sonnet-4-6`,
#                                 and set ANTHROPIC_API_KEY in ~/mimir-home/.env
#   Anthropic Max plan:           install [claude-code] + Claude Code CLI (see below)
#   Gateway:                      set ANTHROPIC_BASE_URL and ANTHROPIC_AUTH_TOKEN in ~/mimir-home/.env
#   Anthropic-compat providers:   see "Model providers" below

# Optional (recommended for SAGA embeddings): set OPENAI_API_KEY in ~/mimir-home/.env

mimir run --home ~/mimir-home
```

Combine optional extras in one install command, such as `pip install "mimir-agent[anthropic,discord,slack,mcp]"`:

| Extra | Purpose |
|---|---|
| `anthropic`, `claude-code`, `openai`, `codex-plus` | Model adapters (`claude-code` = Claude Max OAuth subprocess; `codex-plus` = ChatGPT Plus/Pro Codex OAuth gateway) |
| `discord`, `slack` | Chat bridge runtimes |
| `mcp` | Model Context Protocol client |
| `otel` | OpenTelemetry OTLP/HTTP tracing exporter |
| `local-embeddings` | `sentence-transformers`, `transformers`, and `torch` for local neural embeddings |
| `gepa` | Reflective prompt optimizer for the optional `gepa` skill |

For **Claude Max** (subprocess via Claude Code), install the `claude-code` extra (`langchain-claude-code-mimir>=0.1.7,<0.2`) and the Claude Code CLI:

```bash
pip install "mimir-agent[claude-code]"
npm install -g @anthropic-ai/claude-code
claude setup-token   # or: claude login
claude --version && claude -p 'ping'
```

Never paste Claude tokens or `~/.claude` files into chat, logs, or issue trackers.

### Install from source

```bash
git clone https://github.com/SquashMerge/mimir.git
cd mimir
uv sync --extra dev
# Add --extra claude-code if using the Claude Code subprocess provider

uv run mimir setup --home ~/mimir-home
uv run mimir run --home ~/mimir-home
```

### Optional Cultivate coding plugin

Cultivate (`mimir-cultivate`) publishes to PyPI at matching versions alongside `mimir-agent`. **Cultivate (Worklink) bots must run in Docker** — run `mimir cultivate setup` (or `uv sync --all-packages` followed by `uv run --all-packages mimir cultivate setup` from a source checkout) on your workstation to generate the container deployment.

Worklink enforces Linux privilege separation between separate `mimir` and `worklink` accounts via a root-run `worklink-execd` service, Linux capability dropping, and `/proc/self/status` checks. Running Cultivate outside Docker is unsupported (and not possible on macOS); any bare-Linux setup requires provisioning the accounts, directory ownership, root executor service, and UID/GID/capability drop yourself.

The setup command runs without `MIMIR_PLUGINS` set and configures the generated container to pass `MIMIR_PLUGINS=cultivate` in its process environment (`MIMIR_PLUGINS` is ignored in `<home>/.env`). See [Set up a Cultivate agent](./docs/plugins.md#set-up-a-cultivate-agent).

### Default schedules and first-run onboarding

`mimir setup` activates five recurring LLM ticks in `scheduler.yaml` (`heartbeat`, `reflect`, `memory-hygiene`, `issues-audit`, and `commitments-review`), plus about a dozen built-in maintenance jobs — including nightly SAGA consolidation (default `0 4 * * *`) and weekly introspection reports (see [Configuration reference](./docs/configuration.md)). The homeostat suppresses LLM ticks when your plan window saturates or cost limits trip.

On a brand-new home, `mimir setup` seeds an `init` block (`memory/core/01-init.md`) pointing the agent at its **onboarding** skill. Message the agent on any enabled bridge to run conversational onboarding; because `memory/core/` is read-only mid-turn, the agent does not delete the `init` block directly — it proposes its persona, communication, and schedule blocks alongside removing `memory/core/01-init.md` in a single proposal PR. Review and merge that proposal to apply the new blocks and stop onboarding from re-triggering.

### Where to go next

- **Full documentation index:** [docs/index.md](./docs/index.md) (organized by role and topic); all guides are in [docs/](./docs/).
- **Environment variables and YAML:** [docs/configuration.md](./docs/configuration.md) (and `.env.example` as a starter).
- **Authorization and security:** [docs/authorization.md](./docs/authorization.md) covers identity roles, requester-resource authorization, trusted services, information-flow control (IFC), and the shadow-first enablement runbook. Authorization enforcement is off by default and supported by every model provider. On `claude-code:` Claude Code only asks the model: Mimir runs every tool call itself, behind the same checks as on the other providers.
- **Autonomous code builds (Cultivate):** [docs/code-building-pipeline.md](./docs/code-building-pipeline.md) and [docs/agent-dev-loop.md](./docs/agent-dev-loop.md).

## Web UI

Once running, Mimir serves a React web UI at `http://localhost:8080/app` (configured by `MIMIR_WEB_PORT`, default `8080`); the root URL redirects there. On first visit, enter your web key to sign in with a session cookie. The default skin is `neon-terminal`, with `default-retro` and `cosmic-nebula` also built in.

- **`/app/chat` — chat.** Send web-chat messages and watch streamed replies.
- **`/app/turns` — turn viewer.** Live feed of inbound triggers, tool calls, and agent replies — the best place to watch or debug a turn.

Admin views (require an admin key):

- **`/app/ops` & `/app/usage` — operations & usage.** Health, token and cost rates, plan-window headroom, scheduled ticks, recent errors, and pending updates.
- **`/app/chainlink` & `/app/scheduler` — tasks & schedules.** Chainlink task board, cron jobs, and pollers.
- **`/app/saga`, `/app/memory` & `/app/wiki` — memory & state.** SAGA atoms, `memory/` and `state/` files, and wiki link health.
- **`/app/admin` — admin.** Config inspection (`/app/admin`), user keys and pairing (`/app/admin/users`), and MCP servers (`/app/admin/mcp`).

All API endpoints require authentication (session cookie or `X-API-Key`), and operational, memory, and admin endpoints require an admin role. `mimir run` refuses to bind a non-loopback host unless `MIMIR_API_KEY` is set. Legacy HTML routes (`/turns`, `/ops`, `/saga`, `/state`) remain available for compatibility. See [Web UI authentication](./docs/web-ui-auth.md) for session, key, and CSRF details.

## File-tool access outside the home

By default, Mimir's file tools (`read_file`, `ls`, `glob`, `edit_file`) are confined to `MIMIR_HOME` plus `/tmp` (`rw`). To grant access to external directories such as a local repository, set `MIMIR_FILE_TOOL_ROOTS` to a comma-separated list of `path[:ro|:rw]` entries (bare `path` defaults to `rw`):

```bash
MIMIR_FILE_TOOL_ROOTS="/workspace/myrepo:rw,/srv/reference:ro"
```

Roots must be existing absolute directories; `~`, `..`, `/`, `/etc`, and paths overlapping `MIMIR_HOME` are rejected. Access to a path outside all configured roots returns an explicit denial error. In Docker, bind-mount each host directory and point `MIMIR_FILE_TOOL_ROOTS` at the in-container path. See [Non-Docker deployment guide §4](./docs/mimir-nondocker-guide.md#4-file-tool-access-outside-the-home-mimir_file_tool_roots).

## Model providers

`MIMIR_MODEL_SPEC` selects the provider and model:

- `codex-plus:<model>` — ChatGPT Plus/Pro Codex subscription via the OAuth-backed gateway. Default: `codex-plus:gpt-5.6-luna`.
- `claude-code:<model>` — Claude Max OAuth subprocess via the Claude Code CLI.
- `anthropic:<model>` — Direct Anthropic API (pay-per-token) or Anthropic-compatible gateway.
- `openai:<model>` — Direct OpenAI API.

Providers that expose an **Anthropic-compatible endpoint** (such as Minimax or Moonshot Kimi) use the `anthropic:` prefix with `ANTHROPIC_BASE_URL`:

```bash
# Minimax via Anthropic-compatible API
ANTHROPIC_API_KEY=<minimax-key>
ANTHROPIC_BASE_URL=https://api.minimax.io/anthropic
MIMIR_MODEL_SPEC=anthropic:MiniMax-M2.7
```

```bash
# Moonshot Kimi via Anthropic-compatible API
ANTHROPIC_API_KEY=<moonshot-key>
ANTHROPIC_BASE_URL=https://api.moonshot.ai/anthropic
MIMIR_MODEL_SPEC=anthropic:kimi-k2-0905-preview
```

Prefer Anthropic-compatible endpoints over OpenAI-compatible ones when both exist so reasoning arrives as structured `thinking` content blocks instead of inline `<think>` tags. Because overriding `ANTHROPIC_BASE_URL` affects every Anthropic consumer in the same process, configure `[llm]` in `saga.toml` to match (see [`benchmarks/saga/saga.example.toml`](./benchmarks/saga/saga.example.toml)).

## Memory diagnostics

`mimir memory doctor` runs a read-only health check across Mimir's memory surfaces (core, channel, and issue memory, `learnings-pending.md`, `learnings-inbox/`, indexes, SAGA substrate, and `state/wiki/`):

```bash
mimir memory doctor --home ~/mimir-home
mimir memory doctor --home ~/mimir-home --json
```

It reports `ok`, `warning`, or `error`, exits nonzero only on `error`, and never modifies files. See [Memory doctor](./docs/memory-doctor.md).

## Scheduler timezone

Cron expressions default to UTC (`0 8 * * *` means 08:00 UTC). Set `MIMIR_SCHEDULER_TZ` to an IANA timezone name to evaluate schedules in local wall-clock time (DST-aware via system tzdata):

```bash
MIMIR_SCHEDULER_TZ=America/New_York
```

This applies to `scheduler.yaml` ticks, built-in maintenance crons, and skill pollers (`skills/*/pollers.json`). Invalid timezone names fall back to UTC with a logged warning.

## Repository layout

```text
mimir/                              # Core agent harness (published as mimir-agent)
mimir/saga/                         # In-process SAGA memory backend
plugins/cultivate/                  # Optional Cultivate coding plugin (published as mimir-cultivate)
frontend/                           # React web UI source (builds to mimir/react_app/dist)
benchmarks/longmemeval_via_mimir/   # LongMemEval integration benchmarks
benchmarks/saga/                    # Separate workspace bench shell (not runtime SAGA)
tests/                              # Pytest suite
docs/                               # User and operator documentation (docs/internal/ holds design notes)
SPEC.md                             # Architectural design specification
FEEDBACK-LOOPS.md                   # Viable System Model feedback-loop map
```

## Development

### Python tests

Install the contributor toolchain with `uv sync --extra dev` (add `--extra claude-code` if working on the Claude Code adapter, or `--all-packages` to include Cultivate).

```bash
# Focused test run (fast, serial)
uv run env PYTEST_ADDOPTS='' pytest -o addopts='' -q tests/test_doc_seed.py

# Full local suite (uses heavy-run serialization when configured)
sh scripts/heavy_run.sh uv run pytest -q
sh scripts/heavy_run.sh uv run pytest -q --ignore=tests/test_bench_via_mimir.py
```

### React frontend

The React app lives under `frontend/` and builds into `mimir/react_app/dist`. PyPI and Docker installs ship the bundle prebuilt; source checkouts must build it once before opening `/app`:

```bash
npm ci
npm run dev      # Vite dev server
npm run build    # Production bundle into mimir/react_app/dist
npm test         # Vitest unit tests
```

For LongMemEval benchmarks, see `benchmarks/longmemeval_via_mimir/README.md`.

## Reading order

1. **[docs/index.md](./docs/index.md)** — full documentation index and role-based reading paths
2. **[docs/configuration.md](./docs/configuration.md)** — environment variables and YAML reference
3. **[docs/authorization.md](./docs/authorization.md)** — authorization, trusted services, IFC, and enablement
4. **[docs/credentials.md](./docs/credentials.md)** — credential inventory, verification, and rotation
5. **[docs/plugins.md](./docs/plugins.md)** — plugin contract and Cultivate setup
6. **[docs/acp.md](./docs/acp.md)** — connecting stock ACP editors to a running Mimir daemon
7. **[SPEC.md](./SPEC.md)** & **[FEEDBACK-LOOPS.md](./FEEDBACK-LOOPS.md)** — design specification and regulatory architecture
8. **[mimir/saga/\_\_init\_\_.py](./mimir/saga/__init__.py)** — SAGA memory backend public API

## License

This repository uses three licenses:

- **Mimir core** (everything not listed below) — MIT; see [LICENSE](./LICENSE).
- **Cultivate** ([`plugins/cultivate/`](./plugins/cultivate/), packaged on PyPI as `mimir-cultivate`) — Business Source License 1.1; see [plugins/cultivate/LICENSE](./plugins/cultivate/LICENSE). Each version converts to Apache 2.0 three years after first public distribution.
- **SquashMerge brand assets** ([`brand/`](./brand/)) — all rights reserved; see [brand/LICENSE](./brand/LICENSE).

Subdirectories with their own `LICENSE` file (such as `benchmarks/saga/`) are governed by that file.

## Contributing & security

- [CONTRIBUTING.md](./CONTRIBUTING.md) — contribution workflow and test conventions
- [SECURITY.md](./SECURITY.md) — vulnerability disclosure and threat-model posture
- [CHANGELOG.md](./CHANGELOG.md) — release notes
