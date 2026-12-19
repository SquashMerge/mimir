# Mimir

[![PyPI](https://img.shields.io/pypi/v/mimir-agent.svg)](https://pypi.org/project/mimir-agent/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A memory-centric agent harness built on [deepagents](https://github.com/langchain-ai/deepagents)
(LangGraph). Install: `pip install mimir-agent`.

Mimir wraps an LLM agent loop with the surrounding apparatus a long-running
agent needs to operate over time, across channels, and across sessions:
persistent memory (the in-process `mimir.saga` backend), a tool-and-skill registry, scheduled
ticks for autonomous work, message bridges (Discord / Slack / web /
benchmark stdout), and a feedback-loop / homeostat layer that keeps the
agent regulated as it accumulates state.

Core Mimir ships without repository coding tools. Autonomous code-building
workflows (Worklink and the feature factory) live in the optional
[Cultivate plugin](./docs/plugins.md#set-up-a-cultivate-agent) (`mimir-cultivate`).

The name is from Norse myth — Mímir, the keeper of memory and counsel.

## What it gives you

- **A real memory backend.** Every turn is recorded; significant
  observations consolidate into structured atoms with embedding +
  triple representations; retrieval at the start of each turn pulls
  relevant prior context into the prompt automatically.
- **Skills, not just tools.** Skills are markdown files an agent
  loads on demand to learn a workflow (the librarian protocol, the
  five-whys debugging skill, the reflection skill, etc.) — decision-
  framework and failure-mode docs that the tool description alone
  can't carry.
- **Scheduled work.** Cron-backed scheduler fires per-channel ticks
  (heartbeat, reflection, custom). The homeostat (see
  [FEEDBACK-LOOPS.md](./FEEDBACK-LOOPS.md)) suppresses ticks when the
  plan window saturates or cost-rate trips.
- **Multi-channel bridges.** Discord, Slack, web chat, and
  benchmark stdout. The agent has one identity across channels;
  `state/identities.yaml` resolves platform aliases to canonical
  names. (Social posting — e.g. Bluesky — is the `social-cli`
  optional skill, not a bridge.)
- **Reflection + double-loop learning.** Weekly reflection skill
  audits behavior + memory architecture, opens protected-surface
  [proposal PRs](./docs/proposals.md) for core/prompt changes, and uses
  Chainlink or state/spec notes for non-protected follow-ups. The
  applied-proposals audit still covers historical
  `state/proposed-changes.md` entries.
- **Predictions and calibration.** Agent writes structured
  predictions about future outcomes; CLI tracks them; weekly review
  compares predicted vs measured. Single source of operational
  calibration data.

## Repository layout

```
mimir/                              # the agent harness — top-level package
mimir/saga/                         # in-process memory backend (runtime)
benchmarks/longmemeval_via_mimir/   # integration bench against LongMemEval
benchmarks/saga/                    # bench shell — separate workspace package, imported by the longmemeval runners
tests/                              # pytest suite
docs/                               # architectural notes (public) + internal/ (process docs)
SPEC.md                             # detailed design doc
FEEDBACK-LOOPS.md                   # mapping of every feedback loop in the system
```

The runtime memory backend lives at `mimir/saga/` and is part of the
`mimir-agent` package. The `saga` workspace package at `benchmarks/saga/`
is a separate bench shell that the LongMemEval runners under
`benchmarks/longmemeval_via_mimir/` import as
`saga.benchmarks.longmemeval.*`.

## Quickstart

Requires Python 3.11+. Mimir also shells out to a few host tools — install at
least **`ripgrep`** (the file-search tool's backend), plus `git`/`jq`, and
`poppler-utils`/`tesseract-ocr` if you ingest PDFs. The Docker image bundles
these; off-Docker see
[`docs/mimir-nondocker-guide.md`](./docs/mimir-nondocker-guide.md) for the full
list and per-OS install commands.

### Install from PyPI

```bash
pip install "mimir-agent[codex-plus]"   # the default model's adapter; pick others as needed

# Set up an agent home (creates dirs, seeds skills, generates API keys)
# Without --model this writes the default spec, codex-plus:gpt-5.6-luna.
mimir setup --home ~/mimir-home

# Configure auth — pick one
#   Codex subscription (default): `codex login` (or `codex login --device-auth`); see "Alternative providers"
#   Anthropic API key:           install [anthropic], `mimir setup --model claude-sonnet-4-6`,
#                                then set ANTHROPIC_API_KEY in ~/mimir-home/.env
#   Anthropic Max plan:          install [claude-code] + Claude Code CLI; see below
#   Gateway:                     set ANTHROPIC_BASE_URL + ANTHROPIC_AUTH_TOKEN
#   Non-Anthropic Anthropic-compat (Minimax, Kimi, …): see "Alternative providers"

# Optional but recommended for SAGA's embeddings:
#   set OPENAI_API_KEY in ~/mimir-home/.env

# Run
mimir run --home ~/mimir-home
```

Available extras (combine in one install command — e.g. `pip install
"mimir-agent[anthropic,discord,slack,mcp]"`):

| Extra | Pulls |
|---|---|
| `anthropic`, `claude-code`, `openai`, `codex-plus` | model adapter packages (`claude-code` = Claude Max OAuth subprocess; `codex-plus` = ChatGPT Plus / Pro Codex subscription via the OAuth-backed gateway) |
| `discord`, `slack` | bridge runtimes |
| `mcp` | Model Context Protocol client |
| `otel` | OpenTelemetry OTLP/HTTP tracing exporter |
| `local-embeddings` | `sentence-transformers`, `transformers`, and `torch` for local neural embeddings |
| `gepa` | reflective prompt optimizer for the optional `gepa` skill |

For **Claude Max** (the subprocess provider via Claude Code), install the
normal `claude-code` extra (which pulls `langchain-claude-code-mimir>=0.1.5,<0.2`) plus the Claude Code CLI:

```bash
pip install "mimir-agent[claude-code]"
npm install -g @anthropic-ai/claude-code
claude setup-token   # or: claude login
claude --version && claude -p 'ping'
```

Do not paste Claude tokens or `~/.claude` files into chat, logs, or issues.

### Or clone for development

```bash
git clone https://github.com/SquashMerge/mimir.git
cd mimir
uv sync --extra dev
# For the Claude Code subprocess path, use:
# uv sync --extra dev --extra claude-code

uv run mimir setup --home ~/mimir-home
uv run mimir run --home ~/mimir-home
```

To install the optional Cultivate coding plugin (`mimir-cultivate`, published on
PyPI at matching versions alongside `mimir-agent`), install `mimir-cultivate`
and run `mimir cultivate setup` (or from a source checkout, run
`uv sync --all-packages` and `uv run --all-packages mimir cultivate setup`).
The installer runs on the operator workstation without `MIMIR_PLUGINS` set and
configures the generated deployment to set `MIMIR_PLUGINS=cultivate` in the
process environment (`MIMIR_PLUGINS` is ignored in `<home>/.env`).
See [the Cultivate setup guide](./docs/plugins.md#set-up-a-cultivate-agent).

`mimir setup` seeds five default LLM ticks in `scheduler.yaml`: hourly
`heartbeat`, weekly `reflect`, weekly `memory-hygiene`, monthly `issues-audit`,
and weekly `commitments-review`. At startup, `mimir run` also auto-installs
runtime maintenance crons — including nightly SAGA consolidation (default
`MIMIR_SAGA_CONSOLIDATE_CRON=0 4 * * *`), `saga-index-rebuild`,
`index-integrity`, `scratch-janitor`, `malloc-trim`, `viability-report`,
`applied-audit`, `proposed-changes-backlog`, `memory-proposal-digest`,
`update-check`, weekly `introspection-report`, and `commitments-due-check`.
LLM ticks are gated by the homeostat so a saturated plan window doesn't blow
through your quota.

**First contact — onboarding.** On a brand-new home, `mimir setup` seeds an
`init` block into core memory that points the agent at its **onboarding**
skill. So you don't configure the agent by hand — just start talking to it
(message it on whatever bridge you've enabled), and it runs onboarding:
conversational setup that writes its own persona, communication, and schedule
blocks from what it learns. When onboarding is done the agent deletes the
`init` block, and it's never re-seeded — so it won't re-trigger on later
`setup` runs.

See **[docs/index.md](./docs/index.md)** for the full documentation index by
audience and topic, and **[docs/configuration.md](./docs/configuration.md)**
for the complete reference of every environment variable Mimir reads — types,
defaults, and what each does, including opt-in feature flags (auto-deliver,
activity panel, mid-turn injection, …). `.env.example` is a copy-paste starter
covering common settings. Operators enabling autonomous code builds should
follow the **[end-to-end code-building pipeline](./docs/code-building-pipeline.md)**
for repository inventory, strict Chainlink leaves, dispatch, claims, PR
evidence, and GitHub review polling, and the
**[agent dev loop runbook](./docs/agent-dev-loop.md)** for pairing a Mimir
agent with a local coding agent to build, review, remediate, merge, release,
and deploy. See the **[authorization reference](./docs/authorization.md)** for
identity roles, requester-resource decisions, trusted services, IFC, and the
shadow-first enablement runbook. Authorization enforcement is default-off, and
every model provider supports it — including `claude-code:`, whose subprocess
hooks receive the per-turn authorization context through a server-owned carrier.

## Web UI

Once running, Mimir serves an operator web UI on `MIMIR_WEB_PORT` (default port
`8080`). The default frontend is the React app at `http://localhost:8080/app`;
the bare root redirects there. Built-in skins are `neon-terminal` (default),
`default-retro`, and `cosmic-nebula` (override via process env
`MIMIR_WEB_DEFAULT_SKIN`). On first visit, the UI prompts for a web key and
exchanges it via `POST /api/v1/web/session` for an `HttpOnly` `mimir_session`
cookie:

- **`/app/chat` — chat.** Send local web-chat messages and watch streamed
  replies/reactions.
- **`/app/usage` — usage.** Token and cost metrics (admin role).
- **`/app/turns` — turn viewer.** A live, auto-refreshing feed of every turn: the
  inbound trigger, the tools the agent ran, and what it said back. The first
  place to watch the agent work or debug a turn.
- **`/app/ops` — ops dashboard.** Live health + usage: token/cost rate, plan-window
  headroom, scheduled-tick activity, recent errors, and pending `mimir-agent`
  updates (admin role).
- **`/app/chainlink` — tasks.** Chainlink task board (admin role).
- **`/app/scheduler` — scheduler.** Inspect scheduled jobs and pollers (admin role).
- **`/app/saga` — memory viewer.** Browse SAGA's memory atoms (admin role).
- **`/app/memory` — state/memory browser.** Browse `memory/` and `state/` (admin role).
- **`/app/wiki` — wiki browser.** Browse `state/wiki/` pages and link health (admin role).
- **`/app/admin` — admin.** Consolidated `Config` (`/app/admin`), `Users`
  (`/app/admin/users`), and `MCP Servers` (`/app/admin/mcp`) tabs (admin role).

Legacy vanilla HTML routes (`/turns`, `/ops`, `/saga`, `/state`) remain
available as compatibility routes returning `X-Mimir-Frontend: legacy-html`
and linking to `/app`.

API routes require authentication (`mimir_session` cookie or `X-API-Key` header),
and global operational/memory/admin endpoints (`/api/v1/admin`, `/api/v1/ops`,
`/api/v1/scheduler`, `/api/v1/chainlink-board`, `/api/v1/saga`, `/api/v1/memory`,
`/api/v1/wiki`) require an `admin` role. The React shell (`/app`, `/app/*`),
legacy HTML shells, `/app/auth.js`, `/api/v1/web/bootstrap`,
`DELETE /api/v1/web/session`, `/`, and `/health` are auth-exempt so browser code
can load and sign in or out. `mimir run` refuses to bind a non-loopback host
unless `MIMIR_API_KEY` is set. See [`docs/web-ui-auth.md`](./docs/web-ui-auth.md)
for the full auth, session, and CSRF contract.

## File-tool access outside the home

By default the agent's file tools (`read_file`/`ls`/`glob`/`edit_file`) are
confined to `MIMIR_HOME`. To let them read/edit a repo **outside** the home — a
source checkout the agent develops, a work codebase — set
`MIMIR_FILE_TOOL_ROOTS` to a comma-separated list of `path[:ro|:rw]` entries
(bare `path` = `rw`):

```bash
MIMIR_FILE_TOOL_ROOTS="/home/me/code/myrepo:rw,/srv/reference:ro"
```

`/tmp` is always granted `rw`. Roots must be absolute existing directories; `~`,
`..`, `/`, `/etc`, and anything overlapping the home are rejected. A real file in
no configured root now returns an actionable error instead of a silent "not
found". **In Docker, also bind-mount the path into the container and point the
variable at its in-container path** (the container can't reach host paths that
aren't mounted). Full details + a compose example:
[`docs/mimir-nondocker-guide.md` §4](./docs/mimir-nondocker-guide.md#4-file-tool-access-outside-the-home-mimir_file_tool_roots).

## Alternative providers (Minimax, Kimi, …)

`MIMIR_MODEL_SPEC` picks the model and provider. Forms:

- `codex-plus:<model>` — ChatGPT Plus / Pro Codex subscription via the
  OAuth-backed gateway. **Default** (`codex-plus:gpt-5.6-luna`), used by both
  `mimir setup` and the runtime fallback.
- `claude-code:<model>` — Max OAuth subprocess (free under Max plan).
- `anthropic:<model>` — direct Anthropic API (paid credit).
- `openai:<model>` — direct OpenAI.

Reasoning-token model families that expose an **Anthropic-compat
endpoint** (Minimax, Moonshot Kimi) ride the `anthropic:` provider with
`ANTHROPIC_BASE_URL` overridden:

```bash
# Minimax via Anthropic-compat
ANTHROPIC_API_KEY=<minimax-key>
ANTHROPIC_BASE_URL=https://api.minimax.io/anthropic
MIMIR_MODEL_SPEC=anthropic:MiniMax-M2.7
```

```bash
# Moonshot Kimi via Anthropic-compat
ANTHROPIC_API_KEY=<moonshot-key>
ANTHROPIC_BASE_URL=https://api.moonshot.ai/anthropic
MIMIR_MODEL_SPEC=anthropic:kimi-k2-0905-preview
```

Prefer Anthropic-compat over OpenAI-compat for these providers when both
are offered: the provider converts reasoning to proper Anthropic-shape
`thinking` content blocks server-side. The OAI-compat path returns the
same model's reasoning as inline `<think>...</think>` tags in the
content string — a less structured response that Mimir would have to
parse out before it could be cleanly logged + suppressed.

Note: overriding `ANTHROPIC_BASE_URL` also affects any other consumer
in the same process (e.g., the `claude` CLI subprocess that SAGA's
`claude_code` provider spawns). If you set this, configure `saga.toml`'s
`[llm]` to route through the same alternate provider rather than
falling back to `claude_code` — see
[`benchmarks/saga/saga.example.toml`](./benchmarks/saga/saga.example.toml) for the
provider options + per-section documentation.

## Memory diagnostics

`mimir memory doctor` is a read-only health report for Mimir's memory
surfaces: core/channel/issue memory, `learnings-pending.md`, memory and
wiki indexes, SAGA substrate checks, and state/wiki drift.

```bash
mimir memory doctor --home /mimir-home
mimir memory doctor --home /mimir-home --json
```

It reports `ok` / `warning` / `error` status, exits nonzero only for
`error`, and never auto-fixes or rewrites memory. See
[`docs/memory-doctor.md`](./docs/memory-doctor.md) for the full command
contract and automation guidance.

## Scheduler timezone

`scheduler.yaml` cron expressions are interpreted in UTC by default —
e.g., `cron: "0 8 * * *"` means 08:00 UTC, not 08:00 in your local
time. Set `MIMIR_SCHEDULER_TZ` to a IANA zone to author crons in
local wall-clock time (DST-aware via system tzdata):

```bash
MIMIR_SCHEDULER_TZ=America/New_York   # ET-shaped crons
```

Affects every cron in the agent home: `scheduler.yaml` LLM-tick jobs,
auto-installed `saga-consolidate` and `introspection-report`,
commitments-due-check, and every poller from
`skills/*/pollers.json`. Invalid zone names fall back to UTC
with a logged warning rather than crashing the scheduler.

## Development

Optional extras:

| Extra | Pulls | When to use |
|---|---|---|
| `[dev]` | pytest + bridges + Anthropic / OpenAI / Codex Plus adapters + faiss | Default for contributors — covers the agent core, SAGA, bridges. Claude Code adapter import coverage runs in CI with `[claude-code]`; `[dev]` keeps the default contributor graph lean. |
| `[anthropic]` / `[claude-code]` / `[openai]` / `[codex-plus]` | Single model adapter | Runtime install with one model path. |

Developers on the Claude Code subprocess path add the adapter extra and
install/authenticate the CLI once per host:

```bash
uv sync --extra dev --extra claude-code
npm install -g @anthropic-ai/claude-code
claude setup-token
```

```bash
# Tests — minimal toolchain
uv pip install -e ".[dev]"
uv run pytest                                       # the full suite
uv run pytest --ignore=tests/test_bench_via_mimir.py  # skip the slow integration test

# Tests — full toolchain, including the Claude Code adapter import smoke
uv pip install -e ".[dev]"
uv pip install -e ".[claude-code]"
uv run pytest
```

### React frontend

The React app lives under `frontend/` and is served by aiohttp at `/app`.
Production builds write to `mimir/react_app/dist`, which is included in package
data when a release artifact is built. Docker/PyPI installs serve that packaged
bundle directly; source-checkout/non-Docker runs must build it once before
expecting `/app` to load.

```bash
npm ci
npm run dev      # Vite dev server for frontend work
npm run build    # production bundle into mimir/react_app/dist
npm test         # Vitest frontend tests
```

The bench harness is in `benchmarks/longmemeval_via_mimir/`. See
that directory's README for running an A/B of two SAGA configs and
scoring with the gpt-4o judge.

## Reading order

If you're orienting yourself in the codebase or deploying Mimir:

1. **[docs/index.md](./docs/index.md)** — full documentation index and reading paths by audience
2. **[docs/configuration.md](./docs/configuration.md)** — complete environment-variable and YAML reference
3. **[docs/authorization.md](./docs/authorization.md)** — requester-resource authorization, trusted services, ownership/IFC, and enablement
4. **[docs/credentials.md](./docs/credentials.md)** — credential inventory, verification (`mimir verify-creds`), and rotation (`mimir rotate`)
5. **[docs/plugins.md](./docs/plugins.md)** — plugin contract and optional Cultivate setup
6. **[docs/acp.md](./docs/acp.md)** — connecting stock ACP editors (JetBrains, Zed, VS Code) to a running Mimir daemon
7. **[SPEC.md](./SPEC.md)** — architectural design choices
8. **[FEEDBACK-LOOPS.md](./FEEDBACK-LOOPS.md)** — regulatory architecture (mapped to Beer's Viable System Model)
9. **[mimir/saga/\_\_init\_\_.py](./mimir/saga/__init__.py)** — SAGA memory backend public-API surface

## License

This repository is split across three licenses:

- **Mimir core** (everything not listed below) — MIT; see [LICENSE](./LICENSE).
  Copyright © 2026 Jason Carreira <jason@squashmerge.ai>.
- **Cultivate**, the coding plugin in [`plugins/cultivate/`](./plugins/cultivate/)
  and packaged on PyPI as `mimir-cultivate` — Business Source License 1.1; see
  [plugins/cultivate/LICENSE](./plugins/cultivate/LICENSE). Each version converts
  to Apache 2.0 three years after it is first publicly distributed.
- **SquashMerge brand assets** in [`brand/`](./brand/) — all rights reserved; see
  [brand/LICENSE](./brand/LICENSE).

Directories that carry their own LICENSE file, such as the benchmark harness
under `benchmarks/saga/`, are governed by that file.

## Contributing & security

- [CONTRIBUTING.md](./CONTRIBUTING.md) — how to file issues and PRs
- [SECURITY.md](./SECURITY.md) — vulnerability disclosure + threat-model posture
- [CHANGELOG.md](./CHANGELOG.md) — release notes
