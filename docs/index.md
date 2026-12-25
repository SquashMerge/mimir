# Mimir Documentation Index

Use this index to find the right guide for deploying, operating, securing, extending, or contributing to Mimir.

> **Seeded homes:** `mimir setup` copies top-level `docs/*.md` (including this index), `README.md`, and `.env.example` into `<home>/docs/`. Links in this index point to files seeded into `<home>/docs/` unless noted as repository-only. The README also links to repository files that are not seeded, such as `LICENSE` and `CONTRIBUTING.md`.

## Reading paths by audience

### Deployer (first install)
1. [README](../README.md) — install packages, initialize a home, and start your first run.
2. [Docker deployment guide](docker.md) *or* [Non-Docker deployment guide](mimir-nondocker-guide.md) — container setup or host tools and services.
3. [Chat bridges, MCP servers, and optional skills](bridges-and-mcp.md) — connect Discord, Slack, MCP servers, and opt-in skills.
4. [Configuration reference](configuration.md) & [Credentials](credentials.md) — tune settings and verify or rotate keys.

### Operator (day-2 operations)
1. [CLI reference](cli-reference.md) — every `mimir` subcommand and flag.
2. [Web UI authentication](web-ui-auth.md) — sign in, manage keys, and lock down bindings.
3. [Memory doctor](memory-doctor.md) & [SAGA recall health](saga.md) — check memory health and re-embed offline.
4. [Graceful restarts](graceful-restart.md) & [Liveness watchdog](watchdog.md) — deploy without dropping turns and alert on stalls.

### Cultivate / Worklink operator
1. [Plugins and Cultivate setup](plugins.md) — install, configure, and upgrade a Cultivate coding agent.
2. [Code-building pipeline](code-building-pipeline.md) — repository inventory, `worklink.yaml`, and review polling.
3. [Agent dev loop runbook](agent-dev-loop.md) — pair Mimir with a local coding agent.
4. [Project tools (`.mimir/tools.toml`)](project-tools.md) — declare per-repository build and test tools.

### Security reviewer
1. [Authorization and information flow](authorization.md) — roles, trusted services, SAGA ownership, IFC, and enablement.
2. [Web UI authentication](web-ui-auth.md) — session cookies, RBAC, and CSRF defenses.
3. [Conversation history information flow](conversation-history-information-flow.md) & [Bounded escalation](bounded-escalation.md) — taint boundaries on offloads and alerts.
4. [ACP confinement and permissions](acp.md#providers-permissions-and-filesystems) — Mimir Hands execution scope.

### Plugin & skill author
1. [Plugins and Cultivate setup](plugins.md) — provider contract, manifests, and lifecycle hooks.
2. [Proposal pollers](proposal-pollers.md) — author a research poller that opens proposal PRs.
3. [React dashboard extensions](react-dashboard-extensions.md) — add dashboard tabs and backend API namespaces.

### Contributor
1. [React dashboard UI](react-dashboard-ui.md) — UI primitives, skin tokens, and accessibility rules.
2. [Event-log read consistency](event-log-consistency.md) — queued event writes and the test read barrier.
3. [Prompt cache report](cache-report.md) — inspect prompt-cache hit rates from turn logs.

*(Repository-level contributor guides: `CONTRIBUTING.md`, `SPEC.md`, and `FEEDBACK-LOOPS.md`.)*

---

## Documentation by topic

### Installation, configuration & operations

| Document | Summary |
|---|---|
| [Docker deployment guide](docker.md) | Deploying Mimir in Docker with `mimir scaffold-docker`, root `Dockerfile` provenance builds, and Cultivate's `mimir cultivate setup`. |
| [Chat bridges, MCP servers, and optional skills](bridges-and-mcp.md) | Setting up Discord, Slack Socket Mode, stdio MCP servers, and core optional skills (`gmail-poller`, `social-cli`, `dependency-advisory-watch`, `gepa`). |
| [CLI reference](cli-reference.md) | Complete reference for core `mimir`, `mimir acp`, `mimir cultivate`, and `mimir worklink` commands and flags. |
| [Configuration reference](configuration.md) | Environment variables, channel scoping, heavy-run lanes, `worklink.yaml`, `repositories.yaml`, and Docker build args. |
| [Non-Docker deployment guide](mimir-nondocker-guide.md) | Host installation, required system tools, `MIMIR_HOME`, embeddings and reindexing, `MIMIR_FILE_TOOL_ROOTS`, and service wiring. |
| [Credentials and rotation](credentials.md) | Credential inventory by rotation cost (Types A–D), verification probes (`mimir verify-cred[s]`), named web keys, and `mimir rotate`. |
| [systemd deployment](systemd.md) | Running `mimir run` on Linux under systemd with `OnFailure=` alerting. |
| [Graceful restarts](graceful-restart.md) | SIGTERM/SIGINT drain lifecycle and supervisor stop-timeout budgeting. |
| [Liveness watchdog](watchdog.md) | Out-of-process liveness monitoring (`mimir watchdog`), alert sinks, and in-process stall fallback. |

### Web UI

| Document | Summary |
|---|---|
| [Web UI authentication](web-ui-auth.md) | Browser `mimir_session` cookies, per-user web keys, admin RBAC boundaries, and CSRF/Host defenses. |
| [Admin UI](admin-config-ui.md) | `/app/admin` tabs: read-only Config inspection and redaction, Users/keys/pairing, and MCP Servers. |
| [React dashboard UI](react-dashboard-ui.md) | UI kit primitives, built-in and custom skins, cross-dashboard drilldown parameters, and accessibility rules. |
| [React dashboard extensions](react-dashboard-extensions.md) | Core dashboard manifests, `window.mimirPluginHost` plugin bundles, and backend route hooks. |

### Memory, diagnostics & proposals

| Document | Summary |
|---|---|
| [SAGA recall health and re-embedding](saga.md) | Diagnosing SAGA embedding recall health and running offline `mimir saga-reembed` repairs. |
| [Memory doctor](memory-doctor.md) | Read-only `mimir memory doctor` CLI health checks, exit codes, and JSON output. |
| [Prompt cache report](cache-report.md) | Analyzing prompt-cache hit rates from `logs/turns.jsonl` with `scripts/cache_report.py`. |
| [Proposals](proposals.md) | Git-worktree proposal PR lanes (`agent`, `upgrade`, `poller`), authority rules, and workflow. |
| [Proposal pollers](proposal-pollers.md) | Building a research proposal poller (`pollers.json` authority, `STATE_DIR`, `memory_propose`). |

### Security & authorization

| Document | Summary |
|---|---|
| [Authorization and information flow](authorization.md) | Identity roles, requester-resource authorization, trusted services, SAGA ownership, IFC, outbound privacy, pairing, and enablement runbook. |
| [Conversation history information flow](conversation-history-information-flow.md) | IFC provenance tracking for DeepAgents conversation-history offloads and shell accidental-read tainting. |
| [Recent activity context](recent-activity-context.md) | Cross-channel scoping, audience/IFC rules, and bounds for the `## Recent activity` prompt block. |
| [Bounded escalation](bounded-escalation.md) | Authorization and taint-withholding contract for `operator_alert` and Cultivate's `unsupported_operation`. |

### Editor integration (ACP)

| Document | Summary |
|---|---|
| [ACP integration and Mimir Hands](acp.md) | Running the ACP daemon, local/SSH stdio proxy, profiles/credentials, stock IDE configs, session replay, and Mimir Hands confinement. |

### Plugins, Cultivate & Worklink

| Document | Summary |
|---|---|
| [Plugins and Cultivate setup](plugins.md) | Plugin discovery (`MIMIR_PLUGINS`), Cultivate setup and upgrades, provider contract, manifests, and Docker assembly. |
| [Code-building pipeline](code-building-pipeline.md) | End-to-end Cultivate/Worklink pipeline: repo inventory, `worklink.yaml`, strict leaf format, claims, PR evidence, and review polling. |
| [Agent dev loop runbook](agent-dev-loop.md) | Pairing a Mimir + Cultivate deployment with local Claude Code for build, review, merge, and deploy. |
| [Project tools (`.mimir/tools.toml`)](project-tools.md) | Declaring per-repository build/test tools (`npm`, `rustup-component`, `uv-tool`, `archive`) and verifying drift. |
| [Contained PR command execution (`repo_exec`)](repo-exec.md) | Contained PR shell execution across remediation live leases and review-only disposable snapshots. |
| [PR checkout recovery](pr-checkout-recovery.md) | Retained PR checkout recovery/reclamation, pending wake outbox, and legacy PR write retirement. |
| [Worklink build output retention](worklink-build-output-retention.md) | Automatic reclamation of rebuildable attempt build outputs and workspace disk-pressure alerting. |
| [Worklink job liveness](worklink-job-liveness.md) | Session job RPC listener recovery, error classification, and the 5-minute idle watchdog. |
| [Worklink merge reconciliation](worklink-merge-reconciliation.md) | Scheduled reaper merge reconciliation, durable close/audit protocol, and refusal notices. |

### Contributor references

| Document | Summary |
|---|---|
| [Event-log read consistency](event-log-consistency.md) | Async `EventLogger.log_sync` queuing, reader consistency requirements, and the test read barrier. |
