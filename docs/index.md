# Mimir Documentation Index

Use this index to find the right guide for deploying, operating, securing, extending, or contributing to Mimir.

> **Seeded homes:** `mimir setup` copies top-level `docs/*.md` (including this index), `README.md`, and `.env.example` into `<home>/docs/`. Links in this index point to files seeded into `<home>/docs/` unless noted as repository-only.

## Reading paths by audience

- **Deployer (first install):** [README](../README.md) → [Non-Docker deployment guide](mimir-nondocker-guide.md) → [Configuration reference](configuration.md) → [Credentials and rotation](credentials.md) → [systemd deployment](systemd.md) / [Graceful restarts](graceful-restart.md) / [Liveness watchdog](watchdog.md).
- **Operator (day-2 operations):** [Web UI authentication](web-ui-auth.md) & [Admin config UI](admin-config-ui.md) → [Memory doctor](memory-doctor.md) & [SAGA recall health and re-embedding](saga.md) → [Proposals](proposals.md) → [ACP editor integration](acp.md) → *(optional coding plugin)* [Plugins and Cultivate setup](plugins.md).
- **Cultivate / Worklink operator:** [Plugins and Cultivate setup](plugins.md) → [Code-building pipeline](code-building-pipeline.md) → [Agent dev loop runbook](agent-dev-loop.md) → [Project tools (`.mimir/tools.toml`)](project-tools.md) → [Contained PR command execution (`repo_exec`)](repo-exec.md) → [PR checkout recovery](pr-checkout-recovery.md).
- **Security reviewer:** [Authorization and information flow](authorization.md) → [Web UI authentication](web-ui-auth.md) → [Credentials and rotation](credentials.md) → [Conversation history information flow](conversation-history-information-flow.md) → [Recent activity context](recent-activity-context.md) → [Bounded escalation](bounded-escalation.md) → [ACP confinement and permissions](acp.md#providers-permissions-and-filesystems).
- **Plugin & skill author:** [Plugins and Cultivate setup](plugins.md) → [Proposal pollers](proposal-pollers.md) → [React dashboard extensions](react-dashboard-extensions.md) → [Bounded escalation](bounded-escalation.md).
- **Contributor:** [React dashboard UI](react-dashboard-ui.md) → [Event-log read consistency](event-log-consistency.md) → [Prompt cache report](cache-report.md) *(plus repository-level `CONTRIBUTING.md`, `SPEC.md`, and `FEEDBACK-LOOPS.md`)*.

---

## Documentation by topic

### Installation, configuration & operations

| Document | Summary |
|---|---|
| [Configuration reference](configuration.md) | Environment variables, channel scoping, heavy-run lanes, `worklink.yaml`, `repositories.yaml`, and Docker build args. |
| [Non-Docker deployment guide](mimir-nondocker-guide.md) | Host installation, required system tools, `MIMIR_HOME`, embeddings and reindexing, `MIMIR_FILE_TOOL_ROOTS`, and service wiring. |
| [Credentials and rotation](credentials.md) | Credential inventory by rotation cost (Types A–D), verification probes (`mimir verify-cred[s]`), named web keys, and `mimir rotate`. |
| [systemd deployment](systemd.md) | Running `mimir run` on Linux under systemd with `OnFailure=` alerting. |
| [Graceful restarts](graceful-restart.md) | SIGTERM/SIGINT drain lifecycle and supervisor stop-timeout budgeting. |
| [Liveness watchdog](watchdog.md) | Out-of-process liveness monitoring (`mimir watchdog`), alert sinks, and in-process stall fallback. |

### Web UI

| Document | Summary |
|---|---|
| [Web UI authentication](web-ui-auth.md) | Browser auth bootstrap, session cookies, API keys, bind posture, and SSE stream auth. |
| [Admin config UI](admin-config-ui.md) | Read-only `/app/admin` config inspection and secret-redaction contract. |
| [React dashboard UI](react-dashboard-ui.md) | UI kit primitives, skin tokens, cross-dashboard drilldown parameters, and accessibility guidelines. |
| [React dashboard extensions](react-dashboard-extensions.md) | First-party dashboard tab manifests, plugin bundle host, and backend namespace hooks. |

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
