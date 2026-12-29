# Authorization reference

Mimir enforces requester-resource authorization, SAGA row-level ownership, and
information-flow control (IFC) across interactive chat, web UI, ACP, scheduled
jobs, pollers, and autonomous maintenance turns. The implementation lives in
`mimir/access_control.py`, the frozen carrier in `mimir/models.py`, SAGA
ownership in `mimir/saga/ownership.py`, and live tool middleware in
`mimir/tools/budget_gate.py`.

## Enforcement defaults and boundaries

Authorization defaults to **compatibility (shadow) mode**
(`MIMIR_ACCESS_CONTROL_ENFORCED=false`), except for **ACP**, which deliberately
creates turns with `enforce=True` in `mimir/acp/agent.py`. Several boundaries
remain fail-closed even when global enforcement is off:

- Generic `POST /event` HTTP ingress invoking any non-`OPEN` operation.
- Mid-turn injection principal checks.
- Always-on post-ingest code, live-state, and scheduled-instruction write vetoes.
- Outbound secret scanning (`read_policy.text_contains_secret`).
- Final trusted-service shell argv binding and `repo_review` Git-write/`gh`
  refusals.
- Protected direct/collection reads for non-admin, non-service callers.
- Filesystem write-root and read-only backend guards, prohibited-action guard,
  and per-turn tool-call budgets.

ACP requires an `admin` identity, so it skips non-admin protected-read
filtering; test read-policy changes through a non-admin, non-ACP turn instead.
See [ACP experimental limits](acp.md#experimental-status) when diagnosing
ACP-only refusals. Complete the [enablement runbook](#enablement-runbook) before
enabling `MIMIR_ACCESS_CONTROL_ENFORCED=true` on a production deployment.

## Authorization model

Mimir authorizes a concrete request rather than a tool name in isolation:

```text
(requester, ingress provenance, operation, tool provenance, arguments,
 resource ownership, information-flow labels, destination)
```

The model is never a policy enforcement point. Prompt text, tool arguments,
`session_id`, source names, trigger strings, ContextVars, and active-turn lookup
cannot grant authority.

### Human principals and tiers

Human identity and roles come from `<MIMIR_HOME>/state/identities.yaml` through
`IdentityResolver`. Access metadata attaches to the canonical identity, so all
of a person's platform aliases share one role snapshot:

```yaml
people:
  - canonical: alice
    aliases: [slack-U123, discord-456]
    access:
      roles: [user, admin]
```

- **`user` (or `admin`):** admits `USER`-tier inbound messages and operations
  that are `OPEN` or pass a resource adapter.
- **`admin`:** also admits `ADMIN`-tier actions and `ADMIN_REQUIRED` operations.
- **Missing, empty, malformed, or unknown identity:** grants no human authority
  when enforcement is enabled.
- **`service` / `is_service` identity metadata:** never admits an external
  caller as a human user or as a trusted internal service.

`authorize_inbound()` and `authorize_action()` return structured
`AccessDecision` values. With enforcement off they record the reason that would
have denied the request and return `LEGACY_ALLOWED`; with enforcement on they
deny the request.

### Frozen server-created `AuthContext`

`AuthContext` is a frozen dataclass in `mimir/models.py`. `create_auth_context()`
in `mimir/access_control.py` builds it before model execution and snapshots:

- raw and canonical principal;
- roles;
- server-owned ingress provenance and trigger;
- triggering channel and server-computed interactivity;
- policy version and enforcement state;
- trusted-service authority;
- immutable information-flow labels and live IFC state handle.

LangGraph carries this exact object in `ToolCallRequest.runtime.context`.
`_auth_context_from_request()` in `mimir/tools/budget_gate.py` accepts only an
actual `AuthContext`, never a duck-typed substitute. SAGA tool handlers repeat
the exact-carrier check as defense in depth. A missing or malformed carrier
grants no non-open authority under enforcement. Reloading `identities.yaml`
mid-turn cannot widen a running turn's frozen role snapshot.

### Mid-turn injection

Dispatcher mid-turn injection and startup queue draining require a known
incoming identity whose canonical principal matches the running turn's
frozen `AuthContext`. Same-principal aliases may inject; different principals,
unknown identities, missing carriers, and generic HTTP ingress cannot. This guard
is always on, including in shadow mode. Refused injections remain queued for a
fresh turn with their own authorization context; a mismatched startup message is
also a FIFO boundary for later messages.

Channel membership and IFC `authorized_principals` are data-access facts, not
authenticated requester identity. Folding text does not replace the running
turn's principal or roles, so allowing another channel member to inject would
let their instructions execute with the running requester's authority. Operator
approval replies are subject to the same principal check before consent is
recorded; a different operator cannot inject into another requester's turn.

### HTTP ingress marker

Generic `POST /event` authenticates transport, not a named requester. The server
strips any client-provided marker and stamps
`extra["_mimir_event_ingress"] = "http_event"`, ignoring any client-supplied
`service_principal` or IFC carrier. `create_auth_context()` snapshots that
marker as `event_ingress`.

Every non-`OPEN` tool operation from generic HTTP ingress is denied by the live
tool gate even when global enforcement is off. Forging an admin author or a
registered service trigger does not widen authority. Authenticated web chat is
distinct: it resolves a server-owned per-user key (or authenticated session) to
a canonical identity and is not marked as generic `/event` ingress. The shared
master `MIMIR_API_KEY` is API/transport authority, not a named web-chat
principal.

### Trusted service principals

Autonomous scheduler, poller, synthesis, and upgrade turns do not run as admins.
They run under scoped `ServicePrincipal` entries keyed by a server-owned trigger
(or per-instance poller manifest). Internal event constructors stamp the
expected `service_principal`, and `create_auth_context()` accepts it only when
the trigger, canonical service name, and absence of HTTP ingress all agree.

`get_trusted_service_from_auth_context()` rechecks all four conditions at use
time:

- `event_ingress is None`;
- `is_service is True`;
- `trigger` is a registered service trigger;
- `canonical_principal` matches that trigger's registered canonical service (or
  validated poller principal).

A trigger string, `is_service`, an identity role, or a canonical name alone
grants nothing.

## Operation decisions

`OperationCatalog` in `mimir/access_control.py` assigns an `OperationDecision`
to every tool call. The model-bound tool list in `ToolRegistry` is observational
and never grants authority.

Resolution order:

1. Exact custom registration via `register_operation()`.
2. Adapter hooks in registration order (channel adapter, then MCP adapter).
3. Exact built-in `OPEN` set.
4. Exact built-in `ADMIN_REQUIRED` set.
5. Protected built-in aliases.
6. Namespaced or suffixed forms of an admin-required operation.
7. `UNKNOWN`.

The authoritative built-in sets are declared in `mimir/plugins/core.py` and
exposed through `OperationCatalog`. Protected metadata operations
(`list_channels`, `list_schedules`, `bash_jobs_list`, `bash_job_output`) are
pinned by tests so they cannot drift into `OPEN`.

### Decision tiers

| Decision | Meaning | Enforcement off | Enforcement on |
|---|---|---|---|
| `OPEN` | General middleware imposes no admin or resource-adapter gate. Individual handlers or storage queries may still enforce ownership checks. | Allowed by middleware; handler checks apply. | Allowed by middleware; handler checks apply. |
| `ADMIN_REQUIRED` | Requires the `admin` role or an exact trusted-service capability with matching domain and sink constraints. | Failures allow and log `shadow_tool_decision`; generic HTTP remains denied. | Denied without `admin` or a valid service grant. |
| `RESOURCE_SCOPED` | Arguments identify resources that a concrete adapter must authorize. | Adapter failures and evaluator-less calls shadow-allow; generic HTTP remains denied. | Concrete adapter enforces scope; calls without an evaluator deny. |
| `UNKNOWN` | No catalog or adapter classification exists. Never implicitly open. | Shadow-allowed for ordinary non-HTTP callers. | Denied (narrow exception: exact trusted-service capability). |

`BudgetGateMiddleware` emits structured `shadow_tool_decision` records with
operation, tier, reason, service principal, enforcement state, and
`would_block`.

## Trusted-service capability matrix

Core static service principals are registered by `register_core_principals()` in
`mimir/plugins/core.py` and exposed as `_TRUSTED_SERVICE_PRINCIPALS` in
`mimir/access_control.py`. Each entry binds exact `capabilities`,
`readable_domains`, `sink_destinations`, `sink_policies`, `trigger`, and
`creation_path`. Runtime tool registration cannot widen a service's
capabilities.

| Static principal | Trigger | Creation path | Core capabilities | `readable_domains` | `sink_destinations` |
|---|---|---|---|---|---|
| `scheduler` | `scheduled_tick` | `mimir.scheduler.Scheduler._fire_job` (live producer: `Scheduler._fire`) | `send_message`, `operator_alert`, `shell_exec`, `bash_async`, `bash_jobs_list`, `bash_job_output`, `task`, `saga_forget`, file read/search/write/edit ops, proposal ops, `get_turn`, `list_schedules` | `configured_inputs`, `filesystem`, `turn_history`, `shell_jobs`, `schedule_metadata` | `configured_channel`, `message`, `notification`, `filesystem`, `shell_process`, `proposal`, `saga` |
| `synthesis` | `saga_session_end` | `mimir.server._on_session_idle` | `session-boundary` profile (`memory_get`, `get_turn`, `saga_feedback`, `saga_end_session`, `write_file`) | `session`, `saga`, `turn_history` | `filesystem`, `session_boundary`, `saga` |
| `system` | `upgrade` | `mimir.defaults_upgrade.enqueue_upgrade_prompt_turns` | `shell_exec`, `bash_async`, `bash_jobs_list`, `bash_job_output`, file read/write/edit ops, proposal ops (`open_proposal`, `submit_proposal`, `abandon_proposal`, `proposal_diff`), `add_schedule`, `set_schedule_priority`, `set_schedule_cron`, `list_schedules`, `send_message` | `defaults`, `proposal`, `filesystem`, `schedule_metadata`, `shell_jobs` | `operator_alert`, `filesystem`, `shell_process`, `proposal`, `scheduler`, `message` |

Notes on non-static trusted services:

- **Scheduled jobs with an `authority_profile`** (for example, the built-in
  `heartbeat` profile in `mimir/plugins/core.py` or a job with
  `shell_commands`) receive a scoped `ServicePrincipal` built from their
  profile and declaration rather than widening the shared `scheduler` entry.
- **Pollers** do not share one static `poller` matrix entry. Each poller runs as
  a per-instance `poller:<name>` principal derived from its validated
  `pollers.json` `authority` block (see [Declared shell commands per job](#declared-shell-commands-per-job)
  and [Proposal PRs](proposals.md)).
- **Plugins** (such as Cultivate) register additional plugin-owned profiles,
  capabilities, and domains through `PolicyRegistry`; core-only deployments have
  only the core principals and profiles.

`service_can_invoke_operation()` requires the exact capability plus every mapped
read domain (`_OPERATION_READABLE_DOMAIN`) and sink destination
(`TOOL_DESCRIPTORS`). `can_write_saga()` independently checks canonical SAGA
mutation membership and admin/service authority inside SAGA handlers.

### Enable-time completeness gate

`_capability_matrix_errors()` checks that:

- every required static service trigger exists and declares its own trigger;
- every required entry has nonempty capabilities, readable domains, and sink
  destinations;
- every capability with a mapped read domain or sink destination declares it;
- every canonical SAGA mutation has a sink mapping, is not `OPEN`, and is
  explicitly `ADMIN_REQUIRED`.

`assert_capability_matrix_complete()` raises `CapabilityMatrixError` on failure.
`resolve_access_control_enforcement()` calls it whenever enforcement is
requested, blocking startup on an incomplete matrix. Use
`check_capability_matrix_complete()` and `get_capability_matrix_report()` for
preflight checks.

This gate does not prove that every runtime tool is cataloged; contributors must
still add catalog tests for new operations (see [How to extend](#how-to-extend)).

## Resource adapters

An `OperationDecision.RESOURCE_SCOPED` classification is not itself a security
check. A concrete adapter must resolve model arguments to server-known resources
and fail closed on missing, ambiguous, wildcard, mixed-owner, or unknown
resources.

### Channels

`ChannelResourceAdapter` classifies `send_message`, `react`, and
`fetch_channel_history` as `RESOURCE_SCOPED`. It compares the resolved target
against the triggering channel in `AuthContext`:

- Omitted target or same canonical channel: allowed for regular `user` callers.
- Different or unknown channel: requires `admin`.
- Missing triggering channel: fails closed under enforcement.
- Model-supplied targets never replace the server-carried triggering channel.

IFC runs independently: admin authorization for cross-channel access never
clears taint.

### MCP

`MCPResourceAdapter` (`mimir/access_control.py`) authorizes `mcp_<endpoint>_<tool>`
calls using server-owned `MCPProvenance` (generated `server_config_id`,
transport/endpoint label, non-secret config digest, schema digest, original
name, adapter name/version, approval version, policy version, and
`argument_egress`).

Live server wiring:

1. **Startup registration:** `MCPClientManager.start_servers()` calls
   `register_configured_mcp_adapters()` (`mimir/mcp_client.py`) for every
   operator-configured adapter definition, rejecting conflicting duplicate
   adapter names across servers.
2. **Startup policy & drift checks:** `mimir/server.py` runs
   `validate_mcp_policy()` and `check_stale_policy_on_startup()` across started
   MCP tools, logging `mcp_policy_attention_required` for missing provenance,
   schema/config drift, tombstoned tools, or stale policy versions.
3. **Runtime call authorization:** `ToolRegistry.authorize_tool()` delegates
   `mcp_` invocations to `MCPResourceAdapter.authorize_call()`, which verifies
   exact tool-name provenance binding, rejects tombstoned tools
   (`mcp_drift_detected`), executes the registered adapter's classifier on the
   concrete call arguments, and evaluates IFC according to the adapter's
   `flow_direction` and the tool's `argument_egress` setting (`taint_gated` by
   default, or `allowed`).
4. **Fail-closed defaults:** missing or tombstoned provenance, absent or failing
   adapters, wildcard resource selectors, owner mismatches, or unknown
   `flow_direction` fall back to `ADMIN_REQUIRED` or deny.
5. **Operator management:** admins can inspect discovered MCP tools and update
   per-tool authorization and `argument_egress` policies in the web console at
   `/app/admin/mcp` (see [Admin UI](admin-config-ui.md#3-mcp-servers-tab-appadminmcp)
   and [Bridges and MCP](bridges-and-mcp.md)).

## SAGA ownership

`mimir/saga/ownership.py` enforces row-level authorization for atoms, sessions,
observations, triples, and world state independently of tool-tier authorization
and IFC.

Each `Ownership` record stores `owner_principal` (canonical user or
`service:<canonical>`), `origin_channel`, `origin_domain`, `visibility`
(`public`, `private`, `service`, or `legacy_admin`), and provenance metadata.
Unproven and migrated rows default to `legacy_admin`. Derived ACLs use
`intersect_acl()`: mixed owners/domains, missing or non-mapping provenance,
unknown visibility, or legacy ambiguity collapses to `legacy_admin` regardless
of source order.

`get_authorization_scope()` accepts only an actual `AuthContext`.
`authorization_predicate()` (and its session/triple variants) generates
parameterized SQL predicates before ranking or rendering:

- **Missing context:** `public` rows only.
- **Regular `user`:** `public` rows plus rows owned by that user.
- **`admin`:** all rows.
- **Regular service:** `public`, service-owned, and declared-domain rows.
- **Trusted service with `saga_full_corpus_read=True`:** reads the internal
  corpus without becoming an admin.

Broad service reads are contained by derived ACL intersection and output IFC,
and never widen SAGA mutation scope: destructive writes still require `admin` or
exact service owner/domain scope plus `can_write_saga()`.

## Information flow and sinks

Read authorization controls what enters a turn; IFC controls where accumulated
data may leave.

`InformationFlowLabels` (`mimir/models.py`) carries monotonic sensitivity labels
(`private`, `confidential`, `internal`, `public`) and source channels. Labels
are initialized before the first model call from inbound/folded messages,
history, attachments, continuations, and preloaded server context. Automatic
memory, session, skill, file, and other prompt injection is conservatively
tainted `private`. Labels propagate into delegated/forked work, continuations,
and resumed turns; summarizing or transforming content cannot remove them.

The only way to send labeled data to an otherwise blocked egress sink is the
audited, admin-approved `approve_declassification` flow, which grants one use of
a specific sink category and destination on the live turn (and, for a network
sink, persists that exact approved URL for the rest of the server-owned session)
without stripping turn labels.

`TOOL_DESCRIPTORS` (`mimir/tool_descriptors.py`) is the single source of truth
for per-tool authorization and IFC metadata: sink category (`SinkCategory`),
target extractor, `sink_payload_extractor`, sink destination, fetch-authorization
kind, result origin, git-operation-result flag, IFC-delegation flag, and
budget-exemption flag. `validate_tool_descriptors()` enforces descriptor
invariants at import time.

`SinkGate.check_sink_flow()`:

- fails closed on a missing label carrier, unknown category, unknown label, or
  missing destination under enforcement;
- permits unlabeled data only for a known category and nonempty destination;
- permits labeled same-channel flow only when every source channel resolves to
  the triggering channel;
- never lets an ordinary admin bypass IFC;
- permits a trusted service only for compatible declared active-sink
  destinations (poller payloads cannot use that bypass for shell, spawn, or file
  sinks).

Both model-invoked egress tools and harness-owned final-text / activity-panel
delivery invoke `SinkGate`. For how evicted conversation history preserves
provenance and taints accidental shell read-backs, see
[Conversation-history offload provenance](conversation-history-information-flow.md).

Automatic SAGA recall checks both the reader's authorization and the
conversation audience before ranking:

- **Public or unknown audience:** only memories with proven public provenance.
- **Private conversation with a verified audience:** a private atom is eligible
  only if its stored ACL covers every participant, so an owner-only atom can be
  recalled in that owner's one-to-one DM.

Recall carries each atom's stored sensitivity and ownership; a triple must also
satisfy its own stored ACL. Legacy data without audience proof is excluded.
Explicit memory tools keep their requester-based authorization and
protected-result labels.

### Admin Slack requests and public actions

Slack senders receive the admin tier through the same identity mappings and
access roles as other authenticated chat senders. Verified admins use the
ordinary tools in the requesting turn, including `repo_push`, `pr_comment`, and
`pr_submit_review`. Repository scope, the configured network policy, and the
integrity gate for untrusted content still apply. The admin sink audit records
the requesting identity, Slack channel ID and type, and destination of each
authorized action.

Without an audience grant, the Slack prompt omits deployment core memory, the
memory index, and automatic operational context. In a DM, group DM, or private
channel, admins can release their own messages and memories when they are the
source's sole authorized principal; the source labels stay private and the
authorization audit records the release. Other people's private data and
unknown-audience sources still block public egress when they enter the turn
through history or an explicit read.

Two approvals cover what remains blocked:

- **`approve_declassification`:** an explicit, audited request to publish
  private context from the current turn. Permits one egress to a specific
  destination.
- **`approve_sink_once`:** later authenticated operator consent for one specific
  sink on the current turn.

### Outbound content privacy

Before an authorized external-sink write runs, Mimir scans the text returned by
the tool's `sink_payload_extractor`. This check runs regardless of turn taint or
`MIMIR_ACCESS_CONTROL_ENFORCED`:

1. **Secrets (always refused):** `read_policy.text_contains_secret` catches
   credential-shaped strings and PEM private keys and always blocks the write.
2. **Operator private terms:** `<MIMIR_HOME>/private-terms.txt` (optional,
   hot-reloaded on mtime change) matches case-insensitively with normalized
   whitespace; terms with at least 7 digits also match separator-free forms.
   Matches emit `shadow_tool_decision` by default and refuse when
   `MIMIR_OUTBOUND_PRIVACY_ENFORCE=true`.
3. **Optional Jev PII classification:** when `MIMIR_OUTBOUND_PII_JEV=true` and
   `JEV_KEY` is set, locally clean text of at least 20 characters is sent (first
   4,000 characters plus a fixed classification prompt) to
   `https://api.typesafe.ai/v1/systemone` using pinned model `jev-1.13.0` with a
   3-second timeout. Network/API failures fail open with value-free telemetry;
   scores `>= 0.5` shadow by default and refuse when
   `MIMIR_OUTBOUND_PRIVACY_ENFORCE=true`.

Findings never log matched values. Fingerprints use a short HMAC-SHA-256 prefix
keyed by `<MIMIR_HOME>/.outbound-privacy-key` (auto-created with mode `0600`; if
unreadable, fingerprints are omitted rather than falling back to unkeyed
hashes). Both `.outbound-privacy-key` and `private-terms.txt` are blocked from
agent and trusted-service read tools.

Every external `SinkCategory` (`NETWORK`, `HTTP_WEBHOOK`, `EXTERNAL_MCP`,
`NOTIFICATION`, `CROSS_CHANNEL`, `FORGE`) must explicitly declare a
`sink_payload_extractor` (`None` is allowed only as an explicit opt-out for
payload-free actions like `repo_push` or `pr_rerequest_review`). External
declared shell commands similarly require `payload_args`. `send_message` scans
only when targeting a channel other than the triggering channel and the
configured `MIMIR_OPERATOR_ALERT_CHANNEL`.

#### Verbatim-ingest URLs on tainted turns

On a tainted turn, `fetch_url` may pass the taint gate for an exact HTTPS URL
copied verbatim from external-origin untrusted active-ingest text observed in
that same turn (successful `web_search` entries, `fetch_url` response bodies,
typed PR/repository reads, and untrusted poller payloads). Agent-writable file
reads, shell/Hands output, errors, trusted content, and model-supplied arguments
never populate the set. The server retains up to 1,000 non-persisted URLs per
turn and logs admissions as `taint_gate_exempt:verbatim_ingest_url`. This does
not bypass fetch policy: the URL and every redirect hop must still match
`approved_urls` or another fetch adapter. `http://`, userinfo, and explicit
ports are excluded.

### Egress veto shadow telemetry

After untrusted active ingest, Mimir measures (without blocking) what an egress
veto would deny: `fetch_url` outside verbatim-ingest and approved fetch URLs,
`web_search` outside its fixed URL, `webhook`/`http_request` outside
`MIMIR_EGRESS_APPROVED_URLS`, and cross-channel/DM `send_message` carrying
private-source labels without sink approval or declassification.

Each `egress_veto_would_block` event records tool, sink category, trigger,
service principal/poller, IDNA-normalized destination **host only** for URLs,
missed exemption, reason, `origin` (`tool_call` vs `harness`), untrusted source
metadata (including `#pull/N@sha` for repo sources), and whether the call was
actually allowed. Inspect counts without writing to home:

```bash
mimir stats --home <home> --egress-shadow
mimir stats --home <home> --egress-shadow --since 2026-10-09T00:00:00Z
```

`--since` without `--egress-shadow` is an error.

### Ingest acknowledgement

Only an authenticated human admin can acknowledge untrusted ingest so a session
or channel can resume writes after review:

- **ACP:** answer the daemon's **Clear / Keep** permission request.
- **Discord, Slack, or web chat:** reply `trust trust-xxxx` (clear) or
  `keep trust-xxxx` (decline) in the originating channel.

The model has no clear tool. Pollers, schedules, generic HTTP events, and
service principals cannot clear or receive a notice. Clearing writes a durable
`ifc_ingest_taint_cleared` audit event containing only fixed-taxonomy source
counts; declining writes a separate declined event.

Scope and limits:

- Covers the reviewed untrusted-ingest snapshot for that ACP session or
  chat channel/operator pair, including the active turn.
- Trusted arrivals while the human decides do not invalidate the request; any
  new untrusted arrival (including a fresh read of a previously reviewed source
  or any owner-attestation change) expires the request and re-taints.
- Only the human acknowledgement persists across turns; IFC labels,
  sensitivities, audience ACLs, egress grants, and sink capabilities remain
  per-turn.
- Caps: at most **1,024** sources per acknowledgement (hitting the cap fails
  closed until a new session or idle expiry), **1 hour** idle expiry, and at
  most **256** chat channel/operator cells (LRU eviction). ACP cells also end
  with the session.
- Acknowledgement hashes are versioned with no legacy fallback; previously
  vetoed calls are never auto-replayed (retry explicitly).
- In ACP, Clear also advances the proxy ingest boundary and invalidates existing
  `allow_session` Hands grants so the next Hands call prompts the user again.
- Ingest acknowledgement is separate from `approve_declassification` and does
  not grant execution permission on its own.

## Configuration

See [Configuration reference](configuration.md) for the complete environment
variable catalog. The settings below directly affect authorization and identity
boundaries.

### Enforcement and identity

| Setting | Default | Authorization effect |
|---|---|---|
| `MIMIR_ACCESS_CONTROL_ENFORCED` | `false` | Primary switch. `false` runs compatibility/shadow mode (always-on boundaries still fail closed); `true` enforces inbound identity, operation, resource, and IFC decisions. Invalid values fall back to `false` with a warning. |
| `MIMIR_MODEL_SPEC` | `codex-plus:gpt-5.6-luna` | Selects the model provider. Every provider supports enforcement: on `claude-code:*` Claude Code only asks the model, and Mimir runs every tool call behind the same checks. |
| `<MIMIR_HOME>/state/identities.yaml` | generated empty | Canonical people, platform aliases, and `[user, admin]` roles. Policy file, not an env var. |
| `MIMIR_CROSS_PLATFORM_PULL` | `true` | Controls cross-platform recent-context pull. Does **not** isolate roles: all aliases still resolve to one canonical identity. |

#### Pairing and approval

An unknown sender in a **1:1** Discord DM or Slack IM receives a one-time
pairing code (valid for 1 hour; at most once per 10 minutes per sender unless
delivery fails). Group DMs and Slack MPIMs never receive codes. Approve via:

- **CLI:** `mimir identities approve-pairing --code <CODE>` (5 wrong codes lock
  code-based approval for 1 hour via a shared file lock) or
  `mimir identities approve-pairing <identity>` (unaffected by lockout; add
  `--admin` for `[user, admin]`).
- **Admin UI:** `/app/admin/users` (Approve grants `user`, Grant admin requires
  confirmation and grants `user` + `admin`, Reject blocks future pairing
  requests; never displays the DM code or hash).
- **Operator alert channel:** an authenticated admin can reply
  `approve pair-xxxx` (`user` only) or `decline pair-xxxx` within 7 days.

No model tool can approve or reject pairings. When intake is enforced
(`MIMIR_ACCESS_CONTROL_ENFORCED=true` or `MIMIR_OPEN_BRIDGE=false`) and a
Discord or Slack bridge is enabled, set `MIMIR_OPERATOR_ALERT_CHANNEL` so
pending pairings are surfaced instead of logged as unrouted.

### Denied-user handling

#### Unknown senders

Configure per-platform denial handling in `<MIMIR_HOME>/state/identities.yaml`
(operator-only; model file tools cannot write it; hot-reloads with safe
fallback):

```yaml
intake:
  unknown_senders:
    default: {dm: pair, channel: pair}
    discord: {dm: pair, channel: ignore}
    slack: {dm: decline, channel: decline}
  decline_text: "Sorry, I only talk to approved users."
```

- `pair` (default): records a pending request, notifies the operator, and sends
  a pairing code only in a 1:1 DM (never in a public channel).
- `ignore`: records no pairing and sends no reply; adds one digest notice per
  sender per process.
- `decline`: records no pairing and sends the fixed refusal at most once per
  sender per process (private DM on Discord, ephemeral message on Slack; never a
  public reply). Email always ignores denials.

#### Discord role admission

Optionally admit members holding a specific role in a specific Discord guild as
`user` (never `admin`):

```yaml
intake:
  discord_role_admission:
    enabled: true
    grants:
      - {guild_id: "111", role_id: "222"}
```

Disabled by default (only literal `true` enables it). Membership is re-checked
on every guild message; losing the role or removing the grant revokes the
bridge-managed identity on its next message. DMs, webhooks, and non-Discord
sources cannot use a `discord_role` grant. An explicit operator approval takes
ownership (`source`, `granted_by`, `revoked_at` removed) so later role loss
cannot revoke it.

| Setting | Default | Authorization effect |
|---|---|---|
| `MIMIR_PAIRING_PENDING_MAX` | `100` | Caps pending identities (`0` rejects new pending requests; negative disables cap). |
| `MIMIR_PAIRING_OPERATOR_DIGEST_DELAY_SECONDS` | `1.0` | Coalesces operator pairing notifications (`>= 0`). |
| `MIMIR_PAIRING_DM_AUTO_REPLY_ENABLED` | `true` | Best-effort DM pairing-code auto-reply; never grants access. |
| `MIMIR_PAIRING_DM_AUTO_REPLY_INTERVAL_SECONDS` | `30.0` | Global DM auto-reply pacing interval (`>= 0`). |
| `MIMIR_PAIRING_DM_AUTO_REPLY_TEXT` | default pairing template | DM reply template (`{code}` placeholder). |
| `MIMIR_OPERATOR_ALERT_CHANNEL` | empty | Destination for pairing digests, cap alerts, and operator notices. |
| `MIMIR_IDENTITIES_POPULATE_CRON` | empty | Discovers identity aliases/metadata without granting roles. |

### HTTP identity and transport

| Setting | Default | Authorization effect |
|---|---|---|
| `MIMIR_API_KEY` | empty | Master API transport and route-admin key. Not a named chat principal and cannot authorize generic `/event` non-open tool calls. |
| `MIMIR_WEB_HOST` | `127.0.0.1` | Non-loopback bind refuses to start without `MIMIR_API_KEY`. |
| `MIMIR_ALLOW_UNAUTHENTICATED` | `false` | Suppresses the empty-key localhost warning only; never disables authorization or permits keyless non-loopback binds. |

### Protected resource and sink surface

These settings shape reachable resources or egress paths without granting roles:

- `MIMIR_FOLDERS` and `MIMIR_FILE_TOOL_ROOTS` bound filesystem reachability.
- `MIMIR_MCP_SERVERS_JSON` and `MIMIR_MCP_SERVERS_PATH` register external MCP
  tools (unapproved/unproven tools stay `ADMIN_REQUIRED`).
- `MIMIR_AUTO_DELIVER_FINAL_TEXT_CHANNELS`, `MIMIR_RESEND_NUDGE_CHANNELS`, and
  `MIMIR_ACTIVITY_PANEL_CHANNELS` enable harness egress gated by `SinkGate`.
- `MIMIR_MIDTURN_INJECTION_CHANNELS` opts channels into mid-turn folding (always
  guarded by the same-principal check).
- `MIMIR_ATTACHMENTS_MAX_BYTES` bounds inbound attachment size.
- `MIMIR_CHAT_SKILLS_ENABLED` and `MIMIR_CHAT_SKILL_ALLOWLIST` shape chat-visible
  skills without bypassing `OperationCatalog`.

### Code-owned policy

There is no environment override for the operation catalog, trusted-service
matrix, resource adapters, SAGA ownership predicates, or sink map. They live in
`mimir/access_control.py`, `mimir/plugins/core.py`, `mimir/mcp_client.py`,
`mimir/saga/ownership.py`, `mimir/models.py`, and `mimir/tools/budget_gate.py`.

## Execution boundaries and shell controls

### Service shell reads of the home Git repository

Built-in service-shell Git inspection of `MIMIR_HOME`, including linked
worktrees of that repository, checks file paths against the same service read
rules as `cat`. The check covers both paths of a rename and paths that exist
only in Git history. Historical blob content is checked for credentials too.
Job-bound scheduled ticks keep their existing cross-channel memory grant.

Patch and search output is limited to checked files. When paths are withheld,
the tool reports their count without naming them. A `git grep` always says that
it searched only readable files, without a count, because a count would show
whether the pattern matches withheld content. A read whose paths cannot
be verified is refused with an example of a narrower read. For example, the
read-only profile can use `git diff --no-ext-diff --no-textconv HEAD~1..HEAD --
state/notes.md` from the repository root. A blob read needs a path-qualified
selector such as `HEAD:state/notes.md`; a bare blob ID does not establish read
authority. Use a checked `git diff` instead of `git status --verbose`.

One command can cover at most 512 paths, 512 commits, and 8 MiB of content
within 8 seconds; withheld paths count too, except in `git grep`. Larger reads
are refused, so narrow them with a revision range or a path after `--`. Commits
are fixed before the check. In a `git log` or a range, a selected commit is
shown even if all of its files are withheld.
Files in the working tree and the index are checked just before Git reads them,
as for `cat`; a write in between is not caught.

This check applies only to built-in service commands on the home repository.
Operator turns, operator-declared commands, and independent repositories
keep their existing behavior.

### Repository review and remediation

The `repo_review` shell profile permits only hardened local Git inspection —
never a second repository or forge write path. Shell Git writes (fetch,
checkout, stage, commit, merge, rebase, push) and **all `gh` invocations**
(including read-only commands) are refused before execution in both shadow and
enforced mode. Neither a PR scope nor `shell_commands` declarations restore
those commands.

Retained local Git inspection is argv-bound and root-confined with executable
pinning and config neutralization (hooks, fsmonitor, external diff, textconv,
filters, credentials, protocols, pager, and optional locks are disabled).

Repository mutations and forge reads/writes go through typed `repo_*` and `pr_*`
tools authorized by server-issued immutable `RepoPRActionScope` and
`RepoReviewState` objects binding canonical repository, PR, observed head/base,
allowed actions, and publication target. Local mutations run inside the
controller-issued checkout lease, and typed pushes refuse stale snapshots.

#### Foreign-author review scope

`pr_review_others` is an explicit scope-acceptance capability at tier
`scoped-with-provenance` (not a tool or merge grant). Operator-owned poller
manifests in the `github` or `custom` profiles may declare it (the shipped
`github-activity` manifest grants it; `heartbeat` does not):

- `stored`: operator turns, trusted pollers with `pr_metadata`, and heartbeat
  ticks may reuse stored review scope.
- `fetch`: operator turns and trusted pollers with `pr_metadata` may perform
  provisional discovery (`pr_review_others` alone does not grant fetch).
- `accept`: a trusted poller requires `pr_metadata` and nonempty `self_login`;
  the PR author must match `self_login` unless the poller holds
  `pr_review_others`. Scheduled ticks cannot accept newly discovered scope.

Live foreign-author acceptance logs `forge_review_others_scope_resolved` once
with `repository`, `pull_request`, `capability`, and `author`. The forge tool
surface has no merge or push verb; merging always requires separate operator
action.

`pr_job_log(repository, pull_request, job_id, run_id=None)` requires an explicit
`pr_job_log` capability and an active PR scope granting `repo.inspect` (granted
in the shipped `github-activity` and `github-ci-watch` manifests). Selectors
must be positive integers; the adapter verifies job ID, run ID, repository,
scoped head SHA, completed run, and failing job status. Returned excerpts are
redacted and byte-bounded, and remain untrusted repository content.

### Configured project tests

`MIMIR_PROJECT_TEST_COMMAND` provides a configured synchronous test command for
service shell profiles **other than `repo_review`** (which returns before
configured tests or declarations are consulted; remediation uses typed
`repo_test` instead).

The value is a JSON object with exact keys `argv` and `cwd`. The executable must
be an absolute non-symlink regular file outside every service-writable root, and
`cwd` must resolve inside `MIMIR_FILE_TOOL_ROOTS`. Direct interpreters/shells
(`python -c`, `node -e`, `sh -c`, etc.) are rejected. The model may append 0–32
ASCII relative selectors (each `<= 256` chars, `<= 4,096` bytes total; no
traversal, absolute paths, options, metacharacters, response files, or `--`).
The admitted test argv is an operator grant, so the built-in profile checks on
`jq` filters and `git diff` operands do not apply.
Execution runs synchronously with `shell=False` (`project_test_async_refused` in
async mode), a 60-second timeout (`project_test_timeout`), and capped stdout/stderr
(4,000 / 2,000 chars).

Remediation turns instead use `repo_test`, whose command comes from
`worklink.yaml` `defaults.test_command` (see
[`worklink.yaml` reference](configuration.md#worklink-yaml)).

### Always-on post-ingest code and live-state vetoes

Regardless of `MIMIR_ACCESS_CONTROL_ENFORCED` or trigger, once a turn ingests
untrusted active content, Mimir blocks model tool calls that directly mutate
code, schedules, or live state:

- **Repository, Hands, and memory writes:** `repo_stage`, `repo_commit`,
  `repo_merge`, `repo_rebase`, `repo_revert`, `repo_push`, `repo_test`,
  `hands_edit`, `hands_shell`, `hands_python`, and SAGA mutation tools.
- **File writes outside turn scratch:** `write_file`, `edit_file`,
  `replace_file`, `upload` (and async variants) are blocked except to resolved
  descendants of this turn's policy-owned scratch root under
  `MIMIR_HOME/scratch/` (top-level `scratch/` itself is not writable, other
  turns' scratch is inaccessible, and symlinks/traversal into live state are
  refused).
- **Scheduled instruction write veto:** all five schedule-mutation tools
  (`add_schedule`, `set_schedule_priority`, `set_schedule_cron`,
  `remove_schedule`, `set_poller_overrides`) and file-tool writes/edits/uploads
  to live-home autonomous instruction surfaces — `scheduler.yaml`,
  `pollers-overrides.yaml`, `prompts/*.md`, `memory/core/*.md`,
  `memory/INDEX.md`, and any skill's `SKILL.md`, `pollers.json`, or `scripts/**`
  — are refused. Surface matching runs after symlink and traversal resolution,
  case-insensitively (to prevent APFS/virtiofs case bypasses), and fails closed
  on indeterminate paths. Proposal worktrees under `scratch/proposals/` and
  PR-lease checkouts remain writable under their normal authorization rules;
  `reload_pollers` remains available (it reads on-disk config without writing),
  and `list_schedules` emits trusted `schedule_metadata` provenance.

Model-callable `approve_declassification` is egress-only and never unlocks these
write vetoes. To proceed after untrusted ingest, either:

1. Draft a gated proposal (`open_proposal` / `submit_proposal` or
   `memory_propose`; untrusted-origin proposal PRs carry an
   `[untrusted-origin]` title prefix and never auto-merge),
2. Have an authenticated human admin clear the reviewed ingest snapshot via
   [Ingest acknowledgement](#ingest-acknowledgement), or
3. Start a fresh clean turn.

The veto applies at the model tool-call boundary, not to server-owned
persistence (continuation sidecars, summarization offload, retrieval statistics,
and audit logs keep working).

### Contained repository-code execution

`repo_test` runs its configured command in a disposable snapshot of the active
PR lease. Only that snapshot is admitted and normalized for the contained
worker; the active lease remains controller-owned and available for later
staging, commit, and push.

`spawn_open_code` seeds a fresh server-issued checkout from an admitted Git
worktree and runs OpenCode only in that checkout. The supplied `cwd` selects the
seed and is never the worker's working directory. Credential-like tracked,
untracked, or ignored seed entries cause provisioning to be refused rather than
copied.

Both surfaces use a server-issued worker HOME. Provider configuration and OAuth
or API authentication cross the boundary only as projection bytes into fixed
worker-local files; controller credential paths and values are not worker
environment variables. If worker containment cannot be established, both
surfaces fail closed: `repo_test` reports `test_containment_unavailable` and
emits `repo_test_containment_refused`, while `spawn_open_code` reports
`containment_unavailable` and emits `spawn_open_code_containment_refused`.

OpenCode output may include a bounded binary patch proposal. It returns a
relative artifact handle. The worker changes only its disposable checkout.
Applying the proposal to an operator tree is a separate trusted action and is
never performed by the contained identity.

These guarantees are limited to the two named execution paths, their issued
checkouts, worker identity, credential projection, collected output, and
proposal boundary. They do not make other code-execution paths contained or
protect an admitted seed from code the operator already approved.

### Worklink And Factory Runs

With the Cultivate plugin selected, poller-dispatched Worklink OpenCode builds
use the `worklink` uid in a group-writable checkout under `/workspace/.worklink`.
Core-only deployments have no `worklink` identity or Worklink paths. This
prevents generated code from writing the source repository checkout as the agent
user. It is not a sandbox, does not provide cross-run isolation, and is
explicitly not credential isolation: the virtiofs home mount remains readable
across guest identities.

Feature-factory workloads also use the existing root-owned Worklink executor,
through its distinct `launch_factory` entry point and the same validated
path-addressed checkout. The executor drops all real, effective, and saved uids
and gids to the configured `worklink` identity before executing the factory.
Descendants inherit that identity, including processes that create a new
session. There is no agent-user fallback when the executor or checkout is
unavailable. Factory publishing inputs have their own environment contract; the
per-leaf OpenCode contract is unchanged. Factory status and capability probes
are still controller operations, not workload launches. This is identity
containment, not cross-run or credential isolation, and does not guarantee
reaping detached descendants after a run finishes.

### Surfaces that still execute as the agent user

Factory status and capability probes remain trusted controller operations. The
identity guarantees above apply to workload execution, not every subprocess the
agent starts.

### Startup home-isolation probe

At startup, `check_home_isolation()` (`mimir/home_isolation.py`) runs a
best-effort measurement of whether `<MIMIR_HOME>` enforces UID permissions
without ever elevating privileges or blocking boot:

- **`isolated`** (`INFO`): a non-owning non-root UID could read a `0644` control
  file and received `PermissionError` on a `0600` probe (probe only, not a
  sandbox guarantee).
- **`exposed`** (`ERROR`): a non-owning UID read the `0600` probe — credentials
  and private state in `<MIMIR_HOME>` are not UID-isolated.
- **`suspected-exposed`** (`ERROR`): the live read probe could not run (for
  example, the server itself is non-root), and `/proc/self/mountinfo` shows
  `<MIMIR_HOME>` on a `virtiofs` mount (mount-type inference, not a live read
  proof).
- **`unknown`** (`WARNING`): neither the read probe nor mount inspection could
  determine isolation.

### Declared shell commands per job

A scheduled job or poller outside `repo_review` may declare additional shell
commands **additively on top of** its shell profile (`repo_review` returns
before declarations are consulted). Because both `<home>/scheduler.yaml` and
poller manifests are operator-owned and outside every agent-writable root, a
declaration is an operator grant rather than a self-grant. The built-in profile
checks on `jq` filters and `git diff` operands do not apply to declared
commands, so declare these only for jobs where reading any file is acceptable.

#### Scheduled jobs (`<home>/scheduler.yaml`)

```yaml
- name: morning-briefing
  prompt_file: morning-briefing.md
  cron: 0 8 * * *
  shell_commands:
    - exec: gog
      path: /usr/local/bin/gog
      subcommands:
        - [gmail, search]
        - [calendar, events]
      options: ["--account", "--json", "--from", "--to"]
      pass_env: [GOG_HOME, GOG_KEYRING_PASSWORD]
```

`shell_commands[].pass_env` forwards named variables from the **daemon's
environment** to the matched child (distinct from a poller manifest's top-level
`pass_env`, which configures the poller subprocess itself).

A scheduled job may also set `authority_profile` (omitting it keeps the shared
`scheduled_tick` profile; unknown names disable that job instead of falling
back):

```yaml
- name: heartbeat
  prompt_file: heartbeat.md
  cron: 0 * * * *
  authority_profile: heartbeat
```

#### Poller manifests (`pollers.json`)

```json
"authority": {
  "profile": "custom",
  "tier": "scoped-with-provenance",
  "capabilities": ["shell_exec", "bash_jobs_list", "bash_job_output"],
  "scoped_roots": ["state"],
  "shell_commands": [
    {
      "exec": "acli",
      "path": "/usr/local/bin/acli",
      "subcommands": [["jira", "workitem", "search"]],
      "options": ["--jql", "--json"],
      "pass_env": ["ACLI_CONFIG_DIR", "ACLI_EMAIL", "ACLI_SITE", "ACLI_TOKEN"]
    }
  ]
}
```

Research pollers at tier `scoped-with-provenance` or higher may also declare
`open_proposal`, `submit_proposal`, and `abandon_proposal` for the wiki-only
proposal lane (see [Proposal PRs](proposals.md)).

#### Bounded operator chat shell (`operator_shell_commands`)

When an authenticated admin chat turn (`trigger="user_message"`) has ingested
untrusted content, Mimir prepares `shell_exec` calls against the bounded
`scheduler_read_only` profile (`OPERATOR_SHELL_PROFILE`) plus optional
read-only argv declarations under top-level `operator_shell_commands` in
`<home>/scheduler.yaml` (using the mapping shape `{jobs: [...], operator_shell_commands: [...]}`):

```yaml
operator_shell_commands:
  - exec: rg
    path: /usr/bin/rg
    subcommands: [["--files"]]
    options: ["--glob"]
jobs:
  - name: heartbeat
    prompt_file: heartbeat.md
    cron: 0 * * * *
    authority_profile: heartbeat
```

`parse_operator_shell_commands()` (`mimir/access_control.py`) enforces stricter
rules than scheduled jobs: `gh` cannot be declared at any token depth, and
`script`, `external_send: true`, and `payload_args` are forbidden. Preparation in
`mimir/tools/budget_gate.py` classifies each call into three outcomes:

- **`BOUND`:** matched the operator profile or a valid `operator_shell_commands`
  declaration and executes directly via pinned argv (`shell=False`).
- **`SOFT_UNBOUND`:** missed the bounded read-only allowlist (or used shell
  control characters, home expansion, or project-test shape) and falls through to
  ordinary tainted-turn gating / operator approval.
- **`HARD_REFUSED`:** malformed command, invalid `operator_shell_commands`
  configuration, or parser/profile error — refused immediately.

#### Field rules

| Field | Rule |
|---|---|
| `exec` | Bare command name (no path separators), matched against `argv[0]`. |
| `path` | Absolute existing regular executable, resolved past symlinks and **outside every agent-writable root**; becomes the pinned binary (`PATH` is never consulted). |
| `subcommands` | Non-empty list of non-empty positional prefix token lists (`argv[1:]`). Required unless `script` is set. Empty subcommands are disallowed because subcommands are the read/write security boundary. |
| `options` | Strict option allowlist (no wildcard). Supports `--opt value` and `--opt=value`. |
| `script` | **Required** for interpreters (`python3`, `sh`, `bash`, `node`, `env`, `perl`, `ruby`, checked against both declared and resolved binary); optional otherwise. Must resolve outside every agent-writable root. `-c`, `-e`, `-m`, and `-` are always refused. |
| `pass_env` | Optional list of exact env var names (`[A-Za-z_][A-Za-z0-9_]*`). Copies present parent values into the child's minimal environment and masks exact nonempty forwarded values from stdout/stderr and tool output. Reserved names (`PATH`, `MIMIR_MODEL_SPEC`, `BASH_ENV`, `ENV`, `LD_*`, `DYLD_*`, `PYTHON*`, `GIT_*`, `GH_*`) are forbidden. |

The first matching declaration wins (grants never merge). Omitting `pass_env`
preserves default environment behavior, including `gh`'s `GITHUB_TOKEN`,
isolated `GH_CONFIG_DIR`, and `MIMIR_GITHUB_SELF_LOGIN` binding. Operands after
the matched prefix and options are passed directly with `shell=False` (no pipes,
redirection, command substitution, heredocs, or separators).

#### Agent-writable roots and validation timing

Agent-writable roots are the union of `rw` folders in `Config.folders`
(by default `state/`, `memory/`, `conversation_history/`, `attachments/`,
`scratch/`, and `skills/`), external `MIMIR_FILE_TOOL_ROOTS` `:rw` entries, and
`rw` repository roots. `<home>/scripts/` is not a configured writable folder and
is the recommended location for operator-pinned scripts.

- **Pollers validate at load:** an invalid declaration prevents the poller from
  registering. A manifest declaring `shell_commands` without `shell_exec` is
  also rejected at load.
- **Scheduled jobs validate at fire time:** an invalid declaration prevents the
  job from firing and logs the reason rather than silently downgrading to the
  shared principal. Denials distinguish `declared_command_mismatch` from
  `profile_allowlist`.

## How to extend

### Add an operation

1. Identify the exact stable runtime tool name and every alias/namespaced form.
2. Place it in one executable policy path (`OPEN`, `ADMIN_REQUIRED`, or an
   adapter hook returning `RESOURCE_SCOPED`). Never mark a tool `OPEN` if its
   safety depends on model prompt compliance.
3. Add any protected read domain to `_OPERATION_READABLE_DOMAIN` and add/update
   its `ToolDescriptor` in `mimir/tool_descriptors.py` (including target
   extractor and, for external sinks, `sink_payload_extractor` or explicit
   `None`). `validate_tool_descriptors()` validates this at import.
4. Wire egress paths through `SinkGate` (at the final send/edit boundary for
   harness egress).
5. For SAGA mutations, register in `_SAGA_MUTATION_OPERATIONS`, keep
   `ADMIN_REQUIRED`, add a sink mapping, call `can_write_saga()` in the handler,
   and test owner/domain scope.
6. Add catalog and runtime tests asserting `get_operation_catalog().get_decision(name)`
   resolves to the intended non-`UNKNOWN` tier, covering enforcement on/off,
   missing `AuthContext`, generic HTTP ingress, and resource arguments.

### Add a trusted service or capability

1. Register a distinct `ServicePrincipal` with canonical name, exact
   capabilities, readable domains, sink destinations, and creation path.
2. Have only the internal producer stamp `AgentEvent.service_principal`.
3. Add mandatory static triggers to `_REQUIRED_SERVICE_PRINCIPALS`. Set
   `saga_full_corpus_read=True` only when the service's workflow demonstrably
   requires cross-corpus SAGA recall (never infer it from a trigger name).
4. Map every capability's read domains and sinks, and assert
   `assert_capability_matrix_complete()` passes alongside negative tests (wrong
   canonical/trigger, `is_service=False`, non-`None` ingress, concurrent turns).

### SAGA trusted-service read inventory

| Principal | Trigger | `saga_full_corpus_read` | Notes |
|---|---|---|---|
| `scheduler` | `scheduled_tick` | `true` | Static core principal (`mimir/plugins/core.py`); runs cross-session `reflect` and scheduled maintenance ticks. |
| `heartbeat` | `scheduled_tick` (`authority_profile: heartbeat`) | `true` | Built-in scheduled trigger profile (`mimir/plugins/core.py`). |
| `synthesis` | `saga_session_end` | `true` | Session-boundary synthesis (`mimir/plugins/core.py`); emits ACL-intersected outputs. |
| `system` | `upgrade` | `false` | Owned/public plus declared domains (`mimir/plugins/core.py`). |
| Custom pollers | `poller` | `false` by default | Per-instance `poller:<name>` principals (`mimir/pollers.py`). Operator-owned and first-party shipped manifests (such as `dependency-advisory-watch`, `gmail-poller`, `social-cli`, and Cultivate's `worklink-ready-queue`, `github-activity`, `github-ci-watch`, `worklink-tool-pins`) may explicitly set `authority.saga_full_corpus_read: true`; third-party plugin manifests cannot. |

Nightly consolidation (`SagaStore.consolidate()`) partitions candidates by ACL
scope directly rather than relying on trigger-derived read scope.

### Add a resource adapter

1. Define canonical server-resolved resource identity and ownership/ACL checks.
2. Implement a classification hook returning `None` for unrelated tools and an
   `OperationDecision` for owned tools, registered in stable order.
3. Wire runtime argument evaluation directly into `ToolRegistry.authorize_tool()`
   (a bare `RESOURCE_SCOPED` classification without a runtime evaluator denies
   under enforcement).
4. Fail closed on absent adapters, parse errors, wildcards, unresolved aliases,
   and mixed-resource batches, with full tests across human tiers, services,
   HTTP ingress, shadow/enforced mode, and IFC.

## Enablement runbook

Enforcement ships default-off. A passing startup preflight is necessary but not
sufficient; complete all four steps before flipping
`MIMIR_ACCESS_CONTROL_ENFORCED=true`.

### 1. Establish readiness

- Ensure both the standard test suite and the enforced CI job
  (`tests / pytest-enforced`, which leaves `MIMIR_MODEL_SPEC` unset to exercise
  the shipped default) pass on the deployment revision.
  `tests/test_env_isolation.py::test_no_test_is_skipped_because_enforcement_is_on`
  ensures enforced runs do not pass by skipping enforcement-sensitive tests.
- Verify `<MIMIR_HOME>/state/identities.yaml` has canonical aliases and explicit
  `admin` / `user` roles for every human operator, and back it up:

```bash
uv run python - <<'PY'
import os
from pathlib import Path
import yaml

path = Path(os.environ["MIMIR_HOME"]) / "state" / "identities.yaml"
people = yaml.safe_load(path.read_text(encoding="utf-8")).get("people", [])
admins = [
    p.get("canonical") for p in people
    if "admin" in ((p.get("access") or {}).get("roles") or [])
]
assert admins, f"{path}: no admin identity configured"
print(f"{path}: admin identities verified: {admins}")
PY
```

- Verify SAGA ownership schema and audit/migrate legacy `legacy_admin` rows
  before strict enforcement:

```bash
# Confirm atoms ownership columns exist
uv run python - <<'PY'
import os, sqlite3
from contextlib import closing
from pathlib import Path

path = Path(os.environ["MIMIR_HOME"]) / ".mimir" / "saga.db"
with closing(sqlite3.connect(path)) as conn:
    cols = {row[1] for row in conn.execute("PRAGMA table_info(atoms)")}
assert {"owner_principal", "origin_domain", "visibility"} <= cols
print(f"{path}: atoms ownership columns verified")
PY

# Classify existing atom ACLs (read-only)
mimir saga-acl-inventory --db <home>/.mimir/saga.db

# Measure strict-scope recall impact against a trace
mimir saga-enforcement-replay --db <home>/.mimir/saga.db --trace <trace.jsonl> --cutover <ISO-8601>

# Dry-run or migrate attributable historical rows into a new DB copy
mimir saga-migrate-legacy-acl --source <home>/.mimir/saga.db --cutover <ISO-8601>
mimir saga-migrate-legacy-acl --source <home>/.mimir/saga.db --output <home>/.mimir/saga.migrated.db --cutover <ISO-8601> --channel-owner <channel>=<principal>
```

- Audit `get_capability_matrix_report()` against every deployed scheduled job,
  poller, synthesis, and upgrade workflow.

### 2. Validate in shadow first

Run with `MIMIR_ACCESS_CONTROL_ENFORCED=false` across representative interactive,
scheduled, poller, synthesis, upgrade, web-chat, and generic `/event` traffic.
Inspect `shadow_tool_decision` events:

- Count `would_block: true` as projected enforcement denials (`would_block: false`
  are projected permits; older records lacking the field are unclassifiable).
- `target` is the server-resolved audit target; `requested_target` is
  unvalidated, secret-scrubbed caller input retained strictly for diagnosis
  (truncated to 1,024 chars; `null` when targetless).
- Count `hard_boundary_denied` separately — these are always-on refusals that
  already blocked execution (`http_event_ingress`, `service_shell_argv_binding`,
  `maintenance_pinned_executable`, `protected_read_policy`,
  `filesystem_write_guard`, `readonly_filesystem`, `prohibited_action_guard`,
  `tool_call_budget`, and `capability_matrix_preflight`).

Investigate any unexpected unknown users, uncataloged `UNKNOWN` tools, missing
`AuthContext`, service capability/domain/sink misses, or IFC blocks before
enabling enforcement.

### 3. Pass startup preflights

Every model provider — including the shipped `codex-plus:gpt-5.6-luna` default
and `claude-code:*` — supports enforcement; no provider swap is required. Run a
staging trial with `MIMIR_ACCESS_CONTROL_ENFORCED=true` against the same
environment and policy files, confirm startup completes without
`CapabilityMatrixError`, and verify one allowed and one denied request for each
human tier, resource adapter, service principal, and configured MCP server.

### 4. Enable and monitor

Flip `MIMIR_ACCESS_CONTROL_ENFORCED=true` with a fast rollback to `false`.
Monitor denial reasons (`missing_author`, `unknown_author`,
`user_not_allowlisted`, `admin_required`, `missing_auth_context`,
`unknown_operation`, `resource_scoped`, `cross_channel_scope`,
`mcp_drift_detected`, `missing_ifc_labels`, `ifc_label_blocked:*`) and verify
scheduled, poller, synthesis, and upgrade jobs retain required reads, writes,
and egress.

Never silence an operational denial by marking a broad tool `OPEN`, granting
`admin` to a service, trusting client identity fields, or adding blanket
capabilities; fix the identity mapping, catalog entry, resource predicate, or
narrow service grant instead.

## Verification map

Primary executable specifications:

- `tests/test_access_control.py` — ingress, frozen carrier, HTTP boundary,
  concurrency, operator shell binding, and audits.
- `tests/test_tool_registry.py` — catalog, service matrix, startup preflight,
  shadow mode, and service trust checks.
- `tests/test_channel_resource_adapter.py` — argument-aware channel scope.
- `tests/test_mcp_client.py` — MCP provenance, adapters, drift, and startup
  policy checks.
- `tests/test_saga_read_authorization.py`,
  `tests/test_saga_mutation_authorization.py`, and
  `tests/test_saga_write_provenance.py` — SAGA ownership and write defense in
  depth.
- `tests/test_information_flow.py` — source labels, propagation,
  declassification, and model/harness sink gates.
- `tests/test_config_env_bool.py` and `tests/test_config_docs_complete.py` —
  boolean enforcement parsing and configuration-doc completeness.
