# Admin UI (`/app/admin`)

The `/app/admin` console provides three sub-tabs for operators with the `admin` role: **Config** (`/app/admin`), **Users** (`/app/admin/users`), and **MCP Servers** (`/app/admin/mcp`). All `/api/v1/admin/*` endpoints require server-side admin authentication (`401` unauthenticated/keyless, `403` for non-admin users; see [Web UI authentication](web-ui-auth.md)).

---

## 1. Config tab (`GET /api/v1/admin/config`)

The **Config** tab is strictly read-only (`mutation_policy.mode = "read_only_v1"`, `mutable_fields = []`, `reveal_secret_values = false`). It returns:

- **`model`:** active `MIMIR_MODEL_SPEC`, resolved provider, model name, 1M-context flag, `ANTHROPIC_BASE_URL` presence, billing mode, usage-block flag, rate-limit capture flag, and `max_output_tokens`.
- **`schema_sections`:** typed descriptions of core model/runtime/env fields.
- **`schedules`:** jobs parsed from `<home>/scheduler.yaml`.
- **`pollers`:** registered poller definitions (falling back to poller discovery when the live scheduler is unavailable).
- **`env`:** categorized core environment variables (`core`, `model_provider`, `bridges`, `ops`, plus extra `MIMIR_*` keys) **and** manifest-declared plugin config rows (`MIMIR_PLUGIN_<NAME>_*`), reporting presence, secret flag, and redacted display value.
- **`raw_config`:** a **fail-closed allowlist** of `Config` fields (`RAW_CONFIG_ALLOWED_FIELDS`) — unclassified fields on `Config` are omitted by default rather than dumped.
- **`mutation_policy`:** nested under the `"mutation_policy"` response key:

```json
{
  "mutation_policy": {
    "mode": "read_only_v1",
    "mutable_fields": [],
    "reveal_secret_values": false,
    "reveal_path": null,
    "edit_path": null,
    "rate_limited": false
  }
}
```

### Secret redaction rules

- **Name matching:** environment or config keys whose uppercase name equals `BEARER`, ends with `_PAT`, contains `KEY`, `TOKEN`, `SECRET`, `PASSWORD`, `PASSWD`, `CREDENTIAL`, or `AUTH`, or matches `RAW_CONFIG_SECRET_FIELDS` (including `operator_alert_channel`) are redacted to `[REDACTED]`.
- **`${ENV_VAR}` references preserved:** if a secret-named string contains `${ENV_VAR}` interpolation placeholders, the placeholder name is preserved while any surrounding literal bytes are replaced with `[REDACTED]`.
- **Recursive and URL redaction:** nested structures (such as `mcp_servers`) are redacted recursively, and URL userinfo credentials (`anthropic_base_url`, `git_state_repo`) mask user/token segments (for example `https://[REDACTED]@example.com/repo.git`).

---

## 2. Users tab (`/app/admin/users`)

The **Users** tab is mutable and manages per-user web keys and DM pairing approvals:

- `GET /api/v1/admin/users` — list canonical identities, roles, key labels (never raw keys), and pending pairing requests.
- `POST /api/v1/admin/users/key` — issue a new labeled web key (raw key shown once).
- `POST /api/v1/admin/users/revoke` — revoke one labeled key or all keys for an identity.
- `POST /api/v1/admin/users/pairing/approve` and `POST /api/v1/admin/users/pairing/reject` — approve or reject pending DM pairing codes.

---

## 3. MCP Servers tab (`/app/admin/mcp`)

The **MCP Servers** tab is mutable and manages MCP server entries and per-tool authorization policies:

- `GET /api/v1/admin/mcp/servers` — list configured MCP servers, discovered tools, and active tool policies.
- `POST /api/v1/admin/mcp/servers` and `PUT /api/v1/admin/mcp/servers/{server_id}` — add or update an MCP server configuration.
- `DELETE /api/v1/admin/mcp/servers/{server_id}` — remove an MCP server.
- `PUT /api/v1/admin/mcp/tools/{tool_id}/policy` — update per-tool authorization and argument-egress policy.
