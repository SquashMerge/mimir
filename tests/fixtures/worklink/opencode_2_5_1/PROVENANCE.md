# OpenCode 2.5.1 compatibility capture (2026-12-11)

Fresh npm installs on Linux arm64, Node 22.24.0, with isolated scratch HOME and
XDG directories, a loopback server, a random Basic password and synthetic
credentials. Registry integrity:

| Package | npm integrity |
| --- | --- |
| `@opencode/cli@2.5.1` | `sha512-vUWsKoDm+5NhctiJazpIweiMuGL0qRq/i5L7Q+/JZfYK0GOv1TFG63FlkSfbd2/gnM8F9CennMkUQ/aDo8XaMw==` |
| `feature-factory@0.15.1` | `sha512-LzrIS5fdGBqC9Egf7AS5cEloNy0avcXfTPHqidEUOXalOYOM7vo7eTvkWHS7D5tduDB/6KfWY4cgTXUx+DLPlQ==` |
| `opencode2-feature-factory@0.15.1` | `sha512-Lts6awoOPd7cV5gBBZhR8NRKb3Q2C20TO0SBx5wr0RhUPCMgK6xpLprvfPRFj8Xi7UPk0ASyO1Jc96hW/BdaXg==` |
| `claude-code-feature-factory@0.15.1` | `sha512-/iCA8PFFt9fLhT9QKzRySkESeLEUmC7wnk6WdH5FMZiW1B/3fDAZJO8lnHZQxzHiLWmUkO9gXxqdn9uzx96qiA==` |

## Observations

- [`factory-result.json`](factory-result.json) projects `/api/plugin`, `/api/agent`,
  `/api/skill`, `/api/command`, and `/api/mcp`. The actual `daemon_configuration`
  uses two exact npm specs. Factory and `devtheops.otel` register active server
  plugins, with both drivers, ten specialists, and the `/feature` command and
  skill present. A second daemon adds `plugin.use` deny-all and exact
  unversioned npm-name exceptions; both plugins still register. Telemetry is
  disabled in the generated config used here. No broad allow rule was needed.
- The generated config declares no MCP servers and disables project config
  discovery. The observed MCP list is empty, so there is no managed remote
  connection eligible for pooling. The per-server opt-out is `pool: false`
  if a deployment adds a stateful 2026-07-28 remote server. Pooling applies
  across directories with matching connection settings; it does not merge
  OpenCode session IDs, inboxes or worktrees.
- [`probe-result.json`](probe-result.json) retains the credential-free HTTP
  responses with scratch paths normalized. Session creation, closed
  environment replacement, queued `resume: false` input, inbox deletion and
  interrupt work with the current client shapes. The queued input produces
  `log.synced` and no message history. That watermark is still not execution
  evidence. The shell list and authenticated `/api/info` respond as expected.
- [`contract-review.json`](contract-review.json) retains the binary and schema
  hashes, the diff paths for the 18 Worklink operations compared to the archived
  2.3.0 OpenAPI, the credential/inbox schemas, and the native OAuth expiry
  predicate and resolver. The credential shape is unchanged; the four inbox
  variants are still user, synthetic, compaction and move. The result schema
  includes additive fields and event types, which the client already tolerates.
- [`auth-import-result.json`](auth-import-result.json) shows create, export/import,
  replacement and deletion through the credential API/CLI with no real login.
  The read-only DB check still finds a NULL `method_id` column; the method is
  in `value.methodID`. `expires: 0` round-trips and the binary's staleness
  predicate excludes it from provider-triggered refresh.

All scratch daemon processes were terminated and awaited. This capture
exercised headless registration and HTTP contracts without a provider turn,
telemetry delivery, TUI, Docker or a live deployment.

## Release review

- [2.4.4](https://opencode.ai/changelog/v2.4.4): model `session.http.request`
  hooks can supply responses, shell tool result fields changed, and archived
  sessions no longer auto-unarchive on input. Worklink uses the daemon
  control API and its own executor protocol, creates exclusive sessions, and
  does not consume model HTTP hooks or shell tool result paths.
- [2.4.5](https://opencode.ai/changelog/v2.4.5): restart preserves the input
  queue; idle moves no longer wake sessions. The client observes history on
  reconnect and never replays admission. The new implicit model fallback
  does not replace Worklink's explicit model selection.
- [2.4.6](https://opencode.ai/changelog/v2.4.6): media reading and recovery
  live in provider turns. Worklink's text admissions are unchanged.
  The resume cleanup fix is compatible with the existing interrupt and
  history/inbox quiescence checks. ACP changes do not affect this HTTP client.
- [2.5.0](https://opencode.ai/changelog/v2.5.0): the new npm-source matching
  and MCP pooling decisions are covered above. Paired sessions now survive
  until password rotation; Worklink still uses the loopback daemon Basic
  password and authenticated `/api/info` and credential endpoints.
- [2.5.1](https://opencode.ai/changelog/v2.5.1): structured content refusals,
  provider fixes, interrupted tool reporting, revert ordering and media
  migration do not change Worklink's admission protocol. The controller
  still derives lifecycle from message history and the exact session ID.

## Reproduce

Use a fresh, writable `$SCRATCH` outside the checkout:

```sh
npm install --prefix "$SCRATCH" --legacy-peer-deps --no-audit --no-fund --prefer-online @opencode/cli@2.5.1 @devtheops/opencode-plugin-otel@2.1.0 feature-factory@0.15.1 opencode2-feature-factory@0.15.1 claude-code-feature-factory@0.15.1
uv run --no-sync python tests/fixtures/worklink/opencode_2_5_1/capture.py "$SCRATCH/node_modules/@opencode/cli-linux-arm64/bin/opencode" "$SCRATCH/node_modules/opencode2-feature-factory" "$SCRATCH"
```

This updates the reduced JSON captures; complete OpenAPI and synthetic
export remain in scratch. The historical 2.4.3 fixture remains available for
comparison. Factory state/verify evidence is in
[`../feature_factory_0_15_1/PROVENANCE.md`](../feature_factory_0_15_1/PROVENANCE.md).
