# CLI Reference (`mimir`)

Both `mimir` and `mimir-agent` invoke the same entrypoint (`mimir.entrypoint:main`). Core commands work without plugins; `mimir cultivate`, `mimir worklink`, and `mimir opencode-bootstrap` are available when `mimir-cultivate` is installed (operator commands such as `mimir cultivate setup` and `mimir plugins list` work without setting `MIMIR_PLUGINS`).

Arguments in square brackets are optional and all others are required. `(A \| B)` means exactly one of the two, and `[A \| B]` at most one. Run any command with `--help` for its authoritative description.

---

## Core setup, runtime, and deployment

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir setup` | `[--home DIR] [--embedding PRESET] [--model SPEC] [--subscription] [--restore-docs]` | Initialize or refresh an agent home (directories, skills, `scheduler.yaml`, `.env`, `MIMIR_API_KEY`, seeded docs). Refuses bare `mimir setup` inside an unrelated git repo without `--home`. |
| `mimir run` | `[--home DIR]` | Start the Mimir server (requires `--home` or `MIMIR_HOME`). |
| `mimir scaffold-docker` | `[--home DIR] [--service-name NAME] [--web-port PORT] [--mode workspace\|pypi] [--extras CSV] [--uv-extras CSV] [--worklink-host opencode\|claude_code] [--opencode\|--no-opencode] [--all-installed]` | Generate or update `Dockerfile`, `compose.yml`, `compose.env`, and `start.sh` in a home directory. Refuses Cultivate in `--mode pypi` (use `mimir cultivate setup`). |
| `mimir update` | `[--check] [--apply] [--pre]` | Check PyPI for newer `mimir-agent` releases or apply an upgrade (`--pre` includes prereleases). |
| `mimir plugins list` | `[--json]` | Inspect installed `mimir.plugins` metadata and active `MIMIR_PLUGINS` selection without importing disabled plugins. |
| `mimir plugins dockerfile` | `[--stage STAGE] [--all-installed]` | Print plugin Docker build contributions for image assembly. |

---

## Identities, credentials, and web auth

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir identities list` | `[--home DIR]` | List canonical identities, aliases, roles, key labels, and pending pairings. |
| `mimir identities add` | `[--home DIR] --canonical NAME --alias PLATFORM:ID [--display-name NAME] [--notes TEXT]` | Add or update an identity alias in `state/identities.yaml`. |
| `mimir identities remove` | `(--alias PLATFORM:ID \| --canonical NAME) [--home DIR]` | Remove an alias or canonical identity entry. |
| `mimir identities resolve` | `AUTHOR [--home DIR]` | Resolve a raw platform author string to its canonical identity. |
| `mimir identities approve-pairing` | `(IDENTITY \| --code CODE) [--home DIR] [--admin]` | Approve a pending DM pairing request. |
| `mimir identities issue-key` | `CANONICAL [--home DIR] [--label LABEL] [--admin \| --rotate-only]` | Issue a labeled per-user web/ACP key (printed once; `--rotate-only` revokes all prior keys first). |
| `mimir identities revoke-key` | `CANONICAL [--home DIR] [--label LABEL]` | Revoke one labeled key (or all keys if `--label` is omitted). |
| `mimir regenerate-api-key` | `[--home DIR]` | Rotate `MIMIR_API_KEY` in `<home>/.env` and print the new value. |
| `mimir verify-cred` | `NAME` | Run the registered verification probe for one credential (e.g. `GITHUB_TOKEN`). |
| `mimir verify-creds` | `[--type A\|B\|C\|D]` | Run all registered credential probes, optionally filtered by rotation type. |
| `mimir rotate` | `--env NAME [--from-file PATH] [--service NAME] [--deployment-dir DIR] [--no-recreate]` | Atomically update one env var in `compose.env`, recreate the container, verify, and roll back on failure (see [Credentials](credentials.md)). |

---

## Memory, SAGA, and wiki maintenance

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir memory doctor` | `[--home DIR] [--json]` | Read-only health check across file memory, wiki, indexes, and SAGA (`--home` defaults to cwd, ignoring `MIMIR_HOME`; see [Memory doctor](memory-doctor.md)). |
| `mimir memory open` | `[--home DIR] [--lane agent\|upgrade]` | Open a proposal worktree under `scratch/proposals/` for `memory/core/` + `prompts/`. |
| `mimir memory submit` | `[--home DIR] [--lane agent\|upgrade] --title TITLE --rationale TEXT` | Commit, push, and open a PR for the active proposal worktree. |
| `mimir memory abandon` | `[--home DIR] [--lane agent\|upgrade]` | Discard the active proposal worktree without opening a PR. |
| `mimir memory status` | `[--home DIR] [--lane agent\|upgrade]` | Inspect open proposal worktrees. |
| `mimir memory proposals list` | `[--status pending\|all]` | List queued memory proposals (`memory_propose`). |
| `mimir memory unforget` | `--db PATH (--ids ID... \| --reason REASON)` | Restore explicitly forgotten (tombstoned) SAGA atoms. |
| `mimir reindex` | `[--home DIR] [--target TARGET] [--apply] [--batch-size N]` | Re-embed SAGA live atoms and/or the `file_search` index (dry-run by default; pass `--apply` to write). |
| `mimir saga-reembed` | `[--home DIR] [--batch-size N] [--batch-delay SEC] [--dry-run]` | Offline dimension repair for stale/NULL SAGA atom, session, and triple embeddings (see [SAGA maintenance](saga.md)). |
| `mimir verify-index` | `[--db index\|saga] [--home DIR]` | Verify SQLite, FTS5, and embedding-dimension integrity of the file-search and SAGA databases. |
| `mimir migrate-memory` | `--source PATH --dest PATH [--force]` | One-way migration of a legacy `saga.db` or MSAM snapshot to `mimir.saga.db`. |
| `mimir saga-acl-inventory` | `--db PATH [--include-tombstoned]` | Read-only classification of SAGA atom ACLs by persisted writer-path evidence. |
| `mimir saga-enforcement-replay` | `--db PATH --trace PATH --cutover ISO` | Measure strict-scope recall differences from a privileged replay trace. |
| `mimir saga-migrate-legacy-acl` | `--source PATH [--output PATH] --cutover ISO [--channel-owner CH=PRINCIPAL]` | Migrate attributable legacy SAGA atom ACL rows onto a new DB copy (omit `--output` for dry-run). |
| `mimir wiki backlinks` | `[--home DIR]` | Walk `state/wiki/` and generate `orphans.md`, `dangling-links.md`, and `backlinks-index.md`. |

---

## Skills, reflection, feedback, and diagnostics

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir skills list` | `[--home DIR]` | List bundled and installed skills in a home. |
| `mimir skills list-optional` | `[--home DIR]` | List packaged optional skills available to install. |
| `mimir skills install` | `(NAME [--force] [--restore] \| --forge FORGE) [--home DIR] [--configure] [--reconfigure] [--no-smoke-test]` | Install or restore an optional or plugin skill into `<home>/skills/`. |
| `mimir skills configure` | `(NAME \| --all) [--home DIR] [--reconfigure] [--no-smoke-test]` | Run interactive or smoke-checked skill configuration. |
| `mimir skills update` | `[NAME \| --all] [--apply] [--diff] [--force] [--home DIR] [--optional-skills-root DIR]` | Inspect or apply updates to installed optional skills. |
| `mimir skills accept` | `(SKILL [--file PATH]... \| --list \| --clear SKILL) [--home DIR] [--optional-skills-root DIR]` | Record accepted local overrides for skill files. |
| `mimir skills required-extras` | `[--home DIR] [--as-uv-flags]` | Print optional package extras required by installed skills. |
| `mimir skills catalog` | `[--out PATH] [--skills-root DIR] [--strict]` | Generate or validate a skill catalog. |
| `mimir stats` | `[--home DIR] [--tools] [--egress-shadow [--since ISO]]` | Print recent cost, token, and cache hit stats (`--tools` adds 7d tool call/error counts; `--egress-shadow [--since]` reports egress veto shadow would-blocks). |
| `mimir loops` | `[--home DIR]` | Print feedback-loop inventory and last-fire status. |
| `mimir viability-report` | `[--home DIR] [--collapse-window-days N] [--curation-window-days N] [--no-write]` | Generate collapse-detection and curation-rate viability report under `state/reports/`. |
| `mimir reflection most-retrieved` | `[--days N] [--count N] [--channel CH] [--contributed-only] [--trend improving\|stable\|weakening\|stale]` | List most frequently retrieved SAGA atoms. |
| `mimir reflection introspection-report` | `[--days N] [--output PATH] [--emit-algedonic] [--health-threshold FLOAT] [--home DIR]` | Generate behavioral and memory-health introspection report. |
| `mimir reflection list-pending` | `[--json] [--home DIR]` | List pending proposals in `state/proposed-changes.md`. |
| `mimir reflection mark-applied` | `ID_MATCH [--home DIR]` | Mark a pending proposed-changes entry as applied. |
| `mimir reflection resolve` | `DECISION_STRING [--home DIR]` | Record a resolution decision on pending proposed changes. |
| `mimir reflection audit` | `[--weeks-back-min N] [--weeks-back-max N] [--window-days N] [--home DIR]` | Run before/after audit on recently applied proposals. |
| `mimir feedback mark-resolved` | `--type TYPE --reason TEXT [--pattern REGEX] [--resolved-at ISO] [--dry-run] [--home DIR]` | Mark matching algedonic feedback items resolved. |
| `mimir feedback emit` | `EVENT_TYPE [KEY=VALUE...] [--home DIR] [--json-values]` | Append a structured event to `logs/events.jsonl` from the CLI. |
| `mimir predictions {add,list,review,mark,stats}` | See `mimir predictions <subcommand> --help` | Track, list, review, grade, and summarize operational calibration predictions. |
| `mimir commitments {list,add,complete,snooze,dismiss,trim}` | See `mimir commitments <subcommand> --help` | Manage durable commitments stored in the agent home. |
| `mimir watchdog` | `[--home DIR] [--interval SEC] [--stale-after SEC] [--once] [--restart-on-stale] [--restart-grace SEC]` | Out-of-process liveness watcher for `.mimir/liveness.json` (see [Liveness watchdog](watchdog.md)). |
| `mimir notify-restart` | `[--unit NAME] [--detail TEXT]` | Send a one-shot failure/restart alert via `NTFY_TOPIC` / `MIMIR_WATCHDOG_WEBHOOK_URL` (for systemd `OnFailure=`). |

---

## ACP client and relay (`mimir acp`)

See [ACP integration and Mimir Hands](acp.md) for workflows and security boundaries.

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir acp` | `[--profile PROFILE]` | Start the local stdio ACP proxy connecting a stock editor to a running Mimir daemon. |
| `mimir acp profile add-local` | `NAME --home DIR` | Register a local Unix-socket daemon profile. |
| `mimir acp profile add-ssh` | `NAME --home DIR --ssh-host HOST --ssh-user USER [--ssh-port PORT] --identity-file PATH --known-hosts-file PATH` | Register a public-key SSH relay profile. |
| `mimir acp profile list` / `remove` / `set-timeout` | `list` \| `remove NAME` \| `set-timeout NAME SECONDS` | List, delete, or adjust connect/request timeouts on saved profiles. |
| `mimir acp credential add` / `replace` / `remove` / `list` | `add NAME` \| `replace NAME` \| `remove NAME` \| `list` | Store, replace, remove, or list profile keys in the native OS keychain (`mimir.acp`). |
| `mimir acp relay` | `--home DIR` | Server-side stdio-to-Unix-socket relay invoked over SSH. |

---

## Cultivate and Worklink commands (`mimir-cultivate`)

Available when the optional `mimir-cultivate` package is installed (see [Plugins and Cultivate setup](plugins.md) and [Code-building pipeline](code-building-pipeline.md)).

### `mimir cultivate`

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir cultivate setup` | Interactive or unattended flags (`--repo`, `--branch`, `--model-spec`, `--mimir-version`, `--worklink-gate`, `--tracker`, `--heavy-lock-dir`, `--no-start`, `--force`, etc.; run `mimir cultivate setup --help` for the full flag list) | Generate and verify a pinned PyPI Docker deployment for a Cultivate coding agent. |
| `mimir cultivate pr-lease recovery list` | — | List captured PR checkout recovery bundles. |
| `mimir cultivate pr-lease recovery restore` | `BUNDLE_ID [--unverified]` | Restore a captured PR checkout recovery bundle. |
| `mimir cultivate pr-lease recovery discard` | `TARGET_ID` | Discard a captured recovery bundle or lease target. |
| `mimir cultivate pr-retirement {list,migrate,rollback}` | — | Inspect, migrate, or roll back legacy PR write-path retirement (`MIMIR_PR_WRITE_RETIREMENT`). |

### `mimir worklink` and compatibility commands

| Command | Arguments & options | Purpose |
|---|---|---|
| `mimir worklink run` | `ISSUE_ID [--backend NAME] [--dry-run] [--home DIR] [--repo PATH] [--test-command CMD] [--base BRANCH] [--reattach] [--autonomous]` | Execute a single Worklink leaf attempt. |
| `mimir worklink run-epic` | `ISSUE_ID [--home DIR] [--expected-signature S] [--expected-occurrence N] [--expected-run-id ID] [--expected-attempt N] [--expected-session ID] [--repo PATH] [--autonomous]` | Execute or resume a feature-factory epic run. |
| `mimir worklink status` | `[ISSUE_IDS...] [--home DIR] [--json]` | Inspect active and recent Worklink issue/factory runs. |
| `mimir worklink config-describe` | `[--home DIR] [--deployment DIR [--github-token-file PATH]]` | Print effective Worklink config, project tools, and build-output retention settings. |
| `mimir worklink grant-attempt` | `ISSUE_ID --reason TEXT [--home DIR]` | Grant an additional claim attempt beyond `defaults.max_claim_attempts`. |
| `mimir worklink stop` | `ISSUE_ID [--home DIR]` | Cancel the verified active Worklink session or worker for an issue. |
| `mimir worklink release-publication` | `ISSUE_ID --attempt N --reason TEXT [--from-ci-wait \| --no-pr] [--home DIR]` | Publish or release a completed build attempt. |
| `mimir worklink reconcile-ci-checkpoint` / `reconcile-admission` | `ISSUE_ID [--home DIR]` (`reconcile-ci-checkpoint` also accepts `[--recover-transient-block REPO_PATH]`) | Reconcile retained CI checkpoint or admission state for an issue. `--recover-transient-block` restores a CI wait that an earlier version blocked after a transient GitHub read failure. |
| `mimir worklink codex-reconcile` | `--adopt-agent-account` (required) | Move the OpenCode daemon to the agent's current ChatGPT account after a re-login; run as the `mimir` controller (see [Credentials](credentials.md#cultivate-opencode-2-daemon-credential-reconciliation)). |
| `mimir worklink clear-leaf-state` | `ISSUE_ID --worker-id ID [--home DIR]` | Clear stale leaf execution state. |
| `mimir worklink archive-factory-run` | `ISSUE_ID [--home DIR]` | Archive a completed or abandoned factory run. |
| `mimir worklink clear-incident` | `ISSUE_ID --reason TEXT [--signature S] [--occurrence N] [--home DIR]` | Clear a recorded incident latch. |
| `mimir worklink release-session` / `resume-session` / `rearm-session` | `ISSUE_ID --attempt N --confirm-quiescent [--home DIR]` (`resume`/`rearm` also accept `[--daemon-restarted] [--sync-base]`) | Recover or release a detached OpenCode daemon session. |
| `mimir worklink clear-factory-runtime` | `ATTEMPT --confirm-quiescent [--home DIR]` | Clear retained factory runtime state for an attempt. |
| `mimir worklink emit-work-item` | `ISSUE_ID` | Emit the resolved work-item JSON payload for an issue. |
| `mimir worklink pr-drain` | `[--home DIR] [--repo PATH]` | Run one admitted PR remediation (normally started by the ready-queue poller). |
| `mimir opencode-bootstrap` | `[--home DIR]` | Compatibility helper printing current daemon login instructions. |
