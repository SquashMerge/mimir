# Memory Doctor (`mimir memory doctor`)

`mimir memory doctor` runs a read-only health check across Mimir's file-memory, wiki, and SAGA surfaces without modifying any files or databases.

```bash
mimir memory doctor --home /path/to/mimir-home
mimir memory doctor --home /path/to/mimir-home --json
```

> **Explicit `--home`:** unlike `mimir run` or `mimir saga-reembed`, `mimir memory doctor --home` defaults to the current working directory and does **not** read `MIMIR_HOME`. Always pass `--home` when running outside the agent home directory.

## Checked surfaces

- **Core memory (`memory/core/`):** empty core files, missing leading `<!-- desc: ... -->` headers, undersized files, and total byte footprint.
- **Channel memory (`memory/channels/`):** real channel directories vs synthetic `scheduler:*` / `poller:*` directories, byte footprint, and channels exceeding the prompt-injection cap.
- **Issue memory (`memory/issues/`):** missing `desc` headers, oversized operational notes, and duplicate fingerprints.
- **Pending learnings (`memory/learnings-pending.md`):** backlog byte and line counts.
- **Learnings inbox (`memory/learnings-inbox/`):** pending synthesis candidate count (`info`) and reviewed receipts.
- **Indexes:** drift between on-disk `memory/INDEX.md`, `state/INDEX.md`, and `state/wiki/index.md` vs freshly rendered in-memory versions (reported, never rewritten). Also warns when the system prompt leaves out entries of `memory/INDEX.md` to stay within 30 KB.
- **SAGA database:** read-only SQLite integrity and foreign-key checks, atom counts, stream/type breakdowns, embedding coverage, orphan embeddings, triple counts, triple-embedding gaps, access-summary drift, and pending forget candidates.
- **State and wiki (`state/`, `state/wiki/`):** unexpected top-level `state/*.md` files, old open specs, wiki orphan pages, dangling wikilinks, and slug collisions.

## Status and exit codes

Overall status reflects the highest finding severity:
- `ok` — no warnings or errors (exit `0`).
- `warning` — one or more warnings, no errors (exit `0`).
- `error` — one or more errors (exit non-zero).

Warnings are diagnostic and do not fail the command by default.

## Output formats

Text mode prints a concise summary for operators. JSON mode (`--json`) emits a stable structure for dashboards and scripts:
- `status` (`ok` | `warning` | `error`)
- `severity_counts` (`error`, `warning`, `info`)
- `sections[]` (per-surface metrics)
- `findings[]` (`layer`, `check`, `severity`, `path`, `message`, `suggestion`)

## Read-only guarantee and automation

`mimir memory doctor` never forgets atoms, compacts files, deletes pages, rebuilds indexes, writes embeddings, or opens proposal PRs. The scheduled weekly introspection report embeds a compact **Memory Health** section from the same diagnostics; reserve alert-channel pings for `error` status or worsening warnings.
