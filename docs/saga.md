# SAGA Recall Health and Offline Re-Embedding

SAGA runs in-process inside Mimir (`<home>/.mimir/saga.db`). Use the SAGA dashboard to monitor embedding dimension health, and use `mimir saga-reembed` to repair mismatched or `NULL` embedding dimensions offline.

## Monitor recall health (`/api/v1/saga?view=stats`)

Atom and session vector indexes use the active embedding provider's live dimension. Vectors with incompatible dimensions do not block startup or recall: matching vectors remain searchable, incompatible vectors are counted and logged once per index kind per process, and full-text search (FTS) plus session recency remain active for excluded records.

Inspect `embedding_health` in the SAGA dashboard (`/app/saga`) or via `GET /api/v1/saga?view=stats` (legacy compatibility alias: `/api/saga?view=stats`):

- Target dimension and per-dimension distributions.
- `excluded_from_recall` counts for live atoms and embedded sessions (including malformed lengths and unknown dimensions).
- Provider unavailability reports as unknown rather than zero exclusions, and cold local `sentence-transformers` models are not loaded just for dashboard health.
- Database `ready` reflects SQLite readability, separate from embedding health.

## Repair stale dimensions (`mimir saga-reembed`)

`mimir saga-reembed` is an **offline** repair command that re-embeds existing rows whose recorded dimension differs from the active provider's live `dimensions()` or is `NULL`. It covers:

- `embeddings` for non-tombstoned atoms (content embedded in passage mode);
- `sessions.embedding` for sessions with non-empty summaries;
- `triples.embedding` when the `triples` table exists and contains embedded triples.

### When to use `mimir saga-reembed` vs `mimir reindex`

- Use **`mimir saga-reembed`** to repair mismatched or `NULL` dimensions in SAGA offline (loads `<home>/.env`, skips rows already matching the target dimension, repairs atoms, sessions, and embedded triples).
- Use **`mimir reindex --target both --apply`** when switching between two models with the **same dimension** or when you also need to rebuild Mimir's `file_search` index (see [Non-Docker guide §3](mimir-nondocker-guide.md#3-configure-embeddings-and-re-index-after-changes)).

### Repair procedure

1. **Stop Mimir** and any other writer using `saga.db`. Disable automatic restarts/watchdogs during maintenance, and back up `saga.db` using SQLite's backup tooling (including committed WAL data).
2. Confirm the intended embedding provider and credentials in `<home>/saga.toml` and `<home>/.env` (or process env).
3. Preview the active provider, model, target dimension, and stale counts (opens SQLite read-only; makes no embedding calls):

```sh
mimir saga-reembed --home /path/to/mimir-home --dry-run
```

4. Verify the reported provider is what you expect (a missing API key triggers fallback to local ONNX), then apply:

```sh
mimir saga-reembed --home /path/to/mimir-home --batch-size 50 --batch-delay 1
```

5. Restart Mimir with the same configuration so its in-memory atom and session vector indexes rebuild, then re-enable watchdogs.

### Operational behavior and limits

- **Home & config resolution:** `--home` → `MIMIR_HOME` → current directory. `<home>/.env` supplies defaults without overriding exported env vars; `SAGA_CONFIG` overrides `<home>/saga.toml`. Relative `[storage] db_path` resolves under `<home>/.mimir/` (default `<home>/.mimir/saga.db`). A missing DB is an error. On a live deployment checkout, run the installed `mimir` binary rather than `uv run` / `uv sync`.
- **Batching & resumability:** processes at most `--batch-size` rows per provider call (default `50`), clipping input to `[embedding] max_input_chars` (default `2000`), sleeping `--batch-delay` seconds (default `0`) between calls. Every returned vector's count, dimension, finiteness, and float32 serialization is validated before committing the batch. Interruptions leave prior batches committed; rerunning skips already-matching rows without touching timestamps or provenance.
- **Scope & exit codes:** does **not** migrate same-dimension models, create absent embeddings, or alter `file_search` indexes, ACLs, or atom/session metadata. Tombstoned atoms are skipped. Stale sessions with missing or whitespace-only summaries are reported as unrepaired; apply exits `1` if `atoms_unrepaired` or `sessions_unrepaired` is non-zero after repair (dry-run reports counts without exiting non-zero). Restore missing summaries from an authoritative source and rerun.
