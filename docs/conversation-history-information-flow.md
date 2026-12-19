# Conversation-history offload provenance

When a turn's context grows past the summarization threshold, DeepAgents'
`SummarizationMiddleware._offload_to_backend` and `_aoffload_to_backend`
(wrapped in `mimir/_deepagents_summarization.py`) append evicted messages
(excluding earlier summaries) to
`/conversation_history/{turn_id}/{session_id}.md`. `config.DEFAULT_FOLDERS`
permits those middleware writes, but write permission does **not** establish
content trust.

## File-tool reads during a turn

`_filesystem_read_trust_anchor` excludes `conversation_history` from
`_SELF_AUTHORED_FILE_ROOTS`, so its home-path label is always **untrusted
`active_ingest`**, even for turns whose messages were all trusted. There is no
trust raise or path-anchor override. Original trusted sources remain attached in
provenance metadata, but cannot declassify the filesystem path. Admins may read
the directory; the non-admin protected-read boundary normally blocks this home
subtree before returning content.

- `read_file`/`aread`, `grep`/`agrep`, and `glob`/`aglob` publish resolved paths
  via `readonly_backend._publish_read_paths`. The backend attaches the untrusted
  home label plus any matching original-source sidecar record, and `BudgetGate`
  merges the capture via `classify_protected_result` into live IFC state.
- `ls`/`als` listings and directory metadata remain untrusted home content.
  Unlabeled native-file results fall back to incomplete provenance (never
  trusted).
- A completed turn's offload directory is wiped at turn end, so later turns have
  no history bytes left to read from that turn.

### Sidecar provenance records

Offload snapshots capture `ifc_state.current` (not ingress-only
`auth.ifc_labels`), so web, MCP, and poller sources read mid-turn are preserved.
Appends union existing bytes' earlier sources; an unknown prefix or a mismatch
between the expected and returned path adds an untrusted filesystem source.

The wrapper hashes the bytes passed to a successful write (or the observed
download plus exact edit) rather than re-reading disk later, so any external
writer invalidates the sidecar. Async snapshotting, hashing, and atomic sidecar
writes run in worker threads and are non-fatal: any failure preserves the
upstream offload and invalidates the sidecar best-effort, so later reads fail
closed as untrusted.

Sidecars live under `.mimir/conversation_history_labels/` (outside file-tool
writable roots). A valid sidecar requires version 1, nonempty complete sources,
an exact content digest, a non-symlink path, and a direct parent under
`<home>/conversation_history` (or its `{turn_id}` subdirectory). Missing, stale,
malformed, or incomplete sidecars contribute no original sources while the
untrusted home label still applies; owner attestations are never synthesized.

This storage is server-owned **relative to file tools**, not a cryptographic
boundary: an authorized `shell_exec` in a clean turn could delete or forge a
sidecar. Deletion fails closed, and even a forged sidecar never raises path
trust above untrusted `active_ingest`.

## Shell read-back: accidental-read protection

Offloads, evicted large results, and fetched response bodies are isolated inside
per-turn subdirectories and wiped on turn completion, failure, or cancellation;
crashed-turn leftovers are swept on startup. DeepAgents' `HumanMessage` eviction
and inline-media offloads still use shared `conversation_history/` paths, which
are also swept on startup and covered by the shell classifier below.

- The first startup after upgrade purges pre-existing shared bytes whose origin
  turn cannot be established. Operator-owned `triage-dropped.jsonl` is
  preserved.
- A home `.ignore` file keeps `rg` from unqualified searches of
  `conversation_history/`, `logs/`, `messages/`, and `state/pollers/` (this also
  affects admin file-tool `grep` when backed by `rg`; the non-admin Python
  fallback does not read `.ignore`).
- Unsafe symlinks and unreadable sweep subdirectories are skipped with a warning
  rather than followed or allowed to block startup.
- Startup draft cleanup applies only to installed pollers whose manifests grant
  research proposal capabilities; other poller `drafts/` directories are
  untouched. Late tool threads cannot allocate a turn store after cleanup closes
  the turn context.

### Shell taint classifier

For persistent files (including turn logs and Worklink logs), synchronous and
asynchronous `shell_exec` classify output as untrusted **`active_ingest`** when
the command text names any of these path components: `turns.jsonl`,
`events.jsonl`, `chat_history.jsonl`, `triage-dropped.jsonl`,
`conversation_history`, `logs/` (including `/logs`), `messages/` (including
`/messages`), or `worklink-ready-queue`. Bare prose words like `logs` or
`messages` do not trigger it.

Recursive search classification uses a lexical pipeline-segment check:

- `rg` and `ag` are treated as recursive; `grep`/`egrep`/`fgrep` match `-r`/`-R`
  (including bundled flags), `--recursive`, `-d recurse`, and
  `--directories=recurse`. Patterns and option values are not treated as path
  operands.
- A recursive search taints when an operand (or implicit cwd) is `<home>`, an
  ancestor, or anywhere under `<home>` outside the self-authored roots
  (`memory/`, `docs/`, `skills/`, `prompts/`, `.mimir_builtin_skills/`).
  `state/` is intentionally excluded because it holds poller data.
- `$MIMIR_HOME`, `${MIMIR_HOME}`, `$HOME`, `${HOME}`, and `~` expand to agent
  home for this check; simple `cd` chains update lexical cwd; unrelated segments
  such as `echo ~` do not widen a checkout-local search.
- A cwd inside any named content store taints ordinary reads too. Omitted cwd
  resolves through the shell default/session cwd helper.

The shell command still executes, and the standard tainted-turn write veto then
applies to subsequent mutations. This classifier guards against accidental reads
by a clean-turn model — it is not a full shell parser, OS sandbox, or log
redactor against a deliberate bypass.
