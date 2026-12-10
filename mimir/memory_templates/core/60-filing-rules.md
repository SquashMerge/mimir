<!-- desc: filing boundaries for memory and state -->
# Filing Rules

- **Core and prompts:** Change `memory/core/` and `prompts/` through
  `open_proposal` / `submit_proposal`; the operator's merge approves the
  change. Live core is read-only and loads every turn, so use it only for
  durable context every turn needs.
- **Channel memory:** Store concise facts for one real channel in top-level
  `memory/channels/<id>/*.md`. Files load in lexical order, capped at ~8 KB,
  so excess text crowds out later facts. Synthetic channels (`scheduler:*`,
  `poller:*`) do not load channel memory. Keep episodic detail in SAGA.
- **Candidate learnings:** Synthesis creates new files in
  `memory/learnings-inbox/`; reflection owns `memory/learnings-pending.md`
  and reviews and archives inbox entries. Keeping these paths separate
  preserves the review queue and prevents unreviewed promotion to core.
- **Indexes:** `memory/INDEX.md`, `state/INDEX.md` and `state/wiki/index.md`
  are generated; direct edits are overwritten. Give indexed files a
  first-line `<!-- desc: ... -->` so they can be found. Reserve
  `memory/issues/` for recognizable operational failure modes: their
  descriptions cost prompt space on every turn.
- **State:** Keep verbatim sources with provenance in append-only
  `state/raw/` so citations remain stable. Append to the wiki ingest log;
  file synthesis in `state/wiki/` and active design in `state/spec/`.
  Reserve top-level `state/` for registered artifacts and managed files
  so their readers can find them.

Use the memory or wiki skill for filing examples and retrieval.
