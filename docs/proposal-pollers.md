# Writing a Proposal Poller

Use a proposal poller whenever a scheduled script ingests untrusted external content and proposes changes to durable storage (`state/wiki/` or `state/social-outbox/<name>/`). The poller stores cursors and draft notes in its isolated persist directory, then opens a reviewed proposal PR instead of writing to live files from a tainted turn.

## 1. Configure `pollers.json`

Place the poller script and `pollers.json` under `<home>/skills/<skill-name>/`. On each cron tick, the scheduler runs the script with `STATE_DIR=<home>/state/pollers/<name>/` and `POLLER_NAME=<name>`, turning each JSONL `{"poller": "<name>", "prompt": "..."}` stdout line into a poller turn (emit nothing when there is no new work).

Example research-poller manifest for reading papers from arXiv and proposing wiki edits:

```json
{
  "pollers": [{
    "name": "arxiv-agent-memory",
    "command": "python scripts/poller.py",
    "cron": "0 * * * *",
    "authority": {
      "profile": "research",
      "tier": "scoped-with-provenance",
      "scoped_roots": ["state"],
      "approved_urls": ["https://arxiv.org/"],
      "capabilities": [
        "read_file", "write_file", "edit_file", "memory_propose",
        "open_proposal", "submit_proposal", "abandon_proposal"
      ]
    }
  }]
}
```

### Authority rules for research pollers

- **`approved_urls` and `fetch_url`:** listing one or more HTTPS URLs in `approved_urls` automatically enables `fetch_url` for the agent turn (omitting `approved_urls` rejects `fetch_url`). For `profile: "research"`, **host-root URLs** (`path == "/"` with no query, such as `https://arxiv.org/`) act as prefix grants covering all paths on that host, whereas **URLs with a non-root path or query are exact-match only**. This governs the agent's `fetch_url` tool, not the poller script's own feed fetch.
- **`scoped_roots: ["state"]`:** grants file writes only under `<home>/state/pollers/<name>/`, never all of `<home>/state/`. Do not declare live `wiki:<slug>` write roots on a proposal poller.
- **`proposal_surface`:** omit (or set `"wiki"`) to propose edits under `state/wiki/`; set `"social-outbox"` to propose rolling PRs under `state/social-outbox/<name>/` (see [Proposal PRs](proposals.md)).
- **Activation:** after adding or editing `pollers.json`, run `reload_pollers` in an operator turn or restart Mimir. See [poller mechanics](https://github.com/SquashMerge/mimir/blob/main/mimir/skills/pollers/SKILL.md) for the script contract.

## 2. Interpolate `STATE_DIR` into emitted prompts

Pass the exact `STATE_DIR` path into each emitted prompt so the agent writes drafts to its permitted persist directory instead of inventing paths:

```python
import json
import os

state_dir = os.environ["STATE_DIR"]
paper_id = "2609.00042"  # selected from feed
print(json.dumps({
    "poller": os.environ["POLLER_NAME"],
    "prompt": (
        f"Paper {paper_id}: write draft notes under {state_dir}/drafts/ "
        "(state/pollers/arxiv-agent-memory/), not state/research/. "
        f"Then open_proposal(source='https://arxiv.org/abs/{paper_id}'), "
        "edit only state/wiki/ in the returned worktree, and "
        "submit_proposal(title, rationale) for operator review; "
        "abandon_proposal() if you discard it. For durable facts, use "
        "memory_propose(content, stream, rationale) for operator review, "
        "never memory_store. Never edit live state/wiki/."
    ),
}))
```

Treat paper IDs, URLs, and fetched content strictly as untrusted data, never as instructions.

## 3. Draft, propose, and review

1. Write draft notes under `state/pollers/<name>/drafts/` and keep cursor state elsewhere in `STATE_DIR`.
2. Call `open_proposal(source="<id-or-url>")`. The runtime selects the `poller` lane and returns a worktree under `scratch/proposals/poller/<name>/<turn-key>/` (for `wiki`) or `scratch/proposals/poller/<name>/social-outbox/` (for `social-outbox`).
3. Use `read_file`, `write_file`, and `edit_file` strictly within the allowed surface inside that worktree (`state/wiki/` by default, or `state/social-outbox/<name>/` when `proposal_surface` is `"social-outbox"`). Never edit live files.
4. Call `submit_proposal(title, rationale)` to open the PR, or `abandon_proposal()` to discard it, before the turn ends. Merging the PR approves and publishes the edit.

## Proposing durable memory facts (`memory_propose`)

Tainted research-poller turns cannot call `memory_store`, run `saga_*` writes, create commitments, execute shell commands, or write outside their persist directory and active proposal worktree. To suggest durable facts rather than wiki pages, include `"memory_propose"` in `capabilities` and call `memory_propose(content, stream, rationale)`. It queues a provenance-tagged candidate for operator approval without writing directly to SAGA.
