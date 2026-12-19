# Proposal PRs

Proposals let an agent or research poller suggest edits to protected home surfaces (`memory/core/`, `prompts/`, `state/wiki/`, or `state/social-outbox/<poller>/`) without writing to the live files directly. Every proposal runs inside an isolated Git worktree of the home repository, passes secret scanning and conflict-marker checks, pushes a branch, and opens a pull request. **Merging the PR is operator approval** — nothing changes in the live home until the PR merges and home sync pulls it.

A configured `origin` remote on the home repository and an authenticated `gh` CLI are required. For a complete research-poller walkthrough, see [Writing a proposal poller](proposal-pollers.md).

## Proposal lanes

| Lane | Proposable surfaces | Worktree path | Branch naming |
|---|---|---|---|
| `agent` | `memory/core/`, `prompts/` | `scratch/proposals/agent/` | Lane-managed proposal branch |
| `upgrade` | `memory/core/`, `prompts/` | `scratch/proposals/upgrade/` | Upgrade proposal branch |
| `poller` (`proposal_surface: "wiki"`, default) | `state/wiki/` | `scratch/proposals/poller/<poller>/<turn-key>/` | `poller/<poller>/<slug>-<turn-hash>` |
| `poller` (`proposal_surface: "social-outbox"`) | `state/social-outbox/<poller>/` | `scratch/proposals/poller/<poller>/social-outbox/` | `poller/<poller>/social-outbox` (rolling) |

Research pollers cannot target `agent` or `upgrade` lanes and cannot propose edits to `memory/core/` or `prompts/`. To target `state/social-outbox/<poller>/` instead of `state/wiki/`, set `"proposal_surface": "social-outbox"` inside the poller's `authority` block in `pollers.json` (valid only with `profile: "research"`).

## Granting poller proposal authority

Declare the three proposal capabilities inside the operator-owned `<home>/skills/<name>/pollers.json` authority block:

```json
{
  "profile": "research",
  "tier": "scoped-with-provenance",
  "capabilities": [
    "read_file", "write_file", "edit_file",
    "open_proposal", "submit_proposal", "abandon_proposal"
  ],
  "scoped_roots": ["state"]
}
```

- `open_proposal`, `submit_proposal`, and `abandon_proposal` require `profile: "research"` and `tier: "scoped-with-provenance"` (not grantable to custom profiles).
- `scoped_roots: ["state"]` resolves strictly beneath `<home>/state/pollers/<name>/`, never all of `<home>/state/`.
- Proposal-enabled research pollers cannot declare live `wiki:<slug>` write roots.
- Omit `proposal_surface` for `state/wiki/`, or set `"proposal_surface": "social-outbox"` for the rolling outbox surface.

## Draft, inspect, submit, and revise

1. **Draft in persist storage:** write working notes under `state/pollers/<name>/` (`STATE_DIR`).
2. **Open a worktree:** call `open_proposal(source="<id-or-url>")` (omit `lane` in poller turns; the runtime selects `poller`).
3. **Edit inside the worktree:** modify only files under the lane's allowed surface inside the returned worktree — never the live home tree.
4. **Inspect before submitting:** use `proposal_diff` when available to inspect staged and unstaged worktree changes.
5. **Submit or discard:** call `submit_proposal(title, rationale)` to push and open the PR, or `abandon_proposal()` to remove the worktree and discard edits.

### Isolation, validation, and PR metadata

- **Scoped writes:** the active worktree write grant covers only the current turn's worktree (plus the poller's persist root) and expires when the worktree is removed. Complete the proposal in the same turn; orphaned worktrees are not inherited by later turns and require operator cleanup. Protected files (`.git`, `memory/core/`, `prompts/`) stay inaccessible to pollers.
- **Surface enforcement:** submitting rejects any edit, rename, staged change, untracked file, or escaping symlink outside the lane's allowed surface (`outside_surface`), leaving the worktree intact for correction.
- **Safety checks:** secret scanning and conflict-marker checks run before commit and push. If push succeeds but PR creation fails, `submit_proposal` reports `pr_open` and preserves the remote branch for recovery.
- **PR attribution:** poller PR titles start with `[research poller:<name>]` plus the source ID/URL; the PR body labels that source as untrusted attribution alongside server-owned event and turn IDs.
- **Revision turns:** when a collaborator submits a `CHANGES_REQUESTED` review on the current PR head, Mimir can run a bounded revision turn on the proposal's branch (`poller/<name>/...`) to address review feedback without granting live-home write access.
