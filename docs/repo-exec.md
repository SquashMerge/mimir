# In-place PR remediation commands

`repo_exec(repository, pull_request, argv, timeout_s=300)` runs project argv
directly in the active PR checkout lease. For example:

```text
repo_exec("owner/trellis", 1478, ["tools/bless-mcp-fixtures"], 300)
repo_status("owner/trellis", 1478)
repo_diff("owner/trellis", 1478)
repo_commit("owner/trellis", 1478, ["tests/fixtures/mcp/catalog.json"], "Regenerate MCP catalog")
```

Unlike `repo_test`, there is **no snapshot or execution copy**. Edits, including
partial edits from a failed or timed-out command, remain for inspection. The tool
does not stage, commit, push, or instantiate a forge client.

## Execution and ownership

Execution uses the existing root-owned Worklink executor job service, with
`launch_repo_exec`, a pinned checkout FD and `contained_process_tree` retirement.
It drops to the `worklink` uid, clears supplementary groups/capabilities, and uses
a fresh per-command home. No controller environment is inherited: in particular
`GH_TOKEN`, `GITHUB_TOKEN`, agent home/config, forge credentials and job/relay
capabilities are not forwarded. The executor additionally refuses credential
environment variables and home projections for this operation.

The live-lease ownership boundary is shared with `repo_format`: the executor
normalizes worktree files to agent ownership and the `worklink` group with group
write, and directories to setgid/group-write. `.git` and lease metadata remain
agent-only. Landlock confines writes to the worktree, fresh worker home and
operator-configured toolchain/cache directories; the protected `.git` directory
cannot be replaced. Unlike formatting, project execution permits network sockets,
including sccache. After descendant retirement, FD-based, no-symlink-following
reclamation returns worker-created replacements to agent ownership and writable
modes, even if the command created private files/directories. The agent can then
stage and commit both rewritten tracked files and new generated files.

`worklink.yaml`'s validated `backends.opencode.test_env` supplies the same
toolchain settings used by builders. Deployment sccache settings are inherited,
with explicit test_env values taking precedence. The requested run timeout is
capped at the largest declared repository suite timeout (1800 seconds when
there are no declared suites). Each stream has the existing bounded capture
limit; returned stdout/stderr excerpts are capped and scrubbed before truncation.

Admission uses the installed shared heavy-lease helper and Worklink local job
scheduler, not repository-controlled helper code. Queueing has a separate bound.
The lease stays held through command-tree retirement. Commands receive
`MIMIR_HEAVY_LOCK_HELD=1` so compatible nested helpers execute directly.

## Authorization

The operation requires `repo.write`, author attestation and the host-issued grant
bound to the exact scope, lease identity and turn nonce. It is not granted to
retained factory scopes or standing review/inspection-only scopes. Synthesis
(`saga_session_end`) and untrusted-ingest turns are refused even with enforcement
disabled; authority is rechecked after queueing. Interrupted merges are allowed
only with matching same-turn recovery evidence; foreign merges and rebases are
refused. Completion events named `repo_exec` record scrubbed argv, exit code and
duration.

The controller and executor protocol is now `worklink-executor-v25-repo-exec`.
Deployments must rebuild/restart the executor image alongside this update; stale
images fail closed. Operator validation on the published PR is separate from
the focused local tests.
