# Contained PR shell commands

> **Prerequisite:** `repo_exec` is supplied by the optional **Cultivate**
> plugin (`MIMIR_PLUGINS=cultivate`) running in Docker with the root
> `worklink-execd` service. See [Plugins](plugins.md#cultivate-optional-coding-provider).

`repo_exec(repository, pull_request, argv, timeout_s=300, heavy=False)` runs a
project command inside the active PR checkout lease (for remediation) or a
disposable snapshot (for review-only scopes):

```text
repo_exec("owner/repo", 42, ["tools/bless-fixtures"], 300)
repo_status("owner/repo", 42)
repo_diff("owner/repo", 42)
repo_commit("owner/repo", 42, ["tests/fixtures/catalog.json"], "Regenerate catalog")
```

- **Remediation (`repo.write`):** executes directly in the live PR lease (no
  snapshot copy). Edits — including partial edits from a failed or timed-out
  command — remain in the worktree for inspection; the tool never stages,
  commits, pushes, or calls GitHub.
- **Review-only (`repo.test`):** executes in a fresh disposable snapshot that is
  deleted before returning (even on failure, timeout, or cancellation). Works on
  read-only repositories as well; nothing is copied back or published.

## Execution, isolation, and heavy admission

Execution goes through the root-owned `worklink-execd` service
(`launch_repo_exec` for live leases, `launch_review_exec` for snapshots) with a
pinned checkout FD and `contained_process_tree` teardown:

- Drops to the `worklink` UID/GID, clears supplementary groups and Linux
  capabilities, and runs with a fresh per-command HOME.
- Never forwards controller secrets (`GH_TOKEN`, `GITHUB_TOKEN`, agent home,
  forge credentials, or relay tokens); credential env vars and home projections
  are refused.
- Confines writes via Landlock to the worktree, fresh worker HOME, and validated
  toolchain/cache directories (`.git` and lease metadata stay controller-owned
  and protected). Network sockets (such as `sccache`) remain permitted.
- Reclaims worker-created files back to agent ownership via no-follow FD walks
  after retiring all descendants so the agent can stage and commit them.
- Inherits validated `backends.opencode.test_env` and deployment `sccache`
  settings (`test_env` wins on conflict). Timeout is capped by the largest
  declared repository suite timeout (1,800 seconds if none are declared), and
  stdout/stderr excerpts are scrubbed before truncation.
- **Concurrency:** default (`heavy=False`) calls serialize only on the matching
  lease. Pass `heavy=True` for builds and tests to acquire the shared host
  heavy-run lease (`MIMIR_HEAVY_LOCK_HELD=1` is passed to child commands so
  nested helpers do not double-queue).

## Authorization and protocol

- Live execution requires `repo.write`; review execution requires `repo.test` on
  a review-only scope. Both require author attestation and a host-issued grant
  bound to the exact scope, lease, and turn nonce.
- Retained factory scopes, inspection-only scopes, synthesis turns
  (`saga_session_end`), and turns with untrusted active ingest are refused even
  when global enforcement is off. Authority is rechecked after queueing and
  snapshot creation.
- Completion events (`repo_exec`) log scrubbed argv, exit code, duration, byte
  counts, and SHA-256 digests — never raw output text.
- Controller and executor enforce a matching `EXECUTOR_PROTOCOL_IDENTITY`
  (currently `worklink-executor-v34-factory-build-outputs` in
  `plugins/cultivate/mimir_cultivate/worklink/worker_client.py`); rebuild and
  restart the executor image together with controller updates or calls fail
  closed.
