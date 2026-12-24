- `mimir cultivate setup` can move the agent of an existing Codex deployment with OpenCode
  builders to a `claude-code:*` model and back. The builders keep their daemon, login and
  model; the new `MIMIR_WORKLINK_MODEL_SPEC` sets their model independently of the agent's.
  Deployments on a provider API key cannot switch, and those with Claude Code builders
  still need a `claude-code:*` model.
- A failed `mimir cultivate setup` no longer leaves new Saga models for the restarted agent,
  and a missing Codex login is reported before the running agent is stopped.
