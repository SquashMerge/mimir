- `mimir cultivate setup` can move the agent of an existing deployment with OpenCode
  builders to a `claude-code:*` model and back. The builders keep their daemon, login and
  model; the new `MIMIR_WORKLINK_MODEL_SPEC` sets their model independently of the agent's.
  Deployments with Claude Code builders still need a `claude-code:*` model.
