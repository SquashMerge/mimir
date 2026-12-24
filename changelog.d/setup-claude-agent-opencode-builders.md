- `mimir cultivate setup` can move the agent of an existing Codex deployment with OpenCode
  builders to a `claude-code:*` model and back. The builders keep their daemon, login and
  model; the new `MIMIR_WORKLINK_MODEL_SPEC` sets their model independently of the agent's.
  Deployments on a provider API key cannot switch, and those with Claude Code builders
  still need a `claude-code:*` model.
- `mimir cultivate setup` completes its checks before it changes Saga models, skills or the
  owner's web key, so a refused run restarts the agent with its old ones. After a failed or
  interrupted run it works again with any Saga model, with and without `--force`.
- A missing Codex login is reported before the running agent is stopped.
