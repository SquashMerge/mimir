export default {
  id: "worklink.job-wait-shell",
  async setup(ctx) {
    await ctx.shell.hook("create.before", ({ env, timeout }) => {
      if (env.WORKLINK_JOB_SOCKET) {
        // All commands in this shell share one budget, including waits after
        // another command. Keep the resolved timeout as an independent cap.
        env.WORKLINK_JOB_SHELL_TIMEOUT_MS = String(timeout)
        if (Number.isSafeInteger(timeout) && timeout > 0) {
          env.WORKLINK_JOB_SHELL_DEADLINE_MS = String(Date.now() + timeout)
        } else {
          delete env.WORKLINK_JOB_SHELL_DEADLINE_MS
        }
      }
    })
  },
}
