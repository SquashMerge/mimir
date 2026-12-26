export default {
  id: "worklink.job-wait-shell",
  async setup(ctx) {
    await ctx.shell.hook("create.before", ({ command, env, timeout }) => {
      if (env.WORKLINK_JOB_SOCKET && /^worklink-job[ \t]+wait(?:[ \t]|$)/.test(command.trimStart())) {
        // This is the native shell's resolved timeout, after defaulting and before spawn.
        env.WORKLINK_JOB_SHELL_TIMEOUT_MS = String(timeout)
      }
    })
  },
}
