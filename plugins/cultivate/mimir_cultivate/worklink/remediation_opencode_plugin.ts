import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { createConnection } from "node:net";
import { isAbsolute, join } from "node:path";

const broker = "worklink_remediation_job";
const agent = "worklink-remediation";
const sessionID = /^ses_[a-zA-Z0-9_-]{1,128}$/;
const operations = ["list_files", "read_file", "apply_patch", "diff", "run_suite", "commit", "builder_complete"];
const denied = () => new Error("Worklink remediation action refused");

export default {
  id: "worklink.remediation",
  async setup(ctx) {
    const { directory, enrollments, socket, generation } = ctx.options;
    if (![directory, enrollments, socket].every((path) => typeof path === "string" && isAbsolute(path))
        || typeof generation !== "string" || !generation) {
      throw new Error("Invalid Worklink remediation plugin configuration");
    }

    async function binding(id) {
      if (!sessionID.test(id)) return;
      let file;
      try {
        file = await open(join(enrollments, `${id}.json`), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
      } catch (error) {
        if (error.code === "ENOENT") return;
        throw denied();
      }
      try {
        const info = await file.stat();
        if (!info.isFile() || info.nlink !== 1 || (info.mode & 0o777) !== 0o600 || info.size > 4096) throw denied();
        const content = Buffer.alloc(4097);
        const { bytesRead } = await file.read(content);
        if (bytesRead > 4096) throw denied();
        return JSON.parse(content.subarray(0, bytesRead).toString("utf8"));
      } finally {
        await file.close();
      }
    }

    async function restricted(event) {
      if (!sessionID.test(event.sessionID)) return false;
      if (await binding(event.sessionID) !== undefined || event.agent === agent) return true;
      const session = await ctx.session.get({ sessionID: event.sessionID });
      return session.location.directory === directory;
    }

    await ctx.tool.transform((editor) => editor.add({
      name: broker,
      description: "Perform a bounded action on this Worklink job's checkout.",
      options: { codemode: false },
      input: {
        type: "object",
        properties: {
          operation: { type: "string", enum: operations },
          arguments: { type: "string", description: "Operation arguments as a JSON object." },
        },
        required: ["operation", "arguments"],
        additionalProperties: false,
      },
      async execute(input, event) {
        const enrolled = await binding(event.sessionID);
        const session = await ctx.session.get({ sessionID: event.sessionID });
        if (!enrolled || enrolled.generation !== generation || enrolled.session !== event.sessionID
            || session.location.directory !== directory || typeof enrolled.token !== "string"
            || !operations.includes(input.operation) || typeof input.arguments !== "string"
            || Buffer.byteLength(input.arguments) > 65536) throw denied();
        const response = await new Promise((resolve, reject) => {
          let size = 0;
          const chunks = [];
          const client = createConnection({ path: socket, signal: event.signal }, () => client.end(JSON.stringify({
            token: enrolled.token, generation, session: event.sessionID, call: event.id,
            operation: input.operation, arguments: input.arguments,
          }) + "\n"));
          client.setTimeout(3600000, () => client.destroy(denied()));
          client.on("data", (chunk) => {
            size += chunk.length;
            if (size > 512 * 1024) client.destroy(denied());
            else chunks.push(chunk);
          });
          client.on("error", () => reject(denied()));
          client.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
        });
        const parsed = JSON.parse(response);
        if (parsed.ok !== true) throw denied();
        return JSON.stringify(parsed.result);
      },
    }));

    await ctx.session.hook("context", async (event) => {
      if (!(await restricted(event))) {
        delete event.tools[broker];
        return;
      }
      for (const name of Object.keys(event.tools)) if (name !== broker) delete event.tools[name];
      if ((await binding(event.sessionID))?.generation !== generation) delete event.tools[broker];
    });
    await ctx.permission.hook("evaluate", async (event) => {
      if (await restricted(event) && !(event.action === broker
          && (await binding(event.sessionID))?.generation === generation)) {
        event.effect = "deny";
        event.message = "Worklink remediation uses only its job broker";
      }
    });
    await ctx.tool.hook("execute.before", async (event) => {
      if (await restricted(event)) {
        const enrolled = await binding(event.sessionID);
        if (event.tool !== broker || event.codemode || enrolled?.generation !== generation) throw denied();
      } else if (event.tool === broker) {
        throw denied();
      }
    });
  },
};
