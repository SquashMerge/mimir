# Docker Deployment Guide

Run Mimir in Docker as a single-image, single-process deployment (SAGA runs in-process, so no database sidecar is required).

## Choose a deployment path

1. **Core Mimir (recommended):** generate a per-home `Dockerfile`, `compose.yml`, `compose.env`, and `start.sh` with `mimir scaffold-docker`.
2. **Cultivate coding bots (Docker required):** run `mimir cultivate setup` rather than `mimir scaffold-docker --mode pypi`. Generic `mimir scaffold-docker --mode pypi` refuses Cultivate and directs you to `mimir cultivate setup` for pinned, hash-verified `mimir-agent` and `mimir-cultivate` wheels. Cultivate (Worklink) bots require Docker for supported deployments because the image provisions the `mimir` (UID 1001) and `worklink` (UID 1002) accounts, `/var/lib/mimir-worklink` directory ownership, and the root-run `worklink-execd` service that drops privileges and clears Linux capabilities before launching workers; running Cultivate outside Docker is Linux-only and unsupported. See [Set up a Cultivate agent](plugins.md#set-up-a-cultivate-agent).
3. **Root repository `Dockerfile`:** build directly from the repository when you need explicit source-SHA provenance (`MIMIR_INSTALL_MODE=source`) or custom CI image builds.

---

## 1. Core Mimir with `mimir scaffold-docker`

Initialize an agent home first, then generate Docker deployment files inside it:

```bash
mimir setup --home ~/mimir-home --model claude-sonnet-4-6
mimir scaffold-docker \
  --home ~/mimir-home \
  --service-name my-agent \
  --mode pypi \
  --extras "anthropic,discord,slack,mcp" \
  --web-port 8090
```

`mimir scaffold-docker` writes (or idempotently updates):

- `Dockerfile` — installs `mimir-agent` (plus per-skill `dockerfile.fragment` snippets from installed skills) and sets `MIMIR_HOME=/mimir-home`. PID 1 is `tini`, or `s6-overlay` when a selected plugin such as Cultivate brings its own services. Neither includes the in-container liveness watcher (see [Liveness watchdog](watchdog.md)).
- `compose.yml` — mounts the home at `/mimir-home`, binds `127.0.0.1:<web-port>:8080`, sets `stop_grace_period: 45s`, and loads `compose.env`.
- `compose.env` — mode `0600` runtime secrets/env file (automatically appended to `.gitignore`; never commit it).
- `start.sh` — container startup entrypoint.

### Key `mimir scaffold-docker` options

| Option | Default | Behavior |
|---|---|---|
| `--home DIR` | `$MIMIR_HOME` or cwd | Target Mimir home directory. |
| `--service-name NAME` | Home directory name | Compose service and container name. |
| `--mode workspace\|pypi` | Preserves existing, else `workspace` | `pypi` bakes `mimir-agent` from PyPI at build time (required for pending-update restarts); `workspace` clones Mimir source at boot and runs `uv sync`. |
| `--extras CSV` | `anthropic,discord,slack,mcp` | `mimir-agent` extras baked into `pypi` mode (`MIMIR_EXTRAS`). Ignored in `workspace` mode. |
| `--uv-extras CSV` | `""` | `pyproject.toml` extras passed to `uv sync` in `workspace` mode. Ignored in `pypi` mode. |
| `--web-port PORT` | Preserves existing, else `8090` | Host loopback port (`127.0.0.1:<port>`) mapped to container port `8080` (`1–65535`). |
| `--worklink-host opencode\|claude_code` | Preserves existing | Cultivate coding toolchain (workspace mode only; PyPI Cultivate deployments use `mimir cultivate setup`). |
| `--opencode` / `--no-opencode` | Preserves existing | Controls copying home OpenCode config into the image. |
| `--all-installed` | Off | Include Docker contributions from all installed plugins, even disabled ones. |

### Build and start

Edit `compose.env` with your model credentials and bridge tokens, then build and start:

```bash
cd ~/mimir-home
docker compose build --build-arg USER_UID=$(id -u)
docker compose up -d
```

Re-run `mimir scaffold-docker` whenever you install or remove optional skills so skill `dockerfile.fragment` dependencies and `compose.env` placeholders stay up to date.

---

## 2. Building the root repository `Dockerfile` directly

The root `Dockerfile` enforces explicit provenance via `MIMIR_INSTALL_MODE` (`source` or `pypi`; omitting it fails the build).

### Source-mode core build

```bash
MIMIR_GIT_REF=refs/heads/main
MIMIR_COMMIT=$(git rev-parse HEAD)
docker build \
  --build-arg MIMIR_INSTALL_MODE=source \
  --build-arg MIMIR_GIT_REF="$MIMIR_GIT_REF" \
  --build-arg MIMIR_CONTROLLER_COMMIT="$MIMIR_COMMIT" \
  --build-arg MIMIR_EXECUTOR_COMMIT="$MIMIR_COMMIT" \
  -t mimir:latest .
```

To include Cultivate in a source-mode root build, pass **both** `--build-arg MIMIR_PLUGIN_SELECTION=cultivate` and `--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build` (selecting Cultivate without `CHAINLINK_ARTIFACT_STAGE=chainlink-build` fails the build), and set `MIMIR_PLUGINS=cultivate` in the container's runtime environment.

### Container layout and runtime details

- **Default `MIMIR_HOME`:** `/home/mimir/agent` in the root `Dockerfile` (`/mimir-home` in `mimir scaffold-docker`).
- **PID 1 supervisor:** `s6-overlay` supervises both `mimir run` and the in-container liveness watcher (`mimir watchdog --restart-on-stale`; see [Liveness watchdog](watchdog.md)).
- **Non-root users:** the controller runs as `mimir` (UID/GID `1001`). When Cultivate is selected, the image also creates `worklink` (UID/GID `1002`) and the `worklink-execd` service.
- **Allocator:** `LD_PRELOAD=/usr/local/lib/libjemalloc.so.2` is enabled by default to curb glibc heap fragmentation; override with `-e LD_PRELOAD=` to opt out.
- **Node.js & React UI:** Node 22 is installed and the React frontend bundle (`mimir/react_app/dist`) is shipped prebuilt.

---

## 3. Runtime configuration & security checklist

- **API key & bind security:** `mimir run` refuses to bind a non-loopback address (such as `0.0.0.0`) unless `MIMIR_API_KEY` is set. Keep the host port bound to `127.0.0.1` unless you terminate TLS in front of it and require authentication (see [Web UI authentication](web-ui-auth.md)).
- **Process-only env vars:** Mimir ignores `MIMIR_PLUGINS` and `MIMIR_WEB_DEFAULT_SKIN` in `<home>/.env`. Set the skin in `compose.env`. On a scaffold, export `MIMIR_PLUGINS` in the shell where you run `mimir scaffold-docker` and every `docker compose` command: the generated `compose.yml` fills it from there, so a value in `compose.env` has no effect. Export it even when it is empty, because Compose otherwise takes it from `<home>/.env`, which the agent may be able to write (see [Discovery and enablement](plugins.md#discovery-and-enablement)).
- **Host repositories (`MIMIR_FILE_TOOL_ROOTS`):** bind-mount each host directory into the container and set `MIMIR_FILE_TOOL_ROOTS` to the **in-container** paths (see [Non-Docker guide §4](mimir-nondocker-guide.md#4-file-tool-access-outside-the-home-mimir_file_tool_roots)).
- **Graceful restarts:** keep `stop_grace_period` above `MIMIR_HTTP_SHUTDOWN_TIMEOUT_SECONDS` (default `5`) + `MIMIR_DRAIN_TIMEOUT_SECONDS` (default `30`) + cleanup margin (`45s` by default; see [Graceful restarts](graceful-restart.md)).
- **Watchdog alerts:** with the root `Dockerfile`, set `NTFY_TOPIC` and/or `MIMIR_WATCHDOG_WEBHOOK_URL` in the container's environment so the in-container s6 watcher can page you when it restarts a stalled agent. A scaffold has no such watcher: add a sidecar or a host cron job (see [Liveness watchdog](watchdog.md#deployment-patterns)).
