# Liveness Watchdog

In-process alerts stop working if Mimir is OOM-killed, receives `SIGKILL`, or wedges its event loop. The liveness watchdog splits monitoring across a process boundary so a dead or stalled agent still triggers an out-of-band alert:

| Component | Process | Behavior |
|---|---|---|
| **Heartbeat writer** | Inside `mimir run` | An event-loop task updates `<home>/.mimir/liveness.json` every `MIMIR_LIVENESS_BEAT_SECONDS` (default `60`). Stops updating if the process dies or the event loop wedges. |
| **Watcher (`mimir watchdog`)** | Separate process | Checks the age of `.mimir/liveness.json` and sends out-of-band alerts when the beat goes stale. |

The watcher reads the home filesystem directly and needs no network port. For external monitoring, pair it with `GET /health`.

## CLI usage

```bash
mimir watchdog [--home DIR] [--interval 60] [--stale-after 180] [--once]
               [--restart-on-stale] [--restart-grace 10]
```

- **Loop mode (default):** checks every `--interval` seconds. Alerts once when the beat first goes stale (only after seeing a fresh beat, so starting the watcher before the agent does not false-alarm) and sends a recovery notice when the beat returns.
- **`--once` (cron mode):** runs a single check and exits `0` (healthy) or `1` (down). Posts no alerts itself so your cron or dead-man monitor handles deduplication.
- **`--restart-on-stale` (wedge recovery):** sends `SIGTERM` (then `SIGKILL` after `--restart-grace` seconds) to the PID recorded in `.mimir/liveness.json` so your supervisor restarts the agent. Attempts one restart per outage and re-arms on a fresh beat. Requires a shared PID namespace (designed for the in-container `s6-overlay` watcher).

## Configure alert sinks

Loop-mode notifications fan out to every configured sink:

- **`NTFY_TOPIC`** — ntfy.sh topic (for example `my_mimir_alerts`).
- **`MIMIR_WATCHDOG_WEBHOOK_URL`** — receives `POST {"text": "<title>\n<body>"}` (compatible with Slack incoming webhooks, PagerDuty, or custom endpoints).

If neither variable is set, `mimir watchdog` logs a warning and continues checking without sending alerts.

## Deployment patterns

### 1. In-container `s6-overlay` watcher (root `Dockerfile`)

The root `Dockerfile`, which `mimir cultivate setup` also builds from, runs `s6-overlay` as PID 1, supervising `mimir run` and `mimir watchdog --restart-on-stale` side by side (`deploy/s6-overlay/`). Tune the staleness threshold with `MIMIR_WATCHDOG_STALE_AFTER` (default `300` seconds).

When a beat goes stale, the watcher alerts and kills the agent so s6 restarts it in place. Whole-container exits are handled by Docker's `restart:` policy plus the clean-shutdown marker on reboot.

**Images from `mimir scaffold-docker` don't include this watcher.** There, nothing outside the agent process watches the heartbeat or restarts a wedged agent. The [in-process loop-stall alert](#in-process-loop-stall-fallback-and-complementary-layers) still reaches your alert sinks, but it cannot report a dead process. Add pattern 2 (`--mode pypi` only) or pattern 3.

### 2. Docker Compose sidecar

The sidecar alerts but cannot restart the agent, because it runs in its own PID namespace. It needs an image with `mimir` on the `PATH`: the root `Dockerfile` or `mimir scaffold-docker --mode pypi`. The default workspace mode installs Mimir only while the agent starts, so use pattern 3 there.

Match the container home path to your image (`/mimir-home` for `mimir scaffold-docker`, or `/home/mimir/agent` for the root `Dockerfile`). Override `entrypoint`, not `command`: the images' own entrypoint would start a second agent. On a scaffold, put the sidecar in `compose.override.yml`, since `mimir scaffold-docker` rewrites `compose.yml`:

```yaml
services:
  mimir:
    # ... agent service ...
  mimir-watchdog:
    image: mimir:latest   # the image your agent service runs
    entrypoint: ["mimir", "watchdog", "--home", "/mimir-home", "--stale-after", "180"]
    env_file: [compose.env]   # NTFY_TOPIC and/or MIMIR_WATCHDOG_WEBHOOK_URL
    volumes:
      - .:/mimir-home:ro
    restart: unless-stopped
    depends_on: [mimir]
```

### 3. Host cron (outside Docker)

Use `--once` and let cron or a dead-man monitor (such as Healthchecks.io) page on non-zero exit:

```cron
*/2 * * * * mimir watchdog --home /path/to/mimir-home --once --stale-after 180 || /usr/local/bin/page-me "mimir down"
```

### 4. External uptime monitor on `/health`

Point an off-host uptime monitor at `http(s)://<host>:8080/health` to catch whole-host or daemon failures that on-box watchers cannot report.

## Verify the watchdog

Wait until the agent has run for a few minutes, because a loop-mode watcher alerts only after it has seen a fresh heartbeat. The examples assume a container named `mimir`.

**In-container watcher (pattern 1):** freeze only the agent process. Don't kill the container, because the watcher would die with it, and don't kill the process, because s6 restarts it before the heartbeat goes stale.

```bash
docker exec mimir pkill -STOP -u mimir -f 'mimir run --home'
```

The watcher then sends the alert, kills the frozen process, and s6 starts a new one.

**Sidecar or host cron (patterns 2 and 3):** kill the agent's container, then start it again yourself. Docker doesn't restart a container that was stopped with `docker kill`, even with a `restart:` policy.

```bash
docker kill -s KILL mimir
docker start mimir   # after the alert has arrived
```

In both cases the alert arrives within about `stale_after + interval` seconds, without any action from the agent.

## In-process loop-stall fallback and complementary layers

| Mechanism | Scope | Catches | Misses |
|---|---|---|---|
| **Clean-shutdown marker** (`.mimir/session.json`) | Next boot of `mimir run` | Crashes, OOMs, or `SIGKILL` restarts that recover (`liveness_unclean_restart` event + alert) | Deaths that never restart |
| **`mimir watchdog`** | Separate process | Dead or wedged agent, even if it never restarts | Whole host down |
| **Docker `HEALTHCHECK` → `/health`** | Container | Wedged event loop (marks container `unhealthy`) | Does not restart on its own without autoheal or orchestration |
| **systemd `OnFailure=`** | Host supervisor | Unit entering `failed` (see [systemd deployment](systemd.md)) | Whole host down |

The scheduler also runs an **in-process daemon thread** that monitors the event-loop heartbeat independently of asyncio. If the heartbeat stalls past `MIMIR_LOOP_STALL_ALERT_SECONDS` (default `300`; `0` disables), the thread sends a bounded alert directly to ntfy/webhook.

Setting `MIMIR_LOOP_STALL_SELF_TERMINATE=true` (opt-in) also sends `SIGTERM` to PID 1 after alerting. **Don't rely on it to restart a wedged agent.** With `s6-overlay`, and on a host without Docker, PID 1 belongs to root and refuses the signal from the unprivileged agent. With `tini`, the signal reaches the agent, but its handler cannot run while the event loop is stalled. Use `mimir watchdog --restart-on-stale` where the watcher shares the agent's PID namespace.
