# Graceful-Drain Restarts

Mimir drains cleanly on `SIGTERM` or `SIGINT` so deploys and restarts do not terminate in-flight turns.

## Shutdown sequence

When `docker compose stop`, `docker compose restart`, or systemd sends `SIGTERM`/`SIGINT`:

1. **Stop accepting new work:** HTTP listeners stop accepting new connections and close active SSE streams (live events, turns, and chat). During `on_shutdown`, the scheduler stops **before** dispatcher admission closes so pollers do not advance cursors while events are rejected. New `/event` requests receive `503 queue_full_or_closed`.
2. **Record clean shutdown:** dispatcher draining starts before aiohttp waits for handlers. At the start of graceful `on_cleanup`, Mimir writes its clean-shutdown marker before awaiting teardown so a slow graceful stop does not trigger a false unclean-restart alert (see [Liveness watchdog](watchdog.md)).
3. **Drain in-flight turns:** Mimir waits up to `MIMIR_DRAIN_TIMEOUT_SECONDS` (default `30`) for running turns to finish. If the timeout expires, remaining turns are cancelled and a `dispatcher_drain_timeout` event records the in-flight and queued counts.
4. **Exit cleanly:** resources close, the process exits, and your supervisor restarts it.

## Budget your supervisor stop timeout

Two timeouts control graceful shutdown:
- `MIMIR_HTTP_SHUTDOWN_TIMEOUT_SECONDS` (default `5`; must be finite and positive) bounds aiohttp's wait for in-flight HTTP handlers.
- `MIMIR_DRAIN_TIMEOUT_SECONDS` (default `30`; `0` waits unbounded, not recommended under a supervisor) bounds dispatcher turn draining.

Keep your supervisor's kill grace strictly larger than the combined budget:

```text
MIMIR_HTTP_SHUTDOWN_TIMEOUT_SECONDS + MIMIR_DRAIN_TIMEOUT_SECONDS + cleanup margin < supervisor stop grace
```

- **Docker Compose (`stop_grace_period`):** Docker's default is `10s`, which is too short and will `SIGKILL` Mimir mid-drain. `mimir scaffold-docker` sets `stop_grace_period: 45s` (`5 + 30 + 9 < 45`); match this in custom Compose files:

```yaml
services:
  mimir:
    restart: unless-stopped
    stop_grace_period: 45s
```

- **systemd (`TimeoutStopSec`):** defaults to `90s`, which already covers the default drain budget (see [systemd deployment](systemd.md)).
- **s6-overlay (`S6_SERVICES_GRACETIME`):** set above the same budget in milliseconds, and ensure Compose `stop_grace_period` is at least as high.

## Verify a mid-turn restart

Start a long turn, then run `docker compose restart mimir` (or `systemctl restart mimir`):

- `POST /event` returns `503` during the drain window.
- The in-flight turn completes before exit (if within `MIMIR_DRAIN_TIMEOUT_SECONDS`).
- `logs/events.jsonl` logs `dispatcher_draining` (and `dispatcher_drain_timeout` only if a turn exceeded the timeout).
- The next boot does not emit an unclean-restart notice.
