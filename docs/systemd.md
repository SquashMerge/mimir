# Running Mimir Under systemd

Run `mimir run` directly on a Linux host under systemd to get automatic restarts on failure and out-of-band crash notifications without Docker or a separate watchdog sidecar. (For container deployments, see [Docker deployment guide](docker.md).)

> **macOS:** systemd is Linux-only. On macOS, use `launchd` with `<key>KeepAlive</key><true/>`.

## Failure recovery and alerting

| Capability | Mechanism |
|---|---|
| Restart on crash | `Restart=on-failure`, `RestartSec=5`, and `StartLimitIntervalSec`/`StartLimitBurst` crash-loop limits |
| Failure-state alert | `OnFailure=mimir-alert@%n.service` runs `mimir notify-restart`, sending an alert via ntfy or webhook when the unit enters `failed` (typically after hitting the start limit), even if the service never comes back |
| Unclean-restart notice | On next boot, Mimir checks its clean-shutdown marker and reports if the previous run died uncleanly (see [Liveness watchdog](watchdog.md)) |

To detect whole-host outages, pair systemd with an external uptime check polling `GET /health`.

## Install the unit files

Templates live in [`deploy/systemd/`](../deploy/systemd/): `mimir.service` and `mimir-alert@.service`.

> **Required template edit on modern systemd:** in `deploy/systemd/mimir.service`, move `StartLimitIntervalSec=60`, `StartLimitBurst=5`, and `OnFailure=mimir-alert@%n.service` from `[Service]` into `[Unit]` so systemd enforces the crash-loop cap and triggers failure notifications.

### System-wide service (root)

Edit `User=`, `MIMIR_HOME`, `ExecStart=`, and `EnvironmentFile=` in both copied units to match your host paths:

```sh
sudo cp deploy/systemd/mimir.service        /etc/systemd/system/
sudo cp deploy/systemd/mimir-alert@.service /etc/systemd/system/
# Edit paths, User=, and move StartLimit*/OnFailure= to [Unit], then:
sudo systemctl daemon-reload
sudo systemctl enable --now mimir
```

### User-level service (no root)

For `--user` units, make three edits to the copied files before enabling:
1. Remove `User=mimir` from **both** `mimir.service` and `mimir-alert@.service` (systemd rejects `User=` in user units).
2. Change `WantedBy=multi-user.target` to `WantedBy=default.target` in `mimir.service`.
3. Move `StartLimitIntervalSec=`, `StartLimitBurst=`, and `OnFailure=` to `[Unit]` in `mimir.service`.

```sh
mkdir -p ~/.config/systemd/user
cp deploy/systemd/*.service ~/.config/systemd/user/
# Apply the edits above, then:
systemctl --user daemon-reload
systemctl --user enable --now mimir
# Keep running after logout:
sudo loginctl enable-linger "$USER"
```

## Configure alert sinks

Point `EnvironmentFile=` at the same `.env` file holding your model credentials, and set at least one notification sink for `mimir notify-restart`:

- `NTFY_TOPIC` — ntfy.sh topic name.
- `MIMIR_WATCHDOG_WEBHOOK_URL` — generic `{"text": "..."}` webhook endpoint (Slack incoming webhook, PagerDuty, or custom).

If neither variable is set, `mimir notify-restart` exits cleanly without sending an alert.

## Verify restart and alerting

Check automatic restart and `OnFailure=` alerting separately. With
`Restart=on-failure`, a single crash restarts Mimir without entering systemd's
`failed` state, so `OnFailure=` does **not** fire — it triggers only when the
unit enters `failed`, typically after hitting `StartLimitBurst`.

```sh
systemctl status mimir
journalctl -u mimir -f

# 1. Confirm automatic restart after a single crash (does not trigger OnFailure=):
sudo systemctl kill -s KILL mimir

# 2. Verify the notifier directly (or test OnFailure= with a disposable unit that hits its start limit):
sudo systemctl start mimir-alert@mimir.service
```

Expected results: step 1 confirms systemd restarts Mimir (`Restart=on-failure`)
and Mimir logs an unclean-restart notice on next boot; step 2 confirms
`mimir-alert@mimir.service` delivers a notification to your configured ntfy or
webhook sink (use `systemctl --user start mimir-alert@mimir.service` for user
units).

## Comparison with Docker deployment

| Concern | systemd (host) | Docker |
|---|---|---|
| Restart on exit | `Restart=on-failure` | `restart: unless-stopped` |
| PID 1 / zombie reaping | systemd | `s6-overlay` |
| Notify on failure | `OnFailure=` oneshot (`mimir notify-restart`) | Clean-shutdown marker on next boot + in-container `mimir watchdog` |
| Detect a wedged loop | `mimir watchdog` (cron/service) or external `/health` monitor | In-container s6 `mimir watchdog` or external `/health` monitor |
| Recover a wedged loop | `mimir watchdog --restart-on-stale` (or external kill) | In-container s6 `mimir watchdog --restart-on-stale` (restarts the agent in place) |
