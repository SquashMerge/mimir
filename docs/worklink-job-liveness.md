# Session job recovery and liveness

> **Prerequisite:** Session job services and liveness watchdogs are part of the
> optional **Cultivate** plugin (`MIMIR_PLUGINS=cultivate`). See
> [Code-building pipeline](code-building-pipeline.md).

Worklink separates each session's **lifetime host** (which owns policy, jobs,
job budget, child-process retirement, and the absolute session deadline) from a
disposable **public RPC listener** that forwards requests over Linux abstract
sockets without holding auth tokens, policy, or command environment.

## Failure diagnostics

Distinguish three different failure classes before restarting session
infrastructure:

- **`JobServiceUnavailable`:** the session RPC transport failed (reports the
  connection cause, listener recovery attempt, and work-preservation guidance).
- **`JobExecutionError`:** the RPC service admitted the job, then a downstream
  stage failed (for example, the controller lease relay or local compile
  scheduler). Logs name the failed stage and exception class without credentials
  or raw OS exception bodies. Failed local scheduler startup diagnostics may
  also include redacted starter stderr. An unreachable controller lease relay
  marks job health degraded even while the RPC listener responds, arming the
  idle watchdog if no jobs remain active; a subsequent successful admission
  clears it. A job whose local scheduler admission failed can be started again.
- **Upstream registry/network errors:** a command's own download failure (such
  as npm `EIDLETIMEOUT` on `registry.npmjs.org:443`) is a dependency outage, not
  a session job-service failure. Retry transient registry failures rather than
  changing session recovery.

Because both session endpoints use Linux abstract sockets, stale filesystem
socket files are not a failure mode.

## Listener recovery

When the public listener refuses connections or exits:

1. The client authenticates to the private lifetime endpoint, asks it to
   re-establish the installed listener, and retries the original request
   **once**.
2. Recovery is serialized and bounded to **10 seconds**, creating no new
   attempt, job, or lease request. Existing job IDs, logs, running processes,
   and the lifetime job counter remain intact in the host.
3. A reset or timeout **after possible admission** is never replayed (to avoid
   duplicating commands).
4. A dead lifetime host cannot reconstruct in-memory jobs or prove child
   cleanup; it fails closed rather than re-executing commands.

## Dead-service idle watchdog vs. deadlines

While observing a leaf with an unavailable or degraded job service, the
controller tracks a durable progress fingerprint:

- **5-minute idle timeout (`job_service_idle`):** 5 minutes without durable
  tool-call/state updates, owned job-log writes, or checkout edits ends the
  attempt. Narration-only messages and helper restarts do not reset the timer;
  a live host that still owns active jobs is not idle, and healthy service
  observations clear the timer.
- **Edit scan bounds:** ignores VCS, dependency, cache, and private session
  trees, does not follow symlinks, and caps traversal at 20,000 visited entries
  (unreadable or oversized scans count as unknown, not progress).
- **Deadline independence:** the 5-minute watchdog never extends the session's
  absolute deadline or dynamically credited builder deadline. Only real
  heavy-lease queue time earns lease credit; dead-service idle time earns none.
  Whichever limit expires first terminates the attempt (plus up to 2s normal
  observation cadence, bounded probe RPCs, and up to 25s cancellation).
- **Preservation on expiry:** the controller interrupts the session and routes
  the typed failure through the standard unpublished-attempt preservation path
  (`refs/worklink/<issue>/<attempt>`). If process cleanup cannot be proved,
  cancellation stays **unverified** and the checkout is retained for recovery.
