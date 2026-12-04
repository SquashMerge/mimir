# Session job recovery and liveness

## Diagnosis

The old implementation coupled the public RPC listener, job state, and process
cleanup in one process. An exited listener had no recovery endpoint. An exited
host without `closed.json` raised “cleanup unverified”; it could not safely be
treated as an empty job queue. There was no durable dead-service idle watchdog.

Importantly, the reported `worklink-job: ConnectionRefusedError` **inside a job
log** is emitted by `JobService.run`, after the client has reached the service
and a job has been admitted. It is not evidence that the session RPC socket
refused connections. Its possible sources include the controller lease relay
and the local compile scheduler. The old log discarded that distinction.
Logs now identify the failed stage as `JobExecutionError` with the exception
class and recovery guidance, without credentials or raw OS exception bodies.
The supplied incident evidence does not identify which downstream socket died,
or establish descriptor exhaustion/daemon restart as its cause. Do not infer
those from the old class-only line. The local scheduler and heavy-lease protocol
are unchanged by this fix.

Focused offline tests reproduced the tagged failure at the **local compile
scheduler** stage while the session RPC service continued answering requests.
This demonstrates the distinction; it does not retrospectively prove which
socket failed in the original incident. Both session endpoints use Linux
abstract sockets, so a stale filesystem socket file is not their failure mode.
An unreachable admission dependency now marks job health degraded even when
the RPC listener remains reachable. If no jobs remain active, that condition
arms the same idle watchdog; a subsequently successful admission clears it.
Thus the class-only job-log failure shape is not mistaken for a healthy session.

### Distinguish dependency network failures

Identify the failing endpoint before restarting session infrastructure:

- `JobServiceUnavailable` names the session RPC transport failure and listener
  recovery result.
- `JobExecutionError` names a failed admission or execution stage inside an
  already admitted job.
- A command's own registry error (for example, npm `EIDLETIMEOUT` naming
  `registry.npmjs.org:443`) is a dependency download failure, not evidence that
  the session job listener died.

The image-identity CI check also downloads frontend dependencies after its
source-mode identity proof. A successful source proof followed by an npm registry
timeout does not invalidate that proof or diagnose a job-service outage. Retry
the failed CI job after a transient registry failure; do not weaken identity
checks or change session recovery to hide it.

## Recovery

The installed session lifetime host now owns policy, jobs, job budget, child
process cleanup, and the original absolute session deadline. A disposable public
listener forwards requests unchanged to that host. It receives addresses only,
not the session auth token, policy, command environment, or arbitrary executable.
Its exact process witness is excluded from *command* retirement, and it is
retired explicitly when the host closes.

On a refused/missing public listener, the client authenticates to the private
lifetime endpoint, asks it to re-establish the installed listener, then retries
the original request **once**. Recovery is serialized and bounded to ten seconds.
There is no new attempt, job, or lease request for recovery itself. Existing job
IDs, logs, running processes, and the lifetime job counter remain in the host.
The normal operation's existing wait bound applies to the retry.

A reset/timeout after possible admission is **not replayed**: replaying a start
could duplicate a command. Persistent failures return `JobServiceUnavailable`
with the connection cause, attempted recovery, and work-preservation guidance.
A killed lifetime host cannot safely reconstruct in-memory jobs or prove cleanup;
it fails closed rather than executing commands again.

## Watchdog versus deadlines and lease credit

While observing a leaf with an unavailable job service, the controller records
a durable progress fingerprint and timestamp. Five minutes without durable
tool-call/state changes, owned job-log changes, or checkout edits ends the attempt
with `job_service_idle`.
The first down observation starts the window; subsequent observations and helper
restarts and narration-only messages do not extend it. A live host that still owns active jobs is not idle,
even if its public listener could not be replaced.

The edit scan ignores VCS/dependency/cache trees and controller/private session
state, does not follow symlinks, and is bounded to 20,000 visited entries. An
unreadable/oversized scan is unknown, not evidence of progress. Only healthy
service observations clear the down timer.

This five-minute bound is independent of, and never extends, the session's
absolute deadline or the controller's dynamically credited builder deadline.
The host uses the same absolute deadline as its session controller. With lease
credit enabled, that inner timeout includes the maximum permitted credit cap;
the outer builder controller still enforces only credit actually earned.
Only real heavy-lease queue time earns existing lease credit; dead-service idle
time earns none. Whichever bound expires first owns termination. The normal
observation interval (up to two seconds), bounded recovery/probe RPCs, and at
most 25 seconds of cancellation are additional detection/cleanup latency.

On expiry the controller interrupts the daemon session and returns a typed
failure through the existing unpublished-attempt preservation path, the same
path used for stop/failure (`refs/worklink/<issue>/<attempt>`). If job-process
cleanup cannot be proved, cancellation remains **unverified** and the controller
and checkout are retained for recovery, never deleted or falsely marked clean.
The terminal watchdog reason is durable across later observations.
