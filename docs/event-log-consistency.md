# Event-Log Read Consistency

This contributor reference documents the concurrency and read-consistency contract for `EventLogger` (`logs/events.jsonl`) and the shared pytest read barrier.

## Write path contract

- **`EventLogger.log_sync`** is a synchronous API, **not** an on-loop durability barrier. Called on an event-loop thread, it queues best-effort telemetry onto a background worker (queue overflow can drop records); called off-loop, it waits for the accepted write.
- **`await log_event`** waits for its own append, not for earlier queued `log_sync` calls.
- **`log_durable_event_sync`** is required for security or durability-sensitive records (propagates failures and `fsync`s).

When code has a genuine read-after-write dependency on queued `log_sync` records, explicitly drain first via `await asyncio.to_thread(logger.flush_sync)` (or `logger.flush_sync()` when already off-loop). Flushing drains accepted in-process submissions only, cannot recover dropped records, and does not invalidate `JsonlSnapshot` caches. Never add a global production flush to `Path.open`, `_jsonl_tail`, or `JsonlSnapshot` — dashboard reads must not stall the event loop behind a contended logger.

Accepted `log_sync` records are FIFO with each other, not with independent `log_event` or `log_durable_event_sync` writers. Any cursor or state transition requiring exact visibility must use an awaited/durable path or its own authoritative state.

## Reader consistency dispositions

| Reader family | Consistency requirement |
|---|---|
| `web_ui`, `ops_dashboard`, `usage_history` | Observational snapshots; queued telemetry may appear on the next request. Security decisions never read from these logs. |
| `agent`, `budget`, `usage_stats`, `poller_budget` | Windowed prompt/accounting reads; snapshots may lag. Quota enforcement uses `RateLimitStore`, not `events.jsonl`. |
| `feedback` (escalation and cross-turn loop scans) | `recent_prompt_block` runs via `asyncio.to_thread` (off-loop completion). `send_message_sent` and turn outcomes use awaited logging. |
| `poller_recovery`, `pollers` | Correctness-sensitive watermarks. Terminal `turn_completed` / `turn_failed` writes use awaited `log_event`; never convert them to `log_sync`. |
| `ntfy` scheduler health, `health_probe` | Tick/suppression and bind-mount stale records use awaited writes (`health_probe` awaits before `fsync`/restart). |
| `resend_nudge` / no-send count | Windowed historical count plus the agent's current in-memory occurrence; no immediate append dependency. |
| Reflection, `loops`, `viability-report`, `memory doctor`, `feedback`, `predictions` CLIs | Historical reports and off-loop CLI scans; may lag live best-effort telemetry. |
| `event_logger` retention/startup reads | Writer-internal reads; locks serialize append/trim and must never wait on the writer queue from inside that queue. |
| `jsonl_snapshot`, `_jsonl_tail` | Shared read primitives; keep free of hidden writer waits. |

## Test read barrier (`_event_log_read_barrier`)

`tests/isolation_fixtures.py::_event_log_read_barrier` (re-exported via `tests/conftest.py`) tracks every `EventLogger` constructed during a test and drains its FIFO before main-test-thread calls to `Path.open`, built-in `open`, and `Path.stat` on owned paths.

- Production `log_sync` remains asynchronous — never patch it back to inline I/O to fix a test.
- Worker threads bypass interception to prevent writer self-deadlock. Reads from worker threads, raw `os.open`/`io.open`, child processes, or already-open descriptors require an explicit `flush_sync()` barrier.
- `tests/test_event_logger.py` opts out so queue/overflow contract tests can inspect undrained state under held locks.
