---
name: async-tasks
description: Turn "block until condition X is met" into an agent wake-up with shell_exec in async mode. Use when authorized to wait for a one-shot event without burning context — a webhook arriving, a CI pipeline finishing, a file appearing, or a long shell command completing. The completion event returns to the spawning channel without polling.
---

<!-- desc: Turn a one-shot wait into an agent wake-up with shell_exec in async mode. -->

# Async Task Patterns

**Tool availability:** These patterns apply only when the required tools are
present in the current turn's tool list. Check before using `shell_exec` in async mode,
`bash_jobs_list`, `bash_job_output`, `send_message`, or tools for pre-spawn writes.
Service turns, including completion turns, can lack tools; recheck on each turn.
If a required tool is absent, state the limitation rather than inventing alternate
tools or claiming that a job, notification, or write happened. Existing admin
instructions and authorization requirements still apply.

The deeper move behind any "block until X" primitive is:

> **Anything that blocks until a condition is met can be turned into an agent wake-up.**

If you can write a one-liner that blocks until *X*, you've just built "wake me up when
X happens" into the conversation flow.

## How it works in mimir

Three tools, one registry:

* **`shell_exec(command, mode="async")`** — spawn a shell command in the background.
  Returns immediately with a `job_id`. The server resolves the completion channel
  from the active turn. An optional `session_id` can confirm the current session.
* **`bash_jobs_list(scope)`** — see what's running. `scope` ∈ {running, visible, all}.
  Useful mid-flight to check on a job you started earlier.
* **`bash_job_output(job_id, tail_lines, stream)`** — tail a specific job's
  stdout/stderr. `stream` ∈ {stdout, stderr, both}.

When the spawned command exits, the registry fires a `shell_job_complete` AgentEvent
into the dispatcher targeting the channel that spawned it. **Your next turn is the
completion turn** — its prompt header reads
`[shell_job_complete: <channel>, job_id: <id>, exit_code: <N>, ts: ...]` and the body
is a rendered summary of the job (status, command, stdout/stderr tails). No polling,
no re-hydration — the conversation resumes with full context.

The on-disk output files at `<home>/logs/bash-jobs/<job_id>.{out,err}` survive the
process. If you need more than the wake-up's truncated tail (4000 chars per stream)
you can call `bash_job_output(job_id=...)` from the wake-up turn or any later turn.

## The killer pattern: wait for a webhook / CI / file / process

Once you have "spawn a blocking command, wake me when it finishes," all of these
become wake-up triggers:

**Wait for CI to finish:**

```
shell_exec(command="gh pr checks 123 --watch", mode="async")
```

The `gh` CLI blocks until the checks resolve. The completion event hands you the
result.

**Wait for a webhook:**

```
shell_exec(command="nc -l 9999 | head -c 4096", mode="async")
```

Pair with an ngrok / cloudflared URL and you've got "wake me when this URL is hit."
Useful for OAuth callbacks, GitHub webhook deliveries, "click here when done" links.

**Wait for a file to appear:**

```
shell_exec(command="inotifywait -e create -q --format %f /watch/dir", mode="async")
```

Useful for "operator will drop a CSV in this folder."

**Wait for a deploy / cloud build:**

```
shell_exec(command="gcloud builds submit --config=cloudbuild.yaml", mode="async")
shell_exec(command="kubectl rollout status deploy/api --timeout=10m", mode="async")
```

Most cloud CLIs have `--wait` or foreground modes.

**Wait for a condition to become true** (the universal `until` loop):

```
shell_exec(command="until curl -sf https://api.example.com/health; do sleep 10; done", mode="async")
```

This is where async overlaps `pollers` — and the distinction matters. Use a poller
when the condition will be polled *forever* and many wake-ups are expected. Use
async `shell_exec` with an `until` loop when this is a *one-shot* "wait for this specific
thing, then resume *this* task." The async pattern preserves your in-flight
reasoning; pollers create fresh wake-ups.

**Wait for a long-running job you didn't start:**

```
shell_exec(command="tail --pid=12345 -f /dev/null", mode="async")
```

Blocks until process 12345 exits.

**Wait for a Slack reaction / GitHub PR approval / email reply** — usually easier as
a poller, but if you need *this* conversation to resume (with all its context) when
the event fires, write an `until` loop that polls and exits on match, run it via
`shell_exec` in async mode, and let the wake-up be your callback.

## The pattern: notify + block

The compound move:

1. Agent realizes it can't proceed (decision needed, input required, condition not
   yet met)
2. Agent fires a notification via `send_message` so the operator knows
3. Agent issues `shell_exec(command="<blocking command>", mode="async")`
4. Agent's turn completes — token cost stops, no polling
5. The condition is met (operator does the thing, CI finishes, webhook arrives, etc.)
6. Blocking command exits, registry fires `shell_job_complete`
7. Next turn on this channel resumes with full context, finishes the task

This is dramatically better than two alternatives:

* **Synchronous block** — burns tokens for hours, hits timeouts, the conversation
  is pinned waiting for one event.
* **"Just stop and the operator can re-prompt"** — context is gone. The operator
  has to re-explain the task. Often the agent has done substantial setup work
  that's wasted.

The async-block pattern preserves the work-in-progress across the indeterminate gap.

## Composing with pollers

Background shell jobs and pollers are duals:

* **Pollers** run forever on a schedule, emit events, wake *any* turn / fresh
  conversation.
* **Async `shell_exec`** is one-shot, blocks on one specific event, wakes *this* parent
  conversation / preserves this thread.

When to convert one to the other:

* If a poller keeps firing for the same in-flight task, it's wasting your prelude
  work — consider an async shell job with an `until` loop instead.
* If a background job has been waiting for hours and the operator might send several
  similar requests over time, you probably want a poller.

## When to reach for what

| Need | Tool |
|---|---|
| Quick command, need result now | `shell_exec` (sync, 60-second limit) |
| Long command, resume *this conversation* when done | **`shell_exec` in async mode** |
| Wait for repeating events forever | `pollers` |
| Run on a fixed cadence (cron) | `add_schedule` / `scheduler.yaml` |
| Wait for *one* event, preserving conversation | **`shell_exec` in async mode with a blocking command** |
| Parallel LLM work that doesn't need this conversation | subagent (`Task` tool) |

An async shell job is the mimir primitive that preserves the current reasoning across
an indeterminate wait without LLM tokens.

## Pre-spawn discipline

The completion turn is a *fresh turn*. Its context is rebuilt from disk — the
in-memory variables you held while spawning the job are gone; what's on disk
survives. **Anything future-you needs to know on the wake-up side has to be written
before you spawn.**

Concrete:

* Log a chainlink interest item or update a state file with the job's *intent*: why
  you spawned it, what success means, what failure looks like. The wake-up turn's
  prompt has the exit code and output tail — but not your reasoning for spawning.
* Tag durable artifacts with a unique key. "Posted draft #abc123 to channel" — if
  the wake-up fires twice (rare but possible) and you see #abc123 already exists,
  skip rather than duplicate.
* Treat the wake-up turn as a fresh-context turn. Don't assume in-flight reasoning
  carried over.

## Mid-flight inspection

`bash_jobs_list` shows what's running right now. `bash_job_output(job_id)` tails
one job. Useful for:

* "I started a build five turns ago — did it finish? still going? failed?"
* "The wake-up summary truncated stdout at 4000 chars; I need the full output."
* "I need to verify a long-running watch is still healthy mid-conversation."

The visibility threshold means brief jobs (under ~10s) don't appear in `running` /
`visible` listings even right after spawn — call `bash_job_output(job_id)` directly
if you need to see them. They still fire the completion event.

## Anti-patterns

* **Use sync mode for things that take seconds.**
  The wake-up cycle has overhead.
* **Don't use it for recurring conditions.** That's what pollers are for.
  A background shell job is one-shot.
* **Don't block on something that might never happen** without a timeout. Wrap the
  blocking command in `timeout 1h ...` if you can't trust the event to arrive.
* **Don't forget the pre-spawn write.** The wake-up turn is fresh context — leave
  the intent on disk before spawning so future-you knows what was happening.
* **Don't chain async shell calls naively.** Each wake-up is a separate turn with
  its own context-rebuild cost. If you need multiple gates, consider whether they
  can be one shell pipeline (`gate1 && gate2 && gate3`) inside a single
  background job.

## Composing with other skills

* **`pollers`** — the dual primitive. Pollers are recurring; an async shell job is
  one-shot.
* **`world-scanning`** — the menu of things worth polling. Anything in there can
  be turned into a one-shot async shell job with an `until` loop if you only need it once
  for the current conversation.
* **`circuit-breaker`** — if the same background job keeps timing out, that's a
  loop. The breaker should trip and the structural fix usually involves either
  a poller (the condition is recurring) or a different gate.
* **`fallback-chains`** — when the terminal "loud failure" rung is a notification
  that needs human action, that notification can be paired with an async shell job
  that waits for the human's response (e.g. wait for a webhook, a file drop, a
  ticket-status flip).
