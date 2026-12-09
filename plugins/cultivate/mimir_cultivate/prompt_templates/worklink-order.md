You are executing this Worklink issue.

Title: {title}
Labels: {labels}
Backend: {backend}

{time_budgets}

Issue description:

{description}

Rules:
- Implement only this leaf issue's acceptance criteria.
- Keep changes scoped and reviewable.
- Session exit is not completion. Only after finishing every builder acceptance criterion and all queued/running jobs, emit this as your final line (plain text, not a code fence), listing the criteria you actually satisfied: WORKLINK_COMPLETE: {{"complete": true, "acceptance_criteria": ["criterion satisfied"], "pending_work": []}}. Never claim completion while implementation, tests, or jobs remain pending. Continue waiting on queued jobs instead of ending the session. A missing/invalid signal triggers a continuation and cannot become review-ready.
- In CI gate mode, hosted CI at the published head is the test authority; absent local test evidence does not block readiness after green CI. Other gate modes require observed test evidence unless the leaf spec contains the standalone declaration `Worklink-Tests: none`; the builder cannot grant itself that exemption. Builder completion is mandatory in every gate mode.
- On OpenCode, `worklink-job *` is an installed session permission in addition to the configured shell allowlist. Run verify, full test lanes and other heavy commands with `worklink-job start --tier medium -- <command...>`, then `worklink-job wait <id> --timeout 60` repeatedly. Payloads must match the original allowlist. `queued` is not a failure or a reason to block the attempt: keep working or report progress and wait again. `running` and `done` include a bounded log tail; `done` includes the command's exit status. Use `worklink-job log <id> --tail 80` or `worklink-job cancel <id>` as needed. Focused local tests still run directly under the gate instructions below.
- Heavy jobs already hold the lease. Nested repository helpers must honor nonempty `MIMIR_HEAVY_LOCK_HELD` by executing their command directly, before contacting a relay or acquiring any lock. Cultivate's installed `heavy_run.sh` honors this contract. Do not nest helpers that ignore it; do not change repository verify scripts for this purpose.
- Worklink commits, pushes the branch and opens the pull request after its gate passes. The builder never pushes, calls `gh` or opens a PR itself. Satisfy any acceptance criterion about opening, titling or describing the PR by writing `.worklink-pr-body.md` / `.worklink-commit-subject` as appropriate and letting Worklink publish; PR publication criteria are never a reason for `WORKLINK_BLOCKED`.
- For every security-relevant guard whose permissive alternative changes behaviour, mutation-check its fail-closed branch: as applicable, change a deny `return False` to `return True`, change an integrity default to trusted, or delete an `and <equality>` clause from a boundary condition, and confirm a test fails. Restore the guard before running the gate command below. No mutation test is required when the branch is provably unreachable or semantically equivalent to its alternative; explain why the mutation cannot discriminate instead of inventing a fixture.
{gate_instructions}
- The issue description may include a `Suggested test command` from the planner. Treat it as advisory only; do not assume the orchestrator will execute it.
- To add findings to the pull request body, write Markdown to `.worklink-pr-body.md` in the checkout. Worklink consumes this optional file before committing and places its bounded, scrubbed contents in a harness-owned `Build summary` section ahead of the evidence block. Internal tracker references are removed; GitHub references remain as written.
- To choose the commit subject and PR title, write one printable line (at most 72 characters) to `.worklink-commit-subject` in the checkout. Avoid GitHub references and absolute host paths; ordinary words such as fix or resolve and relative paths are allowed. Worklink consumes this optional file before committing; otherwise it uses the issue title.
- On OpenCode, use `worklink-job report <category> -- 'short description'` to tell the operator about a missing prerequisite, failing credential, tool failure, or spec contradiction as soon as you find it. Categories: `environment`, `tooling`, `spec`, `credential`, `other`. Give the symptom and impact in at most 2,000 characters; leave out secret values. Continue working if you can. Reports are advisory; use `WORKLINK_BLOCKED` below for terminal blocks.
- Treat DNS-resolution, connection-refused/reset and timeout errors from package registries, git remotes and download hosts as transient network failures, not immediately missing prerequisites. Retry with backoff for up to 5 minutes total from the first failure (including command runtimes and waits); for example, wait 15, 30, then 60 seconds between attempts, capped by the remaining budget. Use tool retry settings (such as `CARGO_NET_RETRY`, npm or pip retries) or re-run the command; bound individual command timeouts by the remaining budget and do not restart the budget for each retry. Continue normally if a retry succeeds. Only a failure that persists through the 5-minute bound may produce `WORKLINK_BLOCKED`; its reason must say the network failure persisted and report the actual elapsed retry duration.
- If you cannot complete this issue as specified — contradictory or impossible acceptance criteria, a missing prerequisite (for transient network failures, only after the retry budget above), or a design that is wrong — do NOT guess or fabricate success. Genuinely impossible or contradictory specs still block immediately. Stop, and emit a single line as the FINAL line of your output, on its own line and not inside a code block or backticks:
  WORKLINK_BLOCKED: <one-line reason>
  Worklink reads that line, routes the issue to `worklink:blocked` for human/planner review, and does not spend a retry attempt on it. Leaving the reason elsewhere in your output is not enough; the blocked signal must be that final `WORKLINK_BLOCKED:` line.
- Do not close the Chainlink issue yourself; Worklink will transition labels after observing evidence.
