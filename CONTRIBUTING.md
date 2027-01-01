# Contributing to mimir

Thanks for your interest. mimir is an early-stage open-source project; the
contribution flow is still maturing. Below is what works today.

## Quick path

1. Open a GitHub issue describing the bug or proposal before you start a
   substantial change. Small fixes (typos, obvious bugs, tightening a
   docstring) can go straight to a PR.
2. Fork, branch off `main`, push, open a PR. Reference the issue.
3. Follow the [test commands for your workflow](#heavy-run-rule).
4. Sign your commits if you can; not required.

## What kind of change is in scope

In scope:

- Bug fixes
- Documentation improvements
- New skills (markdown-only, additive)
- New optional bridges (Discord/Slack-style adapters)
- New optional model providers
- Tests, especially regression tests for failures observed in the field

Less likely to be accepted without prior discussion:

- Changes to the memory backend's on-disk schema (touches saga)
- Changes to the agent loop's prompt-construction order (affects every
  deployment's prompt cache)
- Replacing a dependency with a different one for taste reasons

If you're unsure, open an issue first.

## Changelog

For each change, add one `changelog.d/<issue-id>.md` (or a short slug if there
is no issue ID), starting with a Markdown bullet exactly as it should appear in
the release notes. See [changelog.d/README.md](changelog.d/README.md) for an
example. Do not edit `CHANGELOG.md`'s `[Unreleased]` section in a change PR.
When preparing a release, run `python scripts/changelog_collect.py X.Y.Z`
(optionally with `--date YYYY-MM-DD`) in the release PR. Commit the
generated versioned section and fragment removals with the version bump.

After changing any file in a packaged Cultivate skill (including its tests), run
`uv run python -m scripts.record_skill_release <skill>` from the repo root. Commit
the generated `defaults/skill_releases/` fragment with the skill change.

## Code style

- Python 3.11+
- Prefer existing patterns over introducing new abstractions
- `from __future__ import annotations` at the top of new modules
- Type hints on public functions; `from typing import Optional` style is fine
- Tests live under `tests/`; one file per module under test, matching name
- No emoji in code or commit messages unless an existing file already uses them

## Tests

### Heavy-run rule

**Factory test plans and slice commands must use direct focused pytest commands,
without `scripts/heavy_run.sh` or `-n`.** This exception to the heavy-run rule
applies to factory acceptance commands as written in plans and slices.

Run the approved commands exactly as written. When the host's pytest guard
admits a command through the heavy-run lease, that is host admission of the
same command, consistent with this rule. In epic #2379, the Worklink pytest
guard classified direct acceptance commands that selected a directory or more
than five files as non-focused and admitted them through the medium lease. That
admission did not violate the plan's direct-command rule. The same distinction
applies when `repo_test` takes a lease to run an approved command.

All contributors, including Worklink builders, must run the whole suite, any
`-n`/xdist run, loops, timing-sensitive runs, and other heavy commands (Docker,
builds) through `scripts/heavy_run.sh`.

For slice and Gate 3 commands, prefer at most five test files or a `-k`
selection. For direct focused runs, clear both inherited and configured pytest
addopts:

```bash
uv run env PYTEST_ADDOPTS='' pytest -o addopts='' -q tests/test_docs_enforcement_claims.py
```

Factory runs and Worklink issue builds leave full-suite evidence to CI. When
running the full suite locally outside those workflows, use the wrapper:

```bash
uv sync
sh scripts/heavy_run.sh uv run pytest -q
sh scripts/heavy_run.sh uv run pytest -q --ignore=tests/test_bench_via_mimir.py
```

### Agent-loop changes

There is no executable agent-loop benchmark today. Chainlink #1758 was closed
as WONT-BUILD on 2026-09-15: the project will not build an agent-loop benchmark.
Before opening a PR for an agent-loop change, require the full suite to pass
in both modes, plus the change's own discriminating integration tests that
exercise the changed agent-loop behavior and fail if it regresses. When
running both modes locally, use:

```bash
sh scripts/heavy_run.sh env -u MIMIR_ACCESS_CONTROL_ENFORCED uv run --extra dev --extra bench pytest -q -n 6
sh scripts/heavy_run.sh env MIMIR_ACCESS_CONTROL_ENFORCED=1 uv run --extra dev --extra bench pytest -q -n 6
```

`benchmarks.longmemeval_via_memory.runner` is SagaStore-direct: it exercises
only the memory backend, not the agent loop or BudgetGate, and is not
agent-loop evidence. Memory-backend changes (`mimir/saga/`) are covered by
`tests/test_saga_*` in the main test suite; no separate `cd` is needed.

### Property tests (nightly)

`property_tests/` holds Hypothesis property campaigns for authorization,
information-flow control, SAGA restricted reads and Worklink lock coordination.
They are outside `testpaths`, so the default `pytest` run and PR checks never
collect them. `.github/workflows/nightly-property.yml` runs them on Linux every
night and on demand (`workflow_dispatch`). Run them locally with:

```bash
uv run --all-packages --extra dev --extra bench pytest -q property_tests
```

A confirmed defect gets a small deterministic regression beside the property
that found it. Each property keeps its own calibrated `max_examples`;
`property_tests/conftest.py` sets the run-wide Hypothesis profile.

### Run both, and require both green

Tests have a 300-second per-test bound via pytest-timeout's POSIX `signal`
method, including inside xdist workers. A timeout reports the failed node id and
lets the session continue; do not switch to `thread`, which exits the worker.
The 300-second faulthandler stack dump remains enabled for diagnostics.
Audit slow tests with `uv run --extra dev pytest --durations=20`. If a test
legitimately needs more than five minutes, add `@pytest.mark.timeout(seconds)`
with a comment explaining why; do not raise or disable the default globally.

For Worklink issue builds, run only focused tests locally; PR CI (both legs, all
checks) supplies full-suite evidence. Keep the PR draft until CI is green.
On a pull request, the macOS suite runs on Python 3.13 only; its 3.11 and 3.12
checks pass without running tests. The merge queue runs all three.
Outside the factory and Worklink CI workflows, before submitting a test, run
it alone **and** in the full suite using the [commands above](#heavy-run-rule).

The shared autouse session fixture in `tests/isolation_fixtures.py` filters
inherited `PATH` entries containing `opencode`, `codex`, `factory.js`,
`feature-factory`, `chainlink`, or `gh` for both core and Cultivate tests. It
mirrors affected directories without those CLIs so `git` and other utilities
remain available. On POSIX the session-owned mirror lives directly under `/tmp`,
with traversable directories, rather than pytest's private basetemp or an inherited
private `TMPDIR`. This preserves ordinary tool lookup in uid-dropping subprocesses
without opening pytest data or changing executable-target permissions. The mirror
is cleaned up at session teardown. The Worklink pytest gate uses these same conftests (including
when Cultivate is selected). Tests that need a command create a fixture-owned
executable and put its directory on `PATH`. Tests of a real installed CLI use
`@pytest.mark.real_coding_cli("name")` and request `real_coding_cli` to obtain
its absolute path; they skip when the host does not provide it. Do not rely on
an ambient coding CLI in ordinary tests.

**A test that passes alone and fails in the full suite is not flaky. It is
asserting shared state.** Fix the assertion, not the ordering. Do not reach for
ordering plugins, `importlib.reload`, or fixtures that reset globals — those hide
the coupling instead of removing it.

### Timing in tests

Outer `asyncio.wait_for` timeouts on expected results are normally loose hang
guards, not latency requirements. Exception: when the behaviour under test is
that a configured short timeout fires, keep the assertion guard well below the
unpatched default and any slow regression path, or patch that slow path far
above the guard. Never widen those guards mechanically: eventual completion
alone does not prove that the configured timeout was honoured.
Await tasks or signals owned by the component instead
of sleeping before an assertion. Prove overlap and ordering by observing entry,
exit, and state transitions rather than comparing wall-clock times. Where a
timing sample is necessary, use the minimum, not the median, of samples.
See [Don't assert on ambient state you don't own](#dont-assert-on-ambient-state-you-dont-own)
when choosing what to observe.

### Observing queued telemetry in tests

`log_event_sync` queues best-effort writes when called on an event loop.
The shared `tests/conftest.py` read barrier drains accepted writes before
main-test-thread reads of paths owned by an EventLogger; do not patch the
production logger back to inline IO to make assertions pass. Queue contract
tests in `test_event_logger.py` deliberately opt out. Worker-thread reads,
raw descriptors, and subprocess consumers need explicit synchronization.
See [Event-log read consistency](docs/event-log-consistency.md) for the
reader audit, exact coverage, and production consistency requirements.

### Don't assert on ambient state you don't own

Asserting on mutable process state is fine when that state is the *subject* of the
test and the test owns it — verifying that a component sets an environment variable
or handles the working directory correctly is a legitimate test, provided the change
is scoped and restored (`monkeypatch`) or isolated in a child process.

The problem is asserting on **ambient** state: shared state outside the ownership of
your test or the component under test, which any other test in the process may also
touch. Two kinds have bitten this repo:

- **Import-time state** — `sys.modules`, import caches, registries, singletons,
  module-level mutable defaults. Fails at collection, because importing a sibling
  test module is enough to populate it.
- **Live runtime state** — the event loop's task set (`asyncio.all_tasks()`), open
  transports and connections, threads, timers. Fails during an `await`, when a task
  another test leaked finishes or spawns inside your measurement window — so it can
  fail even against a clean baseline.

The distinction is ownership, not mutability. `monkeypatch.setenv` on a variable your
component reads is owned and restored. A bare read of the whole event loop's task set
is ambient, because everything that ran before you shares it.

To prove a negative — "this module does not import X", "nothing reaches Y", "no
adapter was started", "no task was created" — pick one:

1. **Scope the claim to the thing under test.** Assert no *new* task belonging to
   your component, not equality over every task in the loop. This is usually the
   right answer and the cheapest.
2. **Prove it statically.** Walk the AST for imports, or read the module's own
   declarations. Works when the property is visible in the source.
3. **Prove it in a child process.** A fresh interpreter running only the code
   under test. Correct but slow; reserve it for properties the other two cannot
   express.

A before/after delta is **not** sufficient on its own. Capturing state, acting,
and re-comparing still fails when the state moves concurrently — that is exactly
how the second kind of failure gets past review, because the test reads as
careful.

## Reviewing

PRs need one approving review before merge. The bar is "does this make the
system better and not regress anything else." Drive-by suggestions are fine
in comments; blocking changes should map to the contribution-scope guidance
above.

## Security

For vulnerabilities, see [SECURITY.md](./SECURITY.md). Do not open public
issues for security concerns.
