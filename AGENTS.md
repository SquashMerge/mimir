# Working in this repository as an agent

See [CONTRIBUTING.md](./CONTRIBUTING.md) for scope, code style and general test
conventions. For factory work, start with the rule below.

Everything below is recorded because it has already cost a run, a false diagnosis,
or a bad merge.

## Factory runs: targeted acceptance tests only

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

Prefer at most five test files or a `-k` selection for slice and Gate 3
commands. Clear both inherited and configured pytest addopts so xdist stays off:

```bash
uv run env PYTEST_ADDOPTS='' pytest -o addopts='' -q tests/test_docs_enforcement_claims.py
```

At Gate 3, the test-verifier runs only the targeted acceptance tests. Leave
full-suite evidence to integration `verify` (CI) and the PR's own CI. If CI
verify is unavailable (exit 75), pause; never fall back to a local full-suite run.

## UI design language

Cultivate's UI (the `plugins/cultivate/` frontend bundle, its theme and its pages) follows
[brand/design.md](./brand/design.md), the SquashMerge design language. Read it before any
Cultivate UI work. Core Mimir's UI keeps its existing skins and conventions; do not restyle
core to the brand unless an issue asks for it.

Brand assets in `brand/` are not under the MIT or BSL licenses (see `brand/LICENSE`).
Use them unmodified: never recolour, trace, crop or retype the logos or wordmarks.

## Evidence

**Worklink issue builds run focused tests locally.** PR CI (both legs, all
checks) supplies full-suite evidence; a draft PR is not ready for review until
CI is green. Do not run the whole suite locally for a regular issue build.

```bash
uv run env PYTEST_ADDOPTS='' pytest -o addopts='' -q tests/test_<file>.py
uv run env PYTEST_ADDOPTS='' pytest -o addopts='' -q tests/test_one.py tests/test_two.py -k selection
# Only when a local full-suite run is explicitly required (not Worklink CI mode):
sh scripts/heavy_run.sh uv run pytest -q
```

Run focused tests directly: one or a few files or `-k` selections, without `-n`.
Clear inherited xdist options as in the examples (this repo defaults to `-n auto`).
All contributors, including Worklink builders, must run the whole suite, any
`-n`/xdist run, loops, timing-sensitive runs, and other heavy commands (Docker,
builds) through `scripts/heavy_run.sh`. When the host shares a heavy-run lease
(`MIMIR_HEAVY_LOCK_FILE` is set; Worklink passes it to builders and gates), the
wrapper waits for other agents' heavy runs instead of competing with them for
CPU; when it is unset, the wrapper runs the command directly.

For operator heavy runs, use `sh scripts/heavy-small.sh` for lint, focused
serial pytest, focused `cargo nextest` with explicit selectors on a warm
target, and mutation-rig runs. The small lane has its own FIFO and a 15-minute
default run cap. Use the medium or large lane for full suites, browser lanes,
release builds, cold cargo builds, and measurements. See
[Heavy-run lanes](docs/configuration.md#heavy-run-lanes).

A test that passes alone and fails in the full suite is **not flaky** — it is
asserting ambient state it does not own. See *Don't assert on ambient state you
don't own* in CONTRIBUTING.md, which distinguishes that from the legitimate case of
asserting on state the component owns, and covers why a before/after delta is not
sufficient on its own. This has now happened twice: once against `sys.modules`,
once against `asyncio.all_tasks()`.

**Don't trust a venv you didn't sync from this branch's lock.** Each checkout's
`.venv` resolves from *its own* `uv.lock`, so pointing another tree's interpreter
at this one produces failures that are not the code's fault. A real example: four
`tests/test_runtime.py` failures that were entirely `deepagents` 0.6.1 against a
branch requiring `>=0.7.1`. Before attributing any failure to the change under
review, re-run it on the unmodified base and compare the dependency pin.

**Never `uv run` or `uv sync` against a live deployment checkout.** In a sandbox
or worktree it is correct and expected. Against a running deployment it recreates
the venv underneath the live process. Use `.venv/bin/python` directly there.

## Reading outside the diff

**Stay inside the repository.** An unscoped search rooted at `$HOME` wedged a run
for 65 minutes on a blocked write, with every health signal reading normal — the
run looked alive the whole time.

**Source missing from the tree usually means "not synced," not "not declared."**
Read `pyproject.toml` and `uv.lock` before concluding anything: a dependency
declared in an optional extra or a dependency group is simply absent from a `.venv`
that never synced it, and platform markers and transitive packages leave the same
gap. Sync the owning extra or group and read it there. Add a declaration only when
nothing declares what the code genuinely requires, and that change is in scope.

**Ask the interpreter where an import resolves; don't reconstruct a path.**
Distribution and import names differ often enough to mislead (`pyyaml` installs as
`yaml`), so start from a module that already imports it — `mimir/cred_verify.py`
has `import yaml` — and let Python answer:

```bash
uv run python -c "import importlib.util as u; s = u.find_spec('yaml'); print(s.origin, s.submodule_search_locations)"
```

A path reconstructed from the import name instead breaks on editable installs,
namespace packages, and single-file or compiled modules. Searching the tree by name
has its own failure mode: a first-party package can share a name with the dependency
it wraps, so the search returns our own code and reads as the dependency being
absent.

## Branches and merging

- `main` is protected: one approving review, `enforce_admins` on, required status
  checks, and **`dismiss_stale_reviews` enabled** as of 2026-08-05.
- `feature/acp` is the integration branch for the ACP feature (issues #1389–#1392,
  parent #1073). It has **no** protection.

**Verify an approval belongs to the current head.** `reviewDecision` reports the
aggregate, not whether anyone reviewed the commit you are about to merge:

```bash
gh api repos/<owner>/<repo>/pulls/<n>/reviews \
  --jq '.[] | "\(.user.login) \(.state) commit=\(.commit_id[0:9])"'
```

Compare against `headRefOid`. `dismiss_stale_reviews` handles this for approvals on
`main`, but it dismisses **approvals only** — a `CHANGES_REQUESTED` still carries
forward onto a head it never saw, and branches without protection get neither.

**Do not mark a PR ready for review whose integrated suite is red**, even when
every focused command passed. Worklink issue builds run focused tests locally
and publish a draft PR; PR CI (both legs, all checks) is the full-suite evidence.
Keep the PR draft and repair red CI before requesting review.

## Proving a negative

To assert that something did *not* happen — a module was not imported, no task was
created, no adapter was started — scope the claim to the component under test,
prove it from the source, or run it in a child process. Never compare whole-process
or whole-event-loop state. CONTRIBUTING.md has the detail and the ordering.
