# Mimir + Coding Agent Dev Loop Runbook

A Mimir agent builds your issues into pull requests on its own. Your local
coding agent (for example, Claude Code) writes specs, reviews every PR strictly,
and merges, releases, and deploys only what passes. This runbook sets up that
loop on your own GitHub repository.

## The loop at a glance

```mermaid
flowchart LR
    spec["Spec a leaf<br/><i>you + Claude Code</i>"] --> arm["Arm it<br/><i>worklink:ready label</i>"]
    arm --> build["Build and test<br/><i>mimir worklink</i>"]
    build --> pr["Open PR<br/><i>mimir bot account</i>"]
    pr --> review["Strict review<br/><i>Claude Code</i>"]
    review --> gate{"Clean + green?"}
    gate -- "yes" --> merge["Approve + merge<br/><i>pinned to the head</i>"]
    merge --> release["Release + deploy<br/><i>per your go-ahead</i>"]
    release -- "next leaf" --> spec
    gate -- "no: request changes" --> remediate["Remediate<br/><i>mimir, from the review</i>"]
    remediate -- "push fix" --> review
```

Nothing merges until an independent strict review passes. Three actors split the work:

- **You** decide what gets built and grant releases and deploys.
- **Your local coding agent** writes specs, reviews every PR adversarially, and merges only a reviewed head with green CI.
- **The Mimir agent** builds each armed issue in its own checkout, opens the PR from its own bot account, and pushes fixes when a review requests changes.

| Actor | Does | Never does |
| --- | --- | --- |
| You | Approve what to build, grant each release and deploy | Merge unreviewed code |
| Local coding agent | Spec leaves, strict review, merge, release, deploy under a grant | Write the feature code it reviews; deploy without a per-release grant |
| Mimir agent | Build leaves, open PRs, remediate review feedback | Approve or merge its own PRs |
| GitHub | Enforce one approving review, required checks, stale-review dismissal | — |

## Prerequisites

You need two GitHub identities, one always-on host with Docker for the Mimir
agent, and your own workstation for reviews. Budget about two hours for
first-time setup.

| Item | What | Notes |
| --- | --- | --- |
| Your GitHub account | Owns or admins the repo; approves and merges | Your local coding agent acts as this account for reviews and merges |
| Bot GitHub account | A separate user, e.g. `yourname-bot` | Collaborator with **Write** on the repo. Fine-grained PAT (or classic PAT with `repo` scope for private repos) |
| Agent host | Linux or macOS box with Docker | Cultivate/Worklink bots must run in Docker (Linux-only privilege separation via `worklink-execd`). Allow 8 CPUs, 16 GB RAM, 60 GB+ free disk |
| Your machine | Local coding agent, `gh`, `git`, `uv` | Runs reviews and full test suites in worktrees |
| Model access | Subscription or API key | e.g. `codex-plus`, `claude-code`, `openai`, or `anthropic` |
| Mimir + Cultivate | `mimir-agent` (MIT) + `mimir-cultivate` (BUSL-1.1) | Published as matched PyPI wheels for `mimir cultivate setup` (recommended), or installed from a source checkout via `uv sync --all-packages --extra <extras>` |
| Chainlink | Issue tracker the queue reads | Built into the Cultivate Docker image; set `CHAINLINK_BIN` only to use a custom build |
| Chat bridge (optional) | Discord, Slack, or Web UI | How you talk to the agent and receive operator alerts |

Two accounts matter because branch protection requires an approving review from
someone other than the PR author: the bot authors, you approve. Never give your
local reviewer the bot's token.

## Set up the GitHub repo

Branch protection makes the loop safe: the bot can open PRs but cannot merge
them, and every merge needs your approval on the exact head plus green CI.

**1. Add the bot as a collaborator** with Write access, then accept the invite while logged in as the bot.

```bash
gh api -X PUT repos/<owner/repo>/collaborators/<bot-login> -f permission=push
```

**2. Protect `main`.** Require one approving review, dismiss stale approvals on push, include admins, and list your CI job names as required checks.

```bash
gh api -X PUT repos/<owner/repo>/branches/main/protection --input - <<'EOF'
{
  "required_status_checks": {"strict": false, "contexts": ["pytest (3.12)", "frontend"]},
  "enforce_admins": true,
  "required_pull_request_reviews": {"required_approving_review_count": 1, "dismiss_stale_reviews": true},
  "restrictions": null
}
EOF
```

List exact check names from a recent PR with `gh pr checks <n>`.

**3. Make CI cover what reviews rely on.** At minimum: the full test suite on
every supported Python, a lockfile check (`uv lock --check`), and any packaging
or frontend build. Pin third-party GitHub Actions to 40-character commit SHAs.

**4. Turn on security features:** Dependabot alerts and security updates, secret
scanning with push protection, and private vulnerability reporting.

```bash
gh api -X PUT repos/<owner/repo>/vulnerability-alerts
gh api -X PUT repos/<owner/repo>/automated-security-fixes
gh api -X PATCH repos/<owner/repo> --input - <<'EOF'
{"security_and_analysis": {"secret_scanning": {"status": "enabled"},
  "secret_scanning_push_protection": {"status": "enabled"}}}
EOF
```

**5. Have Dependabot watch every dependency.** Group protocol/SDK updates
separately so major bumps never get buried:

```yaml
# .github/dependabot.yml
version: 2
updates:
  - package-ecosystem: "uv"
    directory: "/"
    schedule: {interval: "daily"}
    versioning-strategy: "increase-if-necessary"
    allow:
      - dependency-type: "direct"
    open-pull-requests-limit: 10
    groups:
      agent-protocols:
        patterns: ["mcp", "agent-client-protocol"]
      python-minor-patch:
        patterns: ["*"]
        update-types: ["minor", "patch"]
  - package-ecosystem: "npm"
    directory: "/"
    schedule: {interval: "weekly"}
    groups:
      npm-minor-patch: {patterns: ["*"], update-types: ["minor", "patch"]}
  - package-ecosystem: "docker"
    directory: "/"
    schedule: {interval: "weekly"}
  - package-ecosystem: "github-actions"
    directory: "/"
    schedule: {interval: "weekly"}
```

**6. Releases (if you publish to PyPI).** Use PyPI trusted publishing from a
`publish.yml` workflow triggered by `v*` tags in a GitHub `pypi` environment
with a required reviewer (no stored API token).

## Set up the Mimir agent

> **Recommended 1.0 path (`mimir cultivate setup`):** For most deployments,
> install released `mimir-agent` and `mimir-cultivate` from PyPI and run
> `mimir cultivate setup` (see [Set up a Cultivate agent](plugins.md#set-up-a-cultivate-agent)).
> It verifies your GitHub token, builds the pinned Cultivate Docker image with
> `worklink-execd` (UID 1001/1002), clones `/workspace/<repo>` and the dedicated
> Worklink base, writes `repositories.yaml` and `worklink.yaml`, and verifies
> live health and pollers automatically.
>
> The manual Docker steps below are for operators assembling a custom
> workspace/source Docker deployment (note that `mimir scaffold-docker --mode pypi`
> is core-only and refuses `MIMIR_PLUGINS=cultivate`; use `--mode workspace`
> from a source checkout when scaffolding Cultivate manually).

The agent needs a home directory, a checkout of your repo, two config files, the
bot's GitHub token, and two pollers. See
[Code-building pipeline](code-building-pipeline.md) and
[Configuration reference](configuration.md) for full key references.

Every `docker compose` command below runs **from the agent home**
(`cd ~/agents/my-agent`). In the **operator's host shell**, export plugin
selection before setup, scaffolding, and every Compose command:

```bash
export MIMIR_PLUGINS=cultivate
export MIMIR_ENABLE_OPENCODE=1
```

Keep these exports in the operator-controlled supervisor environment, never in
`<home>/.env` or `compose.env`.

**1. Install Mimir + Cultivate and create a home.**

```bash
# Install both core and Cultivate from a source checkout (or install released wheels from PyPI for `mimir cultivate setup`).
git clone https://github.com/SquashMerge/mimir.git && cd mimir
uv sync --all-packages --extra codex-plus --extra discord   # plain `uv sync` drops Cultivate
uv run --no-sync mimir setup --home ~/agents/my-agent       # add --model / --subscription to choose a model
# Point saga.toml database paths at the container mount (/mimir-home):
sed -i.bak -E 's#^(db_path|metrics_db_path) = ".*/\.mimir/#\1 = "/mimir-home/.mimir/#' ~/agents/my-agent/saga.toml
```

**2. Install the Cultivate skills that run the loop.** Setup and startup seed
default Cultivate skills (including `<home>/skills/cultivate-chainlink-orchestrator/`).
GitHub skills are optional: run
`mimir skills install --forge github --home ~/agents/my-agent` (or
`mimir skills install cultivate:github-poller --home ~/agents/my-agent`).
Inspect available skills with `mimir skills list-optional` and use `--restore`
to back up and replace modified skills (backups go to
`<home>/.mimir/plugin-skill-backups/`).

- **`worklink-ready-queue`** reads `chainlink issue ready`, claims issues labelled `worklink:ready`, and starts `mimir worklink run <id> --autonomous` for each (needs `WORKLINK_REPO`).
- **`github-activity`** turns reviews, CI failures, and merge conflicts on the bot's own PRs into remediation turns.
- **Environment filtering:** pollers strip `*_TOKEN`, `*_API_KEY`, `*_SECRET`, `*_PASSWORD`, and `MIMIR_*` unless listed in `pass_env` (tunable via `<home>/pollers-overrides.yaml`). Missing tokens fall back to `gh auth token`.

**3. Add your test runner to the image.** The base PyPI-mode image ships without
`uv`, so `uv run pytest -q` needs a skill fragment (stitched into the generated
Dockerfile as root before the runtime user is created):

```bash
mkdir -p ~/agents/my-agent/skills/uv-runtime
cat > ~/agents/my-agent/skills/uv-runtime/dockerfile.fragment <<'FRAG'
# uv for the repository test gate (uv run pytest).
COPY --from=ghcr.io/astral-sh/uv:0.12.18 /uv /uvx /usr/local/bin/
FRAG
```

The directory has no `SKILL.md`, so the agent never loads it as a skill.

**4. Generate the Docker files.** Re-run whenever you add or remove a skill,
plugin, or fragment. Use `--mode workspace` from a source checkout when
`MIMIR_PLUGINS=cultivate` is exported (`--mode pypi` is for core-only scaffolds
and refuses Cultivate — use `mimir cultivate setup` for PyPI Cultivate):

```bash
mimir scaffold-docker --home ~/agents/my-agent --service-name my-agent --mode workspace \
  --extras "codex-plus,discord,mcp"
```

With Cultivate selected, the image runs s6 `/init` as root, supervising `mimir`
(fixed UID/GID `1001:1001`) and the separate `worklink-execd` executor (UID
`1002`). Do not override UIDs with `USER_UID`/`USER_GID`. The compose file binds
the web port to `127.0.0.1`; set `MIMIR_API_KEY` if you expose it further.

> **Known issue (`mimir scaffold-docker`):** the generated `compose.yml` currently fails to parse (`yaml: line 28, column 29: mapping values are not allowed in this context`) because a `\n` in a usage comment is emitted as a real newline. Until fixed, rejoin that comment line after each scaffold run:
>
> ```bash
> cd ~/agents/my-agent && python3 - <<'PY'
> p = "compose.yml"; s = open(p).read()
> open(p, "w").write(s.replace("printf 'MIMIR_ENABLE_CLAUDE_CODE=1\n'", "printf 'MIMIR_ENABLE_CLAUDE_CODE=1\\n'"))
> PY
> docker compose config --services     # must print your service name
> ```

**5. Clone your repo and create the PR checkout lease root on the same filesystem.**
Remediation needs `MIMIR_PR_CHECKOUT_LEASE_ROOT` to be an existing non-symlink
directory writable by the runtime user on the same filesystem as the repo
(leases use hardlinks):

```bash
mkdir -p ~/agents/my-agent-work/.pr-leases
git clone https://github.com/<owner/repo>.git ~/agents/my-agent-work/<repo>
```

Mount the work directory via `compose.override.yml` in the agent home
(`scaffold-docker` never overwrites it):

```yaml
services:
  my-agent:                                  # your --service-name
    volumes:
      - ~/agents/my-agent-work:/workspace    # repo at /workspace/<repo>, leases at /workspace/.pr-leases
```

**6. Describe the repo: `<home>/repositories.yaml`.**

```yaml
repositories:
  - slug: <owner/repo>
    root: /workspace/<repo>          # path as the agent sees it
    mode: rw
    origin: https://github.com/<owner/repo>.git
    base_branch: main
    test_command: uv run pytest -q
    test_suites:
      - name: python
        command: uv run pytest -q
        default: true
        selector_prefixes: [tests/]
```

`GITHUB_REPOS` and `MIMIR_FILE_TOOL_ROOTS` are derived from this file; do not
set conflicting values by hand.

**7. Configure builds: `<home>/worklink.yaml`.**

```yaml
repository: <owner/repo>
defaults:
  backend: opencode                     # the shipping builder; feature_factory handles epics
  max_concurrent: 2                     # builds at once; size to the host
  # Required for autonomous runs. It accepts that builds run as local subprocesses
  # that share the host filesystem and are not network-isolated.
  allow_autonomous_local_subprocess: true
```

Leave `backends.opencode.bash_allowlist` unset so Mimir derives it from
`test_command` (for `uv run pytest -q`, the derived list is `["git *", "uv *"]`).
If you set it manually, entries are anchored globs (`*` and `?` only):
`"uv run pytest"` refuses `uv run pytest -q`, while `"uv run pytest *"` admits
arguments; always keep `"git *"`.

**8. Put each setting where it's read.**

- **`compose.env` is the container's runtime environment.** It supplies ordinary
  settings (never `MIMIR_PLUGINS`). `start.sh` reads it to configure Git
  identity and log `gh` in with `GITHUB_TOKEN`:

  ```bash
  GITHUB_TOKEN=<bot classic PAT, repo scope>    # the one credential worklink and the pollers use
  MIMIR_GITHUB_SELF_LOGIN=<bot-login>           # marks the bot's own PRs for remediation
  GH_USER_NAME=<bot-login>                      # commit author, set by start.sh
  GH_USER_EMAIL=<bot-login>@users.noreply.github.com
  MIMIR_PR_CHECKOUT_LEASE_ROOT=/workspace/.pr-leases   # same filesystem as the repo root
  ```

- **Build versus runtime:** `MIMIR_ENABLE_OPENCODE=1` installs OpenCode at build
  time (rebuild after changing); `MIMIR_PLUGINS=cultivate` selects Cultivate at
  runtime and scaffold time. Keep both exported in the operator shell, never in
  `<home>/.env`.

Verify `GITHUB_TOKEN` with `mimir verify-cred GITHUB_TOKEN` before first boot
(`start.sh` runs `gh auth login --with-token` under `set -e`), and do not set a
conflicting `GH_TOKEN`.

**9. Build, then check prerequisites before first boot.** Verify lease-root
permissions with a one-off container before starting Mimir:

```bash
cd ~/agents/my-agent
docker compose build                       # Cultivate fixes mimir UID/GID at 1001:1001
docker compose run --rm --no-deps --entrypoint sh my-agent -c '
  su -s /bin/sh mimir -c "
    id                                     # mimir, uid/gid 1001 with Cultivate selected
    test -d /workspace/.pr-leases -a ! -L /workspace/.pr-leases -a -w /workspace/.pr-leases && echo lease-root-ok
    uv --version && cd /workspace/<repo> && uv run pytest -q
    env | cut -d= -f1 | grep -E \"^(GITHUB_TOKEN|MIMIR_GITHUB_SELF_LOGIN|GH_USER_NAME|GH_USER_EMAIL|MIMIR_PR_CHECKOUT_LEASE_ROOT|MIMIR_PLUGINS)$\""'
```

If `lease-root-ok` does not print: on Linux `sudo chown 1001:1001 ~/agents/my-agent-work/.pr-leases`
(ensure the checkout is traversable by UID 1001 without recursively chowning
it); on macOS check your Docker/OrbStack share permissions. Never pass
`USER_GID` to a Cultivate image.

**10. Restrict chat access.** Add yourself as `admin` in
`<home>/state/identities.yaml` via `mimir identities add` and leave
`MIMIR_OPEN_BRIDGE` off.

**11. Start and verify.**

```bash
cd ~/agents/my-agent
docker compose up -d
docker compose logs -f
docker compose exec my-agent git config --global user.name    # must print <bot-login>
curl -s http://127.0.0.1:<port>/health
```

Chainlink initializes at `<home>/.chainlink/` on first boot. Dry-run a leaf with
`mimir worklink run <id> --home <home> --repo <path> --dry-run`.

## Set up your local coding agent

**1. Separate GitHub identity in `gh`.** Log in as your own operator account
(never store the bot token as this machine's default auth):

```bash
gh auth login
gh auth status
export GH_TOKEN=$(gh auth token --user <you-gh>)
git -c credential.helper= -c credential.helper='!gh auth git-credential' push -u origin <branch>
```

**2. Standing rules in your repo's `CLAUDE.md`.**

```markdown
# Working in this repository as an agent

## Roles
- The mimir agent builds issues into PRs from the bot account <bot-login>.
- You (local reviewer) review those PRs, merge them, and cut releases. Never write the feature code you review.
- Merging any <bot-login> PR is pre-approved when the review is clean and CI is fully green.
- Releases and deploys need an explicit go-ahead each time.

## Review standard
- Any concern = request changes. Never approve with nits.
- Start every re-review with `git range-diff`. A rebase-only push gets a short request-changes review.
- Mutation-test every fail-closed guard and confirm a named test fails.
- Evidence = the full suite on the PR merged into current main, plus green CI.
- Live-check anything that crosses an external boundary (APIs, protocols, CLIs).

## Merge gate
- Approve the exact head; merge with `gh pr merge --squash --match-head-commit <sha>`.
- Never `gh pr merge --auto`.
- Close the tracker issue only after the PR shows MERGED.

## Safety
- Never print secrets; read env files by key only.
- Never `uv sync` or `uv run` in a live deployment checkout.
- Tag a rollback image before every deploy; capture logs across every stop.
```

**3. PR watcher.** Run in the background so it exits whenever the bot opens a PR
or pushes a new head, printing exact `PR=SHA` pairs. Acknowledge **only** the
pairs whose reviews you launch so a concurrent PR is never skipped:

```bash
#!/bin/bash
# watch_prs.sh <owner/repo> <bot-login>: exit and print the new PR=SHA pairs when any
# open PR by <bot-login> is new or has a new head. Acknowledge with ack_prs.sh.
REPO="$1"; BOT="$2"
STATE_DIR="$HOME/.cache/pr-watch"; mkdir -p "$STATE_DIR"
STATE="$STATE_DIR/${REPO//\//_}.acked"; touch "$STATE"
while true; do
  CUR=$(gh pr list -R "$REPO" --author "$BOT" --state open --limit 50 \
        --json number,headRefOid --jq '.[]|"\(.number)=\(.headRefOid)"' | sort -u)
  NEW=$(comm -13 <(sort -u "$STATE") <(echo "$CUR"))
  if [ -n "$NEW" ]; then echo "$NEW"; exit 0; fi
  sleep 120
done
```

```bash
#!/bin/bash
# ack_prs.sh <owner/repo> <PR=SHA>...: record exactly the pairs whose reviews you launched.
REPO="$1"; shift
STATE_DIR="$HOME/.cache/pr-watch"; mkdir -p "$STATE_DIR"
STATE="$STATE_DIR/${REPO//\//_}.acked"; touch "$STATE"
printf '%s\n' "$@" >> "$STATE"
sort -u -o "$STATE" "$STATE"
```

**4. Parallel review subagents.** Launch each PR review in its own subagent and
fresh `git worktree` off `origin/main`, removing the worktree afterward.

## The loop step by step

1. **Spec a leaf:** write a Chainlink issue containing `Acceptance criteria:`,
   `Review criteria:`, `Worklink notes:` (`- Scope:`, `- Out of scope:`,
   `- Suggested test command:`), and at least one column-0 `- [ ] ` checklist
   item. Validate with `mimir_cultivate.worklink.planning.missing_leaf_template_parts`
   (must return `[]`). Mark live checks `REVIEWER ONLY`.
2. **File and arm:**
   ```bash
   chainlink issue create "<title>" --description "$(cat leaf.md)" --priority medium
   chainlink issue block <this-id> <blocker-id>
   chainlink issue label <this-id> worklink:ready
   ```
3. **Build:** `worklink-ready-queue` polls every 10 minutes, claims ready leaves
   lowest ID first, builds in an isolated checkout, runs the configured test
   gate, pushes a branch, opens the PR, and transitions the issue to
   `worklink:review`.
4. **Strict review:** check every acceptance criterion with `file:line`, run
   `git range-diff` on re-reviews, mutation-test every fail-closed guard, verify
   the full suite merged onto current `main` plus green CI, and run reviewer-only
   live checks.
5. **Remediate:** `CHANGES_REQUESTED` triggers `github-activity` within ~15
   minutes to edit, test, push, and re-request review.
6. **Merge gate:** approve the exact head and merge pinned to it:
   ```bash
   H=$(gh pr view <n> --json headRefOid --jq .headRefOid)
   gh api -X POST repos/<owner/repo>/pulls/<n>/reviews -f commit_id=$H -f event=APPROVE -f body="<evidence>"
   gh pr merge <n> --squash --match-head-commit $H
   gh pr view <n> --json state --jq .state     # must print MERGED
   ```
7. **Close the leaf:** close the Chainlink issue only after `MERGED` (or let
   Worklink's 30-minute merge reconciliation sweep close it), then rebase
   conflicting sibling PRs.
8. **Release (per grant):** bump version, run
   `python scripts/changelog_collect.py X.Y.Z --date YYYY-MM-DD`, merge the
   release PR, tag `vX.Y.Z`, approve the `pypi` environment, and verify install.
9. **Deploy (per grant):** check disk (`>= 60 GB`), tag a rollback image, back
   up Compose/env files, capture `docker logs -f` across
   `docker compose up -d --build --force-recreate`, and verify `/health`,
   version, clean stop, and error-free logs.

## Rules that keep it safe

- **Review:** any concern = request changes (no approve with nits); mutation-test
  every fail-closed guard; `git range-diff` every re-review; treat PR CI (both
  legs) + merged full suite as evidence (a test failing only in the full suite
  is leaking ambient state, not flaky); live-check external boundaries.
- **Merge:** approve and pin `--match-head-commit <sha>`; never use
  `gh pr merge --auto`; remember stale-review dismissal clears approvals only,
  not `CHANGES_REQUESTED`; close tracker issues only after `MERGED`.
- **Specs:** keep builder criteria verifiable from the checkout alone (note that
  `local_subprocess` has `network_isolated=False, shared_filesystem=True`);
  ground criteria in `main` with `file:line`; use plain non-secret test
  sentinels (never `sk-…` or JWT shapes).
- **Operations:** get an explicit grant per release/deploy; keep rollback images
  and config backups; capture `docker logs -f` across stops; never run
  `uv sync` or `uv run` in a live deployment checkout; read secret files by key
  only; keep `>= 60 GB` free disk.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Leaf stays `worklink:ready` | `max_concurrent` full, open blocker, or recorded dispatch incident | Check `chainlink issue show <id>` and `state/pollers/worklink-ready-queue/run-<id>.log`; clear fixed incidents with `mimir worklink clear-incident` |
| Immediately `worklink:blocked` ("template validation failed") | Missing required section or column-0 `- [ ] ` | Validate with `missing_leaf_template_parts`, update description, unlabel `worklink:blocked`, re-add `worklink:ready` |
| Blocked: "staged path contains a secret-shaped token" | Realistic fake token in a test | Replace with a plain sentinel string and re-arm |
| `CHANGES_REQUESTED` ignored | `github-activity` stopped or wrong `gh` auth | Confirm `GITHUB_TOKEN` in `pass_env` and `MIMIR_GITHUB_SELF_LOGIN` matches the bot |
| Tests pass alone, fail in full suite | Ambient state leak (`os.environ`, `sys.modules`, tasks) | Reproduce with `-o addopts=''` alongside the leaking test |
| Unclean shutdown on deploy | Stop grace period shorter than turn drain | Raise supervisor/Compose stop grace periods and inspect captured logs |

## Copy-paste prompts for your local coding agent

Replace `<owner/repo>`, `<bot-login>`, and `<you>` with your values.

**Bootstrap**

```text
Read this runbook: <path or URL>. Set up the build/review/remediate/merge/deploy loop for <owner/repo>,
with bot <bot-login> and me as <you>. Show me each command that changes GitHub settings, a server, or a
running service before running it. Write the CLAUDE.md block into the repo as a PR, then take one tiny
smoke-test leaf through the loop.
```

**File a leaf**

```text
File a worklink leaf for: <what you want>. Ground it in current main with file:line, use the strict leaf
template, validate with missing_leaf_template_parts, mark live checks REVIEWER ONLY, declare blockers
with chainlink issue block, and arm with worklink:ready. Report the issue ID.
```

**Review a PR**

```text
Strictly review PR #<n> against chainlink #<id>'s description. Range-diff against the last head you
reviewed, mutation-test every fail-closed guard, verify the full suite merged into main plus green CI,
and run reviewer-only live checks. Request changes with file:line on any issue; if clean, approve and
merge with --match-head-commit, confirm MERGED, then close the chainlink issue.
```

**Watch the loop**

```text
Start watch_prs.sh in the background. When it exits, launch a strict review subagent for each printed
PR=SHA pair, acknowledge those exact pairs with ack_prs.sh, then re-arm the watcher. Report each verdict
in two lines.
```

**Release / Deploy**

```text
Cut release <x.y.z>: open the release PR using scripts/changelog_collect.py, wait for approval and green
CI, merge, tag v<x.y.z>, approve the pypi gate, and confirm the package is live. Do not deploy without
a separate grant.
```
