# OpenCode 2.4.3 compatibility review (2026-12-02)

## Version and factory decision

The npm registry's stable latest was **2.4.3**, published
2026-11-29T19:34:46.275Z. No newer stable 2.4.x exists, so use the owner's
requested latest rather than the minimum zombie-fix patch.

The published `opencode2-feature-factory@0.15.0` requires Node >=22, peers
`solid-js ^1.9.0` and `@opentui/solid >=0.5.17`, and exact
`feature-factory: 0.15.0`. There is no conflicting CLI/SDK peer constraint.
The [0.15.0 changelog](https://github.com/jasoncarreira/feature-factory/blob/prime-agent-feature-factory-v0.15.0/CHANGELOG.md#0150)
describes the removal of `story-reader` and the repair journal. See
[`../feature_factory_0_14_3/PROVENANCE.md`](../feature_factory_0_14_3/PROVENANCE.md)
for the retained-run probe.

A freshly downloaded 0.15.0 pair registers its active server plugin, both drivers,
ten specialists, `/feature` command and skill on OpenCode 2.4.3.
`factory-result.json` is the reduced **observed** registration result.
No provider turn, factory workflow, live deployment or Docker was run.
TUI was not tested.

### CI image-install repair

The first image CI build failed before starting OpenCode: npm returned `ETARGET`
for `@babel/helper-validator-identifier@^7.29.17`, through the factory's
auto-installed TUI peer graph. The image now installs the CLI, Codex and telemetry
normally, then the unchanged factory pair with `--legacy-peer-deps`. This omits
TUI peers rather than changing factory versions or overriding Babel dependencies.
The server entrypoint imports Node built-ins and its own modules, not TUI peers.

On 2026-12-02 both commands succeeded with the then-pinned factory pair in a
fresh global scratch prefix. The equivalent commands with the current pin are:

```sh
npm install --global --prefix "$SCRATCH/runtime" @opencode/cli@2.4.3 @openai/codex@0.139.0 @devtheops/opencode-plugin-otel@2.1.0 --no-audit --no-fund
npm install --global --prefix "$SCRATCH/runtime" --legacy-peer-deps feature-factory@0.15.0 opencode2-feature-factory@0.15.0 --no-audit --no-fund
uv run python tests/fixtures/worklink/opencode_2_3_0/probe.py --version 2.4.3 --output "$SCRATCH/ci-probe" --scratch-root "$SCRATCH" --binary "$SCRATCH/runtime/bin/opencode" --factory-package "$SCRATCH/runtime/lib/node_modules/opencode2-feature-factory"
```

The factory-registration probe was repeated with 0.15.0 and both server children
were awaited (exit 143). All expected agents, skill and command were present,
and the replacement-permission check passed. Only the factory capture was
refreshed; the retained credential and API captures below are still from the
original OpenCode upgrade.

## Reproduction and retained evidence

Use an isolated scratch prefix (below, `SCRATCH` is an absolute writable directory):

```sh
npm view @opencode/cli dist-tags time --json
npm view opencode2-feature-factory@0.15.0 peerDependencies engines dependencies --json
npm install --prefix "$SCRATCH/install" @opencode/cli@2.4.3 --no-audit --no-fund
npm install --prefix "$SCRATCH/install" --legacy-peer-deps opencode2-feature-factory@0.15.0 feature-factory@0.15.0 --no-audit --no-fund
uv run python tests/fixtures/worklink/opencode_2_3_0/probe.py --version 2.4.3 --output "$SCRATCH/contract" --scratch-root "$SCRATCH" --binary "$SCRATCH/install/node_modules/@opencode/cli-linux-arm64/bin/opencode" --factory-package "$SCRATCH/install/node_modules/opencode2-feature-factory"
uv run python tests/fixtures/worklink/opencode_2_4_3/summarize.py "$SCRATCH/contract" "$SCRATCH/install/node_modules/@opencode/cli-linux-arm64/bin/opencode"
```

The recipe now omits TUI peers as in the repaired image; the original capture
included them and produced the warning above.
The historical probe now accepts explicit version/output/scratch arguments; its
defaults still reproduce 2.3.0. It constructs environments from scratch, uses
only synthetic credentials, isolated HOME/XDG directories and a random Basic
password. Both plain `serve` children are terminated and awaited (exit 143).
The queued prompt has `resume: false` and never executes.

`contract-review.json` retains:

- Native arm64 binary SHA-256
  `fc5b7d0be9244aa524cc462a9680206199ee1495f86f697c755168af7b9f48c9`.
- The hash of the formatted complete `/openapi.json` (large document stays in
  scratch), the 18 compared Worklink operations, 270 transitively referenced
  schemas and all difference paths relative to the historical 2.3.0 contract.
- Byte-exact offset/source excerpts of the OAuth staleness predicate and its
  resolver, proving `expires=0` still bypasses on-use refresh.
- The credential and inbox schemas copied from that document.

`probe-result.json` retains wire response bytes except unrelated config/HTML
pages. IDs, timestamps and scratch paths are unmodified. No generated password
or real credential is retained. `auth-import-result.json` records the real
import/export roundtrip: 401 unauthenticated, successful create/replace/delete,
empty CLI import output, and read-only DB confirmation that `method_id` remains
NULL. The method is still in `value.methodID`; `expires=0` survives roundtrip.
Neither provider refresh nor revocation/subscription validity is claimed.

## Changelogs reviewed and runtime implications

- [2.3.1](https://opencode.ai/changelog/v2.3.1): native process-daemon cleanup
  fixes finished-shell zombies (#64266/#64251 in the actual changelog; #64160
  describes automations, not that fix). Shell timeouts now background running
  commands, rather than killing them; foreground timeout 0 selects the default.
  Worklink's executor RPC timeouts are independent. Keep message-history, inbox,
  descendant and shell quiescence checks for completion/cancellation.
  Background compaction still uses an existing inbox variant.
- [2.3.2](https://opencode.ai/changelog/v2.3.2): prompt caching/webfetch changes,
  no change to these credential/session interfaces.
- [2.4.0](https://opencode.ai/changelog/v2.4.0): exact plugin pins do not
  auto-update; keep factory's exact pin. Plugins load asynchronously: the probe
  explicitly polls active registration; `/api/info` still means server readiness,
  not plugin/provider availability. Explicit model/profile configuration stays.
  Copilot stops consuming GITHUB_TOKEN, but it remains Worklink's publishing
  token, not a provider credential. Image-tool aliases, Code Mode session paths,
  MCP protocol probing and assistant part-row storage do not change Worklink's
  HTTP calls. DB writes/migrations stay exclusively OpenCode-owned. Headless
  registration is unaffected by TUI peer changes.
- [2.4.1](https://opencode.ai/changelog/v2.4.1): TUI peers are relaxed again;
  SQLite/compaction fixes do not change the HTTP history envelope.
- [2.4.2](https://opencode.ai/changelog/v2.4.2): inputs can unarchive sessions;
  Worklink creates exclusive sessions and never replays input during reconnect.
  Native moving can move subagents; Worklink does not use move to relocate work.
  New tool-visibility/automation behavior does not change admission identity.
- [2.4.3](https://opencode.ai/changelog/v2.4.3): additional native PTY exit
  cleanup (#66720). Request gzip support does not require Python clients to
  compress bodies; observed uncompressed API requests succeed. ChatGPT
  multi-account registration fixes leave the supported import shape unchanged.

## API and integration conclusions

The 18-operation comparison adds descriptions, event variants (jobs/push/space),
typed initial `server.connected` data, and a `SkillLoadError` 502 prompt response.
The client already accepts arbitrary event data and fails non-2xx responses;
none of these is completion evidence. Location queries retain deepObject
encoding and interrupt retains `resume=false`.

Credential create/list/delete, environment replacement, session IDs, message
history, and all four `Session.Inbox.Info` variants are unchanged in shape:
`user | synthetic | compaction | move`. The new queued-input probe **observes**
only `log.synced`, an empty message list and one queued input, not a provider
lifecycle. Worklink continues deciding execution from history alone; the older
2.2.7 live-provider capture and the 2.3.0 schema-backed execution fake remain
explicitly historical/synthetic. They are not relabelled as new provider runs.

`worker_client.py` talks to the root executor, not the CLI shell tool. Its
generation/session-ID handle, uncertain-admission recovery and strict readiness
checks remain unchanged; a regression test runs its handle parser against the
new binary's captured session ID. Credential and session focused suites still
exercise the retained flows. Day-long zombie behavior and the operator Dockerfile
mirror are post-release operator checks, not claims made by this capture.
