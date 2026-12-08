# Repo-declared project tools

Cultivate setup reads `.mimir/tools.toml` from the configured repository branch
and installs declared tools in the deployment image. This is an operator-trusted
installation declaration, not a worker-checkout configuration or a permission
grant. Installing a command **does not add bash permissions** to OpenCode,
Claude, or Worklink. Existing authorization and allowlists still apply.

Start with [the annotated example](project-tools.example.toml). It is deliberately
**NONDEPLOYABLE**: its identities, URLs, versions and replacement hashes are
illustrative, not verified release pins. Supply independently verified artifacts
and the actual Python dependency closure before using it.

## Manifest v1

The only top-level keys are required integer `version = 1` and optional `tool`
(an array of tables, empty by default). Input must be UTF-8, at most 65,536 bytes,
with at most 32 tools. Unknown kinds, keys (including nested keys), wrong types,
missing fields, duplicate logical names and duplicate exported commands fail;
nothing is silently skipped. Booleans are not integers. Errors locate the field,
for example `.mimir/tools.toml: tool[2].dependency[1].hashes`; TOML syntax errors
retain their parser location.

Logical `name` values match lowercase ASCII `[a-z0-9][a-z0-9._-]{0,213}`.
Exported command names match `[a-z0-9][a-z0-9._+-]{0,127}` and cannot be paths.
Logical names and selected commands need not match.

Every kind accepts optional `version_args`, default `["--version"]`. Explicit
`[]` is valid. There may be at most 16 nonempty string arguments, each at most
256 UTF-8 bytes and together at most 4,096 bytes, with no control characters.
They are appended literally to the command prefix: no shell, interpolation,
shell splitting, pipes or redirections. A shell-looking argument stays an argument.

### npm

Allowed keys: `kind`, `package`, `version`, `integrity`, `name`, `bin`,
`version_args`, `env`.

- Required `kind = "npm"`, public lowercase `package` (optionally `@scope/name`),
  exact SemVer `version` (prerelease/build suffix allowed), and `integrity`.
  Ranges, tags, aliases, URLs and whitespace are not version pins.
- `integrity` is one canonical `sha512-<base64>` SRI decoding to 64 bytes.
- Optional `name` defaults to the unscoped package name, or `scope--package`
  for a scoped package. Optional `bin` selects a top-level package bin key,
  defaulting to its package basename without the scope. Changing `name` does
  not select a different command.

Setup fetches exact matching metadata and independently verifies the declared
tarball SHA-512 **before npm consumes it**; registry integrity does not replace
the declaration. Inspection requires one `package/` root, matching
`package.json` name/version, no duplicate JSON keys and a safe selected bin.
Only that main-package contained regular bin is exported, not dependency bins.

Node deployments use `/usr/local/bin/npm`; Rust/Python deployments use
`/usr/bin/npm` from the NodeSource base. The fixed image mapping is validated,
not looked up through ambient PATH, and creates no new npm alias. Installation
uses:

```text
<selected-absolute-npm> install --prefix <final-npm-prefix> --ignore-scripts --omit=dev --no-audit --no-fund --package-lock=true --registry=https://registry.npmjs.org <verified-local-tarball>
```

npm runs as uid/gid 1002 with no supplementary groups, never as root. The final
`/opt/mimir-tools/<name>/npm` prefix starts empty, worker-owned mode 0700 under
a root-owned 0755 tool directory. The verified tarball is outside that writable
prefix: staging and artifact parents are root:1002 mode 0710 and the tarball
root:1002 mode 0640. Hashing and protection finish before launch. Writable
HOME/cache/TMP are a separate private uid/gid 1002 subtree, not an artifact parent.
The constructed environment clears npm/Node/Git/SSH/registry credentials and
configuration, uses `/dev/null` configs, disables Git prompts and fixes PATH.
The process group is retired before root audits and seals the result; temporary
staging/cache are cleaned on success or failure.

**Pinning scope:** only the top-level tarball is operator-pinned. Transitive
dependencies remain npm-resolved with npm-managed integrity/extraction; the
generated lock is retained, not an operator-pinned closure or a promise of
byte-for-byte reproducibility. Lifecycle scripts are disabled for main and
dependencies; no `npm exec`, `npx` or lifecycle-based bin discovery runs.
The custom downloader's network guarantees below do **not** cover npm's internal
dependency transport. No new transitive-pin requirement is imposed.

### rustup-component

Allowed keys: `kind`, `name`, `version_args`, `env`. Required
`kind = "rustup-component"` and `name` identify the component and logical tool.
It inherits the exact deployment Rust toolchain; there is no independent
version or digest field. Node/Python deployments reject it before writes/builds.

| `name` | Component | Exported proxies | Version command prefix |
|---|---|---|---|
| `clippy` | `clippy` | `cargo-clippy`, `clippy-driver` | `cargo clippy` |
| `rustfmt` | `rustfmt` | `cargo-fmt`, `rustfmt` | `rustfmt` |
| `rust-analyzer` | `rust-analyzer` | `rust-analyzer` | `rust-analyzer` |

Other components, noncommand/LLVM and nightly-specific layouts are v1 limits.
Installation uses `RUSTUP_HOME=/opt/rustup`, `CARGO_HOME=/opt/cargo` and:

```text
/opt/cargo/bin/rustup component add --toolchain <exact-deployment-version> <component>
```

The existing rustup 1.28.2, default profile, deployment pin and upstream checksums
are unchanged. Setup verifies the component on that exact toolchain. It never
installs permanently into a worker cargo cache.

The only collision exception is a recognized Rust proxy. Its anchor
`/opt/cargo/bin/rustup` must be a root-owned regular executable with immutable
ancestors and no group/other-write bits. A mapped cargo-bin proxy must be
root-owned and either a regular hardlink sharing the anchor's device/inode or
a symlink chain wholly inside `/opt/cargo/bin` resolving to that anchor.
Cycles, dangling/escaping links and unrelated executables fail. An existing
`/usr/local/bin/<proxy>` must be a root-owned symlink storing exactly
`/opt/cargo/bin/<proxy>`, with that cargo-bin proxy validated first.
Validate before and after installation; preserve recognized occupants.
Only a missing collision-free local alias may be added to an existing validated
proxy. A missing required cargo-bin proxy fails, rather than inventing one.
Unrelated occupants in any other collision directory still fail.

### uv-tool

Allowed keys: `kind`, `package`, `version`, `hashes`, `dependency`, `name`,
`bin`, `version_args`, `env`.

- Required `kind = "uv-tool"`, Python distribution `package`, exact `version`,
  and nonempty unique `hashes = ["sha256:<64-lowercase-hex>", ...]`.
- Optional `[[tool.dependency]]` entries permit only required `package`,
  `version`, `hashes`, with the same rules.
- Distribution normalization lowercases and collapses runs of `-`, `_`, `.`
  to `-`. Repeated normalized distributions, including the main distribution
  among dependencies, fail. `name` and `bin` default to the normalized main
  distribution. `bin` selects one main-distribution `console_scripts` entry.
- Versions permit numeric release segments followed, in order, by an optional
  prerelease (`aN`, `bN` or `rcN`), optional `.postN`, then optional `.devN`.
  Operators, wildcards, epochs, local
  versions, extras, markers, URLs, editables and requirements directives fail.

Declare the **complete active runtime dependency closure** for the deployment
platform/interpreter, each member exactly versioned and hashed. Multiple hashes
can cover architecture-specific wheels. Source builds are refused: hash mode
alone does not hash build dependencies. A missing compatible wheel fails.
Requirements are generated from typed entries sorted by normalized name as
`package==version --hash=sha256:<digest> ...`, never raw requirements text.

The tool uses the existing image `/usr/local/bin/python`, independently of the
project's Python pin, with no interpreter download. The venv is created at its
final absolute path and never relocated:

```text
/usr/local/bin/uv --no-config --no-python-downloads --no-preview venv --no-project --no-relocatable --python /usr/local/bin/python /opt/mimir-tools/<name>/venv
/usr/local/bin/uv --no-config --no-python-downloads --no-preview pip install --python /opt/mimir-tools/<name>/venv/bin/python --require-hashes --only-binary :all: --default-index https://pypi.org/simple --requirements /opt/mimir-tools/<name>/requirements.txt
```

Resolution remains enabled: no `--no-deps` (which could hide missing closure),
and no conflicting `--no-build`. The constructed environment fixes PATH/locale
and private HOME/config/cache, including an intentional private `UV_CACHE_DIR`;
it excludes ambient `UV_CONFIG_FILE`, other `UV_*`, `PIP_*`, `VIRTUAL_ENV`,
Python injection, indexes, constraints, overrides, credentials and proxies.
Each tool gets a fresh cache, removed before audit, so previously source-built
cached wheels cannot bypass the policy.

Metadata discovery uses final-venv Python `-I -S` and stdlib
`importlib.metadata.distributions(path=[explicit-site-packages])`, with that
path computed from interpreter version and venv root. It does not import
packages, execute `.pth`, or add site-packages to `sys.path`. Installed main
name/version and runtime closure must exactly match declarations; the selected
main console script must have valid module/attribute syntax and a contained
regular generated script. Only that script is exported, not venv Python or
dependency commands.

The repository-resolved uv pin is preserved. The reviewed compatibility set is
initially **exactly 0.11.0**; uv-tool entries with other workflow overrides fail
before deployment writes/builds. Without uv-tool, unrelated uv overrides remain
unchanged. Rust/Node add the reviewed uv bootstrap only when needed; Python
reuses uv. No declaration means no new prerequisites.
The semantics were reviewed against immutable upstream source/tests at
[`1f31f0e9fbcfcf95aed89b44a376596e14b40e06`](https://github.com/astral-sh/uv/tree/1f31f0e9fbcfcf95aed89b44a376596e14b40e06),
not inferred from a different host uv or a flag probe.

### archive or raw release binary

Allowed keys: `kind`, `name`, `url`, `sha256`, `targets`, `bin`, `strip_components`,
`version_args`, `env`. Required: `kind = "archive"`, `name` (also the command), `bin`,
and either a single source (`url` and `sha256`) or a `targets` table.
`strip_components` defaults to integer 0, range 0..16.

Each source requires a credential-free HTTPS `url` and a lowercase 64-hex `sha256`.
For platform-specific releases, use `[tool.targets.aarch64-unknown-linux-gnu]`
for `linux/arm64` and `[tool.targets.x86_64-unknown-linux-gnu]` for `linux/amd64`.
Each table has its own URL and digest. Include an entry for every image platform
you deploy to; setup fails if the selected image has no entry. A `targets`
table cannot be combined with top-level `url` or `sha256`.

For `https://github.com/<owner>/<repo>/releases/download/<tag>/<asset>` URLs in
the declaring repository, setup fetches the selected asset with its existing
GitHub token (Contents access), including for private repositories. It verifies
the declared digest on the host and stages the asset in the deployment's Docker
context. The image installer rechecks the digest and installs it offline.
The token is sent only to GitHub's API and is never passed to redirects, the
build context or the image. Other URLs are still downloaded anonymously during
the image build. Keep the private deployment directory and image private if the
release bytes are private.

`bin = "."` selects the verified downloaded file itself. Stripping must be
omitted or 0. Nonempty bytes are installed directly as
`/opt/mimir-tools/<name>/payload/<name>` mode 0755: no sniffing, extraction or
root execution. See the commented raw-binary alternative in the example.

Otherwise `bin` is a POSIX member path **after stripping**, at most 1,024 UTF-8
bytes/32 components. Absolute, drive/UNC, backslash, empty, dot/dotdot and
control-character components fail. Content must be gzip TAR or ZIP, identified
by content, not suffix; unknown formats are not treated as raw binaries.
The stripped layout is retained in `/opt/mimir-tools/<name>/payload/`.
Only the selected command is exposed via `/opt/mimir-tools/<name>/bin/<name>`
and `/usr/local/bin/<name>`.

The example JDK selects `bin = "bin/java"`, `strip_components = 1`,
`version_args = ["-version"]`. Resources such as `lib/modules`,
`lib/server/libjvm.so` and security configuration remain beside the command.
A contained `bin/java -> ../libexec/java`, contained configuration/directory
symlinks and regular-file TAR hardlinks are supported. This is a layout
contract, **not** verification of a vendor JDK release.

#### Extraction and link limits

All member names are checked, even those discarded by stripping. One conventional
leading `./` is allowed; further dot/dotdot, absolute, drive/UNC, backslash,
control, empty interior, overlong/deep names fail. ZIP original names cannot
be accepted in NUL-truncated form. Devices, FIFOs, sockets, sparse and unsupported
members, duplicate canonical/post-strip paths and file/directory ancestor
conflicts fail. Strip exact components; only emptied directories may be
discarded, not emptied files or links.

Before writing, build and validate the full member/link graph:

- TAR/Unix-mode ZIP symlink targets are relative to the link parent; TAR
  hardlinks are relative to archive root, including forward references.
- Targets are nonempty bounded POSIX relative paths. No controls, backslashes,
  absolute or drive/UNC forms. `..` is allowed only in link targets and only
  when complete resolution remains inside the stripped payload.
- Original and post-strip targets must map unambiguously to surviving explicit
  members or implied directories. Dangling, escaping and cross-strip escapes fail.
  Hardlink chains must end at regular members, never directories or symlinks;
  symlinks may end at regular files or directories.
- Maximum 40 link dereferences. Reject cycles across the entire graph,
  including directory-containment edges and links back to ancestors.
- No member destination may have a link ancestor, even a contained one:
  archive data is never written through a link, in either archive order.

Materialize privately using dirfd-relative no-follow/exclusive operations:
real directories/files first, validated hardlinks second, contained relative
symlinks last. Never follow links for creation, ownership, chmod or later writes;
set link ownership without following, then re-resolve/audit before publication.
Limits are 10,000 members, 512 MiB per expanded file and 2 GiB total expansion
plus header processing, enforced on actual reads (including ZIP link bytes),
not just advertised metadata. These finite bounds accommodate JDK resources
but may still reject large distributions.

Directories become 0755; regular files 0755 if source-executable, otherwise 0644,
with no special/write bits. The selected bin may be a contained symlink but
must resolve to a regular file; that real target is set 0755 through its
validated no-follow path. Seal/publish the layout before aliases.

## Export a tool path to tests

Any tool can declare an optional `env`, such as `env = "PROJECT_DRIVER_BIN"`.
The name must be unique and match `^[A-Z][A-Z0-9_]{0,63}_(BIN|DIR)$`.
Names beginning with `LD_`, `DYLD_`, `MIMIR_`, `GIT_`, `SSH_`, `GH_`, `GITHUB_`,
`PYTHON`, `NODE_`, `NPM_`, `CARGO_` or `RUST` are reserved.

Setup derives the value from the installed command (for example,
`/usr/local/bin/project-driver`) and records it in the deployment manifest and
image. OpenCode builder tests and every `repo_test` leg for the declaring
repository receive the recorded value automatically. If you explicitly list
one of these names in `backends.opencode.test_env` or a `repo_test` leg's
`env`, its value must match the image record exactly. Both suffixes export the
command path. No path is read from the declaration or a checkout.

## Download, ownership and command collisions

The custom downloader covers npm metadata/top tarball and archive/raw downloads:
HTTPS only, hostname required, no userinfo/fragment, port absent or 443,
verified TLS, no ambient proxy/auth/cookie/custom credentials. It rejects
non-global DNS addresses and binds connections to a validated address while
retaining hostname SNI/Host, without a second unchecked lookup.
Each redirect is validated before connecting, at most five; only complete HTTP
200 succeeds. Socket timeout is 15 seconds, total deadline 120 seconds.
Limits regardless of Content-Length: metadata 2 MiB, npm tarball 128 MiB,
archive/raw download 512 MiB. Stream into private staging and verify the
complete digest before consumption. Metadata and initial npm tarball are
restricted to `registry.npmjs.org`; archives may redirect to other public HTTPS
hosts under the same policy. Errors omit bodies, credentials and signed redirects.
Again, npm dependency transport is separate, not covered by these guarantees.

Payloads live outside writable homes/workspaces/cache mounts, under
`/opt/mimir-tools/<name>` (Rust uses existing `/opt/rustup` and `/opt/cargo`).
Final ownership is root:root, directories 0755, regular files 0644/0755,
no group/other write or special permission bits. Symlink mode bits do not
establish safety: parents and resolved targets must be immutable too.
Package-created links may remain inside their payload; venv interpreter links
may additionally reach immutable `/usr/local/bin/python` and its immutable
target. Other escapes, cycles, unsafe ancestors and special files fail audit.
Sealing never writes through symlinks. Installed code is never executed as root.

Before installation, lstat checks all declared commands and fixed directories
`/opt/mimir-opencode/bin`, `/usr/local/bin`, `/usr/bin`, `/bin`,
`/opt/cargo/bin`, including broken symlinks. Never overwrite an occupant.
Reserved commands are:

```text
bash sh env python python3 pip pip3 uv uvx node npm npx corepack
rustup rustc cargo rustdoc rust-gdb rust-gdbgui rust-lldb cargo-fmt rustfmt
cargo-clippy clippy-driver rust-analyzer cargo-miri miri cargo-nextest sccache
playwright opencode codex claude chainlink gh factory feature-factory mimir
```

Only the exact Rust proxy exception above applies. Do not widen PATH or expose
an entire private bin directory to work around a collision. Existing worker PATH
and daemon `/opt/mimir-opencode/bin` precedence remain unchanged.

## Trusted branch, provenance and rebuilds

Setup chooses explicit `--branch`, then `MIMIR_CULTIVATE_BRANCH`, then the saved
branch for the same repository, else GitHub's actual `default_branch`. Only
branch names are accepted, not `refs/...`, PR refs, `HEAD` or bare commit IDs.
It resolves `/git/ref/heads/{encoded-branch}`, verifies the exact ref and commit
object, then reads that commit and its complete, untruncated recursive tree.
Detection files, workflow/action pins and verification scripts use this same
immutable commit, even if the branch moves during setup.

The `.mimir` parent must be a directory and `tools.toml` a regular blob with mode
100644/100755 and bounded integer size. Duplicate paths, symlinks, submodules,
file/directory conflicts, truncation and oversize fail. Only a complete successful
tree can prove absence. Listed blobs require matching identity, strict base64,
exact size and recomputed Git blob SHA; a listed blob's 404 is an error, not
absence. SHA-256 records the exact original bytes. Worker checkout files are
never authority. Existing setup token/collaborator checks still apply.

Before either Docker build, setup prints repository, branch, immutable commit,
hash or absence, and normalized names/kinds/pins/commands/version argv, without
credentials or query strings. Host deployment `manifest.json` records:

```json
{
  "project_tools": {
    "version": 1,
    "path": ".mimir/tools.toml",
    "repository": "owner/repository",
    "branch": "main",
    "commit": "<resolved-40-hex-commit>",
    "sha256": "<exact-bytes-64-hex-sha256-or-null>",
    "tools": []
  }
}
```

The placeholders above are explanatory, not a valid deployment record.
`tools` contains normalized typed entries in declaration order, including
commands, version arguments, hashes/closure and effective Rust toolchain/uv
interpreter where applicable. Absent declaration means null hash/empty tools;
present-empty means actual hash/empty tools. When tools declare `env`,
`project_tool_env` also records each exported name and its installed command
path. Legacy missing records are accepted without force, but never become
installation authority: setup always fetches fresh.

Re-run setup against the same deployment after committing a reviewed declaration:

```sh
mimir cultivate setup --repo owner/repository --branch main --deploy /srv/cultivate/example
# Build/check the image but leave the agent stopped:
mimir cultivate setup --repo owner/repository --branch main --deploy /srv/cultivate/example --no-start
```

Other required setup settings/credentials are supplied as for normal setup;
do not put tokens in declarations. Exact content hashes participate in image
instructions/labels, so even comments invalidate the tools cache. Present-empty
emits a hash label only; absence emits no extra instructions/prerequisites/probe
and preserves historical rendering. Removing a declaration rebuilds from the
root image rather than uninstalling from an old tools image.
Immediate and saved builds share the Dockerfile, installer, normalized payload
and any verified release-asset files. Saved builds can reuse the staged bytes
without a token, and setup removes assets no longer referenced. Existing layer tag recognition,
generated-file hashes/ownership, operator-edit protection and no-force upgrades
remain intact. Built-in nextest/uv/sccache pins, sccache overrides/opt-out and
browser-cache persistence are not changed.

### Worker image checks, including `--no-start`

Immediately after the toolchain build, before init, stop-agent or provisioning,
setup checks every declared tool in a disposable container:

```text
docker run --rm --network none --user 1002:1002 --workdir /tmp --entrypoint /usr/local/bin/python <layer-tag> -I -S -c <embedded-probe-bootstrap> probe <encoded-checks-and-environment>
```

No Compose credentials/environment, deployment mounts, agent startup or daemon
are used. The probe requires actual uid/gid 1002, validates the approved resolved
target and non-worker-writability, uses fixed `/usr/local/bin:/usr/bin:/bin`,
only existing nonsecret toolchain variables and disposable private HOME/XDG/TMP.
Each literal command prefix plus `version_args` runs in `/tmp` with stdin
closed, output discarded and a 30-second timeout; timeout terminates its process
group. Failure identifies the first logical tool and fixed reason
`uid`, `path`, `permissions`, `exit` or `timeout`, and fails setup.

These declared-image checks run for normal setup **and `--no-start`**.
`--no-start` still leaves the live deployment unverified; start and re-run normal
setup for existing live checks. Empty tools mean no new Docker probe.

## Read-only drift inspection

```sh
mimir worklink config-describe --deployment /srv/cultivate/example
mimir worklink config-describe --deployment /srv/cultivate/example --github-token-file /secure/github-token
```

`--deployment` must explicitly name an absolute, real, operator-owned directory,
not group/other writable. Its `manifest.json` is read no-follow as a regular
nonsymlink file, bounded to 1 MiB. There is no discovery through cwd, checkout,
agent home, Docker or `compose.env`. An explicit token file must be
operator-owned, nonsymlink mode 0600; otherwise
`MIMIR_CULTIVATE_GITHUB_TOKEN` is used. Public anonymous reads omit Authorization.
Tokens are neither printed nor persisted; this does not relax setup authentication.

Without `--deployment`, existing output is unchanged. With it, drift reports even
without Worklink home config. The recorded repository/branch is freshly resolved
with the same immutable remote-byte checks. This measures **content drift**,
not install validity or whether commands remain usable.

| Recorded vs current | State |
|---|---|
| Equal hashes, including both absent | `unchanged` |
| Absent then present | `added` |
| Both present, unequal | `changed` |
| Present then absent | `removed` |
| Legacy lacks `project_tools` | `unrecorded` |
| Repository/branch/auth/network/blob/type failure | `unavailable` |
| Missing, malformed or inconsistent record | `invalid-record` |

Reports include repository/branch and old/new commits/hashes, explicitly using
absent/unrecorded/unknown rather than inventing an old hash. A legacy record with
valid outer repository/branch may fetch current data. Conflicting outer/nested
repository or branch fails. Normal drift and reachable legacy records exit 0;
`unavailable`/`invalid-record` exit failure. Inspection never runs setup, Docker,
a builder, rebuilds or writes. To apply added/changed/removed declarations,
review the branch and re-run setup explicitly.

## Evidence and operator follow-up

Focused tests use synthetic GitHub responses, tiny archives/wheels/executables
and intercepted process/Docker boundaries. A synthetic JDK fixture retains
relative resources, contained symlinks and hardlinks; it is not a downloaded or
built vendor JDK. Ownership may be recorded/faked on unprivileged hosts: this is
not proof of a real uid-dropping npm installation. uv argv/environment assertions
use the immutable 0.11.0 source review, not local pinned-uv execution.

Local feature verification does not run Docker, downloads, package builds,
live deployment checks or the full suite. Integration verification and PR CI
supply full-suite evidence; unavailable integration verification (exit 75)
requires a pause, not a local full-suite fallback.
An operator separately verifies real deployment PATH, command behavior and
persistence after recreate (including Trellis Decision 0017 where applicable).
No Trellis declaration or automatic update is supplied here.
