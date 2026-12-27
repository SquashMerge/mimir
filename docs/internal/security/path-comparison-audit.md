# Path comparison audit for #2499

On a case-insensitive filesystem, `Path.resolve()` can retain the spelling supplied by
the caller, and `Path.is_relative_to()` is a lexical check. Lowercasing paths is
also insufficient: on a case-sensitive filesystem, `Room` and `room` can be
different channels. A comparison used for an exclusion or to select the most
specific root needs different scrutiny from a comparison that only grants a
narrow exception.

## Fixed checks

| Location | Comparison |
| --- | --- |
| `mimir/read_policy.py`: `_is_generally_protected_read_path`, `is_mimir_home_root`, `resolve_non_admin_read_target` | Apply the HOME boundary to alternate spellings, including distinguishing the home collection node from its descendants. Use identity for the memory carve-out; a separate directory does not become a spelling of `memory/` through a symlink. Select the most specific lexical root using identity and recheck containment against its resolved root. |
| `mimir/read_policy.py`: `is_current_service_protected_read_path`, `is_current_service_scoped_read_path` | Compare both the lexical prefix and the resolved prefix to the corresponding protected-name roots by identity, including under `memory/` for ordinary turns. A missing leaf through a link to a protected directory remains withheld. Check the scoped read root and its resolved containment separately; a symlink can bring a target under a restriction without becoming a lexical grant. Typed collection and indexed results use the protected-name rule as well as the channel boundary. |
| `mimir/read_policy.py`: `service_reserved_log_access`; `mimir/repo_test_jobs.py` and `mimir/ci_job_logs.py`: log receipts and `service_ci_job_log_access` | In GitHub-profile service turns, repo-test logs, CI logs, and Worklink transcripts are reserved ahead of general read grants. Check requested and resolved routes by live directory identity, including a reserved directory's symlink target; fall back to case-folded, NFC-normalized components for missing entries. Only typed file reads and grep can use the exception for an unchanged controller publication whose receipt matches the live scoped PR lease. A direct case alias must identify the receipted file; symlink routes and Worklink transcripts have no exception. Other profiles also match the CI-log directory by identity on both routes for scoped admission, including bounded recursive shell preflight. Their ordinary file-tool log access and shell access to repo-test logs and Worklink transcripts keep the existing policy. |
| `mimir/read_policy.py`: `_channel_memory_read_allowed`, `is_operator_secret_read_path` | Compare live channel and configured-secret entries by identity. Channel ownership cannot transfer through a symlink. If both channel folders are missing, the ownership check can create and remove a private probe in the nearest existing parent, normally `memory/channels`. The read-only secret fallback compares case-folded, NFC-normalized components up to a matching parent when names are missing or lookup hits a permission error or symlink loop. It preserves resolvable symlink prefixes and distinguishes a missing spelling from a live file on a case-sensitive disk. Use `fstat` for open `/dev/fd` operands; closed descriptors and impossible filenames are non-matches. Other unexpected lookup failures leave the read withheld. |
| `mimir/read_policy.py`: `_has_protected_read_name`; `mimir/access_control.py`: `_is_trigger_service_protected_read_path`, `_is_service_protected_read_path`, `_is_static_service_protected_write_path`, `WriteResourceAdapter._is_protected_path` | Case-fold input components before matching the protected names and suffixes. This includes Unicode case equivalents such as `ſ` for `s`. |
| `mimir/access_control.py`: `_trigger_service_read_target_is_allowed`, `_is_static_service_protected_write_path` | Recognize the literal HOME spelling by identity before considering a virtual memory path. Check protected memory names on both the requested path and its destination. Use identity for scoped root selection, containment and the shared-skill-root restriction. The static service write name veto checks `memory/core` case-insensitively. |
| `mimir/access_control.py`: `_home_reference_integrity`, `_filesystem_read_trust_anchor`, `publish_framework_files`, `_shell_reads_home_content` | Match HOME identity for read and shell provenance exclusions, and fold the excluded subtree components. Poller state and job logs cannot acquire reference trust, fetch-cache bodies remain untrusted, framework publication refuses untrusted reference subtrees, and shell results from content-store working directories remain active ingest. The positive reference-root and scaffold destination checks still require their designated spelling. |
| `mimir/access_control.py`: `_SHELL_CONTENT_NAME`, `_shell_recursive_segment`, `_shell_reads_home_content` | Classify shell output as outside content for case variants of content-store names and recursive search commands. Use filesystem identity to detect recursive searches that can cover HOME through another spelling. |
| `mimir/readonly_backend.py`: `_resolve_read_path`, `WriteGuardBackend._is_scheduler_write`, `_RootAwareFilesystemBackend._git_metadata_write_denied` | Typed reads and collections enforce protected names on request paths as well as resolved paths. Compare the scheduler target and HOME gate by identity, including a literal absolute HOME alias, without changing the write router. Inspect Git metadata components in both the request and resolved destination, including pointer files and case aliases. The scheduler and Git vetoes are independent of writable-root membership. |

## Safe exact comparisons

- `read_policy.py`: the non-memory HOME carve-outs and framework artifact
  exemption still require their designated path spellings. A missed match does
  not exempt another path. The exact lease-root validation only admits an
  operator-configured route after the file-tool root validator accepts it.
- `access_control.py`: the upgrade exception for the proposal root, the
  framework artifact exception, and the owned-skill and `SKILL.md` grants are
  positive matches. The missing-memory exception requires exact agreement
  with the path the router would open. A mismatch does not activate an exception.
- `readonly_backend.py`: `_is_write_allowed` still requires exact writable-root
  membership, `_is_prompts_path` only selects a denial message, and offload
  provenance exemptions still require exact turn paths and result names.
  None of these comparisons is changed into a broader write grant.

## Authorization prechecks and backend enforcement

- **Scratch and attachments in `authorize_tool`.** These comparisons decide
  whether a non-admin service's generic capability can get as far as the typed
  backend. `_RootAwareFilesystemBackend.read`/`aread` check the resolved file
  through `protected_read_result_reason`; `_BoundedFilesystemBackend` applies
  the same protected-read policy to collection roots and entries. The policy
  recognizes HOME by filesystem identity. It withholds HOME scratch outside the
  current turn's scratch root and attachments outside the fetch cache unless
  `is_current_service_scoped_read_path` verifies a separate grant covering the
  destination. A miss in the precheck does not supply that grant.
- **Scheduler in `authorize_tool`.** The exact check supplies an early refusal
  for ordinary spellings. For paths routed to HOME, `WriteGuardBackend` runs its
  identity-based scheduler veto before writable-root membership on writes,
  edits, replacements and uploads. The veto sees the backend's actual virtual
  target and also checks an absolute HOME alias by identity. An alternate
  spelling alone cannot select an external backend: that requires the exact
  prefix of a separately registered operator/server mount, whose operations
  are confined to its own root.
- **Out-of-active-lease writes in `SinkGate`.** The resolved checkout-area
  comparison against the canonical source and lease parent is lexical. It
  supplies an additional veto and the `repo_pr_target_outside_active_lease`
  reason. It cannot confer write authority: the active-lease grant separately
  requires exact requested and resolved containment in the live lease, and any
  independent sink adapter requires its own positive scope.

## Known identity limit

If the configured secret's parent is unsearchable, the process cannot compare
the secret's inode with a candidate. The spelling fallback still covers the
configured path and its case and normalization variants, but it cannot identify
a differently named hard link accessible through another directory.

## Configured roots and executables

- **`service_filesystem_read_roots` and `service_shell_filesystem_read_roots`.**
  The scratch filter compares frozen service root declarations against the
  server's scratch root before adding turn-owned scratch. The retained-checkout
  filter compares the server-added mount against the frozen declarations and
  removes that mount from shell scope unless it was separately declared. These
  comparisons operate on operator/server root configuration; model-supplied
  operands do not change either side or promote a file-tool mount to a shell
  root.
- **Read route de-duplication.** `configured_non_admin_read_roots` keeps validated
  operator spellings for lexical root selection. Identity matching recognizes
  alternative spellings of those roots without treating an unconfigured link as
  a lexical route. `resolve_non_admin_read_target` still selects the most
  specific matching root and independently checks its resolved containment.
- **Service write roots.** `_target_within_static_service_write_roots` requires
  a lexical root and a resolved in-root destination, and applies protected-name
  and HOME/scratch restrictions to both. HOME identity applies the exclusion
  even when a spelling could otherwise match a broader root such as `/tmp`.
  `_target_within_trigger_service_write_roots`
  requires the resolved target to remain in a frozen root that also matches
  the lexical request. In both functions exact membership in an allowed root is
  a requirement: a spelling mismatch that leaves no matching grant refuses the
  write. The trigger's lexical scratch exclusion uses directory identity;
  its turn-scratch and proposal exceptions still require the designated spelling.
- **Maintenance executable exclusions.** `_maintenance_pin_is_service_writable`
  compares resolved, code/operator-selected executables against the
  service-writable roots from server configuration. The typed command does not
  supply an alternate path to the pin. The multicall exception additionally
  checks ownership and permissions on the executable and its ancestors and
  executes the validated real target.

## Routing and traversal postconditions

- **`_resolve_file_tool_target`.** This maps a tool key for authorization:
  an exact external prefix preserves a physical candidate; otherwise an
  absolute key is interpreted by the HOME virtual-path convention. At
  execution, `CompositeBackend` selects the longest matching registered
  prefix at a component boundary and strips it before delegation. Inode
  equivalence alone does not select a mount. Authorization independently checks
  lexical and resolved write scopes; the receiving backend validates the key
  and confines the operation to its own root. An authorization-only root is
  never registered as a route by this helper.
  For the missing-memory exception, `_routed_file_tool_target` also applies
  file-tool path validation and takes configured checkout routes into account;
  the exception requires exact agreement with the target the tool would open.
- **`_real_path_outside_root`.** This is the default backend's early error
  check for an out-of-root literal. Returning `None` means proceed with virtual
  resolution; it never causes the literal host path to be opened. An existing
  virtual path wins only if it resolves inside the backend root. The virtual
  backend checks containment again before use and the non-admin read policy
  checks the resolved resource. A comparison can give an early refusal for an
  intended alias without granting access to an outside path.
- **Virtual prefix stripping and write canonicalization.** `_resolve_path`
  strips only the current backend's exact prefix; a nonmatching absolute
  spelling is still a virtual key under that backend. The delegated virtual
  resolver rejects traversal and resolved escapes. `WriteGuardBackend` uses
  `_canonicalize_path` for both its resolved writable-root check and the path
  forwarded for mutation. The underlying create and replace routines walk
  relative components from an open root directory without following
  symlinks; edits and uploads use the rooted resolver. Stripping a prefix
  does not make an outside destination writable.
- **Traversal exclusions.** `_traversal_excludes` is a cost control in `ls`,
  `_is_excluded` (the bounded Python walk), and the ripgrep exclusion globs.
  A different spelling may visit more entries within the applicable bounds.
  Non-admin results still go through the protected-path and protected-content
  filters; the ripgrep shortcut is disabled when those filters are required.
