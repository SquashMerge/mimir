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
| `mimir/read_policy.py`: `is_current_service_protected_read_path`, `is_current_service_scoped_read_path` | Compare both the lexical prefix and the resolved prefix to the corresponding protected-name roots by identity, including under `memory/` for ordinary turns. A missing leaf through a link to a protected directory remains withheld. Check the scoped read root and its resolved containment separately; a symlink can bring a target under a restriction without becoming a lexical grant. |
| `mimir/read_policy.py`: `_channel_memory_read_allowed`, `is_operator_secret_read_path` | Compare live channel and configured-secret entries by identity. Channel ownership cannot transfer through a symlink. If both channel folders are missing, the ownership check can create and remove a private probe in the nearest existing parent, normally `memory/channels`. The configured-secret comparison is read-only. It reserves plausible spellings when both names are absent, rejects impossible filenames as non-matches, and keeps uncertain lookups fail-closed. |
| `mimir/access_control.py`: `_trigger_service_read_target_is_allowed`, `_is_static_service_protected_write_path` | Recognize the literal HOME spelling by identity before considering a virtual memory path. Check protected memory names on both the requested path and its destination. Use identity for scoped root selection, containment and the shared-skill-root restriction. The static service write name veto checks `memory/core` case-insensitively. |
| `mimir/readonly_backend.py`: `_resolve_read_path`, `WriteGuardBackend._is_scheduler_write`, `_RootAwareFilesystemBackend._git_metadata_write_denied` | Typed reads and collections enforce protected names on request paths as well as resolved paths; indexed results use the same protected-name policy. Compare the scheduler target and HOME gate by identity, including a literal absolute HOME alias, without changing the write router. Inspect Git metadata components in both the request and resolved destination, including pointer files and case aliases. |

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

## Remaining exclusions and routing checks

These are outside the fixed checks and are not established as safe for all
filesystem aliases:

- `access_control.py`: filtering generic scratch and retained-checkout roots in
  `service_filesystem_read_roots` and `service_shell_filesystem_read_roots`;
  the scratch and attachments exclusions from the generic service read
  capability in `authorize_tool`; write-side HOME/root exclusions in
  `_target_within_static_service_write_roots` and
  `_target_within_trigger_service_write_roots`; the separate scheduler precheck
  in `authorize_tool`; service-writable maintenance executable exclusions; and
  lexical filesystem provenance carve-outs. The typed backend scheduler veto
  does not make the separate authorization precheck identity-aware.
- `access_control.py` and `readonly_backend.py`: `_resolve_file_tool_target`,
  `_real_path_outside_root`, the backend's virtual prefix stripping, and
  write-path canonicalization still use exact spellings. These comparisons
  affect routing or containment and should not be treated as pure positive
  grants. The exact `_traversal_excludes` comparisons in `_is_excluded` and
  `ls`, and ripgrep's traversal globs, are separate from the protected-read
  filter; case aliases for those traversal exclusions have not been audited.
- `read_policy.py`: root de-duplication in `configured_non_admin_read_roots`
  retains validated routing spellings rather than coalescing aliases. The
  backend's behavior for overlapping or duplicate routes is a separate check.
