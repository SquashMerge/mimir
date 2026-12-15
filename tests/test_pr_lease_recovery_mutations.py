"""Discriminating recovery-policy and fail-closed mutations, in memory.

Each mutant must make its ordinary regression test fail. monkeypatch restores
the original function after each case, including when the mutation survives.
"""
from __future__ import annotations

import inspect
import textwrap

import pytest

from tests import test_pr_checkout_lease as cases
from tests.test_pr_checkout_lease import selected_tracked_file_policy  # noqa: F401
from mimir import access_control
from mimir_cultivate import policy, repository


_MUTATIONS = [
    ("_acquire_pr_checkout_lease_locked", "path not in retained_repairs and _reclaim_changed_base_candidate(",
     "_reclaim_changed_base_candidate(", "handoff", None),
    ("_acquire_pr_checkout_lease_locked", "moved_repairs[path] = published",
     'raise RuntimeError("retained PR repair publication does not match the scoped head")',
     "forward_handoff", "clean"),
    ("_verify_repair_publication", "if ancestry.returncode != 0:",
     "if False:", "forward_handoff", "rewrite"),
    ("_verify_repair_publication", "if proof != publication:",
     "if False:", "forward_handoff", "publication_changed"),
    ("_verify_pending_pr_merge", "if result.returncode != 0:",
     "if False:", "forward_handoff", "conflict_target_rewritten"),
    ("_recover_pr_checkout_lease_unlocked", "if attest_resume is None:",
     "if False:", "forward_handoff", "conflict_retry"),
    ("RepoGitTools.execute", "not pr_head_merge or merge_target != proof.base",
     "False", "forward_handoff", "conflict"),
    ("access_control._pr_checkout_lease_attestation", "if author_trust.get(scope_id) is not True:",
     "if False:", "forward_handoff", "untrusted"),
    ("access_control._lease_head_is_author_attested", "if not _lease_ancestry_matches(path, (\n"
     "                        (target, expected_head),", "if False and not _lease_ancestry_matches(path, (\n"
     "                        (target, expected_head),", "forward_handoff", "side_merge"),
    ("policy._live_scoped_pr_lease",
     'head_bound = tool_name in {None, "repo_checkout", "repo_merge", "repo_status", "repo_unmerged"}',
     "head_bound = True", "forward_handoff", "clean"),
    ("RepoGitTools.execute", "if handoff or rewritten_history or",
     "if rewritten_history or", "forward_handoff", "conditional"),
    ("RepoGitTools.execute", "self._state.remerge_needs_test\n                    and self._expected_head not in",
     "False\n                    and self._expected_head not in", "forward_handoff", "clean"),
    ("_acquire_pr_checkout_lease_locked",
     """if (not all(raw.get(key) == value for key, value in recovery_identity.items())
                            or prior is None or not _same_repair_scope_identity(prior, scope)
                            or prior.base_ref != scope.base_ref):""",
     "if False:", "handoff", "foreign_principal"),
    ("_same_repair_scope_identity", '"head_repo", ', "", "handoff", "prior_scope_identity"),
    ("_same_repair_scope_identity", ', "head_remote"', "", "handoff", "prior_head_remote"),
    ("_acquire_pr_checkout_lease_locked",
     """or prior is None or not _same_repair_scope_identity(prior, scope)
                            or prior.base_ref != scope.base_ref""",
     "or (prior is not None and (not _same_repair_scope_identity(prior, scope) "
     "or prior.base_ref != scope.base_ref))", "handoff", "missing_prior_scope"),
    ("_acquire_pr_checkout_lease_locked", "or prior.base_ref != scope.base_ref", "", "handoff", "retargeted_base"),
    ("_rebind_foreign_candidate", "if retained_repair and attest_resume is None:",
     "if False:", "handoff", "no_attestation"),
    ("_acquire_pr_checkout_lease_locked", "and lease.path not in retained_repairs", "", "handoff", "forge_moved"),
    ("_acquire_pr_checkout_lease_locked", "if active.intersection(paths) - {current_path}:",
     "if False:", "handoff", "active_same_scope"),
    ("_rebind_foreign_candidate", "if remote_head != scope.observed_head_sha.lower():",
     "if False:", "handoff", "stale_scope"),
    ("_rebind_foreign_candidate", "and lease.verified_base_sha != lease.base_sha",
     "and False", "handoff", "unverified_base"),
    ("_rebind_foreign_candidate", "(lease.base_sha.lower(), actual_base),", "", "handoff", "rewritten_base"),
    ("_rebind_foreign_candidate",
     "(scoped_base, actual_base if interrupted or retained_repair else lease.base_sha.lower()),",
     "", "handoff", "unreachable_scoped_base"),
    ("_attest_resume_candidate", "attest_resume(lease)", "pass", "handoff", "lineage"),
    ("_attest_resume_candidate", "attest_resume(lease)", "pass", "handoff", "author"),
    ("_snapshot_refused_repair", "lease.path in {p.resolve() for p in active_pr_checkout_lease_paths()}",
     "False", "handoff", "active"),
    ("_restore_reclaimed_bundles", '"wake_pending": bundle_id is not None,',
     '"wake_pending": False,', "attestation", None),
    ("pending_pr_checkout_lease_wakes", "ready = path.is_dir()", "ready = True", "wake_target", "missing"),
    ("pending_pr_checkout_lease_wakes", " and path.parent == root", "", "wake_target", "outside"),
    ("pending_pr_checkout_lease_wakes", " and not path.is_symlink()", "", "wake_target", "symlink"),
    ("pending_pr_checkout_lease_wakes", ' and path.name != ".."', "", "wake_target", "parent"),
    # A consumed composite scope must not revert to a reclaim-time snapshot.
    # Advance publication AFTER reclaim: an unchanged bundle publication can
    # now legitimately use the independently attested ordinary-scope path.
    ("_recovery_scope_matches",
     "replace(prior, observed_head_sha=scope.observed_head_sha).scope_id",
     "prior.scope_id", "advanced", None),
    # Reverting the current publication observation to the artifact snapshot
    # strands a descendant after the ordinary publication has advanced.
    ("_restore_reclaimed_bundles", "published = scope.observed_head_sha.lower()",
     "published = _read_recovery_record(next(recovery.glob('*.bundle')), root)['published_head']",
     "advanced", None),
    ("_restore_reclaimed_bundles", "if remote_head != published:", "if False:",
     "stale", None),
    ("_restore_reclaimed_bundles", 'if record["consumed"]:', "if False:",
     "consumed", None),
    ("_restore_reclaimed_bundles", "if not ancestor(record[\"published_head\"], published):",
     "if False:", "divergence", "bundle_publication_rewrite"),
    ("_restore_reclaimed_bundles", "elif not ancestor(published, record[\"head\"]):",
     "elif False:", "divergence", "advanced_sibling"),
    ("_restore_reclaimed_bundles", "if actual != sha:", "if False:",
     "artifact", "head"),
    ("_restore_reclaimed_bundles",
     'record["head"] != other_head and ancestor(record["head"], other_head)',
     "False", "multiple", "linear"),
    ("_restore_reclaimed_bundles", "reverse=True", "reverse=False", "multiple", "divergent"),
    ("_restore_reclaimed_bundles", '**other_record, "superseded_by": bundle.stem,',
     "**other_record,", "multiple", "divergent"),
    ("_restore_reclaimed_bundles", "if not eligible:",
     "if not eligible or len(eligible) > 1:",
     "duplicate", None),
    ("_restore_reclaimed_bundles", 'if bundle_id is None and record.get("superseded_by"):',
     "if False:", "discard", "bundle"),
    ("_restore_reclaimed_bundles", 'if bundle_id is None and record.get("superseded_by"):',
     'if record.get("superseded_by"):', "superseded", None),
    ("_restore_reclaimed_bundles", "if result.returncode not in {0, 1}:",
     "if False:", "target", "ancestry_error"),
    ("_recovery_scope_matches", 'scope.event_type in {"pr_ci_failure", "pr_changes_requested_stale"}',
     "True", "review_head", None),
    ("_assert_unverified_recovery_operator", "os.getuid() != 0 or ", "",
     "operator", "uid"),
    ("_assert_unverified_recovery_operator", "os.geteuid() != 0 or ", "",
     "operator", "euid"),
    ("_assert_unverified_recovery_operator", " or get_current_turn() is not None", "",
     "operator", "turn"),
    ("_restore_unverified_bundle", "if ancestry.returncode != 0:", "if False:",
     "operator", "divergent"),
    ("_restore_unverified_bundle", "if ancestry.returncode != 0:", "if False:",
     "operator", "ancestry_error"),
    ("_restore_unverified_bundle", 'if actual != hint["head"] or _bundle_digest(bundle) != digest:',
     "if _bundle_digest(bundle) != digest:", "operator", "advertised_head"),
    ("_restore_unverified_bundle", 'if actual != hint["head"] or _bundle_digest(bundle) != digest:',
     'if actual != hint["head"]:', "operator", "digest_race"),
    ("_restore_unverified_bundle", "if fetch_published() != published:", "if False:",
     "operator", "head_race"),
    ("_restore_unverified_bundle",
     "if lease.path.resolve() in {p.resolve() for p in active_pr_checkout_lease_paths()}:",
     "if False:", "operator", "live_turn"),
    ("_restore_unverified_bundle",
     "_assert_pr_checkout_unreserved(lease.canonical_repo, lease.pr_number)",
     "pass", "operator", "reserved"),
    ("_restore_unverified_bundle", "if len(matches) != 1:", "if False:",
     "operator", "ambiguous"),
    ("_restore_unverified_bundle",
     '_log_operator_recovery_event(root, "pr_checkout_lease_unverified_recovery_authorized", **audit)',
     "pass", "operator", "log_failure"),
    ("_restore_unverified_bundle",
     "if (bundle.parent.is_symlink() or bundle.is_symlink()\n"
     "            or bundle.parent.resolve() != root / _RECOVERY_DIRECTORY):",
     "if False:", "operator", "recovery_dir"),
    ("_restore_unverified_bundle",
     '''_client(scope).add_pull_request_comment(
        scope, f"Operator recovery of **unverified** bundle `{bundle.stem}`: "
        f"`{hint['branch']}@{actual}`, SHA256 `{digest}`, descends from current published "
        f"`{published}`. Restoring into an operator-only checkout for review; "
        "no agent lease attestation or push authority is granted.",
    )''',
     "pass", "operator", "comment_failure"),
    ("_attest_resume_candidate", "if attest_resume is None:", "if True:",
     "attestation", "lineage"),
    ("_attest_resume_candidate", "if attest_resume is None:", "if True:",
     "attestation", "author"),
    ("discard_pr_lease_recovery", 'if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}", target_id):',
     "if False:", "discard_boundary", "traversal"),
    ("discard_pr_lease_recovery", "if lease_root is not None and lease_root.is_symlink():",
     "if False:", "discard_boundary", "lease_root_symlink"),
    ("discard_pr_lease_recovery", "os.getuid() != owner or ", "", "discard_boundary", "uid"),
    ("discard_pr_lease_recovery", "os.geteuid() != owner or ", "", "discard_boundary", "euid"),
    ("discard_pr_lease_recovery", " or get_current_turn() is not None", "", "discard_boundary", "turn"),
    ("_archive_superseded_lease", "and attached is None", "and False", "discard_boundary", "active"),
    ("_archive_superseded_lease", "assert_retained()\n    archive =", "archive =",
     "discard_live_race", None),
    ("_archive_superseded_lease", "_assert_pr_checkout_unreserved(lease.canonical_repo, lease.pr_number)",
     "pass", "discard_boundary", "reserved"),
    ("_archive_superseded_lease", 'f"refs/heads/{branch}" != lease.destination_ref or ',
     "", "discard_boundary", "branch"),
    ("_archive_superseded_lease", " or origin != lease.canonical_origin",
     "", "discard_boundary", "origin"),
    ("_disposition_lease_record", "metadata.is_symlink() or ", "", "discard_boundary", "metadata_symlink"),
    ("_disposition_lease_record", " or metadata.parent.is_symlink()", "", "discard_boundary", "git_symlink"),
    ("_disposition_lease_record", ' and raw.get("path") == str(path)', "", "discard_boundary", "metadata_path"),
    ("_disposition_lease_record", ' and raw.get("lease_root") == str(root)', "", "discard_boundary", "metadata_root"),
    ("_safe_lease_path", " or path.is_symlink()", "", "discard_boundary", "lease_symlink"),
    ("_checkout_from_published", "attached.scope_id != scope.scope_id or ", "", "abandon_attached", None),
]

for field in ("version", "producer", "bundle_id", "home", "home_id", "lease_root", "sha256"):
    comparisons = {
        "version": 'record.get("version") != 1',
        "producer": 'record.get("producer") != "lease_reclaim"',
        "bundle_id": 'record.get("bundle_id") != bundle.stem',
        "home": 'record.get("home") != _recovery_home(root)',
        "home_id": 'record.get("home_id") != _recovery_home_id(root)',
        "lease_root": 'record.get("lease_root") != str(root)',
        "sha256": 'record.get("sha256") != _bundle_digest(bundle)',
    }
    _MUTATIONS.append(("_read_recovery_record", comparisons[field], "False", "identity", field))

for field, expression in (
    ("canonical_repo", "scope.canonical_repo"),
    ("canonical_origin", "scope.canonical_origin"),
    ("owner", "scope.principal"),
    ("source_root", "str(Path(scope.canonical_root).resolve(strict=True))"),
    ("pr_number", "scope.pr_number"),
    ("destination_ref", "scope.destination_ref"),
):
    # Remove BOTH identity and the corresponding composite-scope equality:
    # either alone still refuses (defence in depth), not a permissive mutant.
    _MUTATIONS.append(("_recovery_identity",
                       f'"{field}": {expression},', "", "identity_pair", field))
    _MUTATIONS.append(("_recovery_identity",
                       f'"{field}": {expression},', "", "abandon_identity", field))


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("function,before,after,regression,boundary", _MUTATIONS)
def test_recovery_guard_mutant_is_killed(
    tmp_path, monkeypatch, capsys, function, before, after, regression, boundary,
):
    prefix, _, name = function.rpartition(".")
    owner = {"": repository, "RepoGitTools": repository.RepoGitTools,
             "access_control": access_control, "policy": policy}[prefix]
    original = getattr(owner, name)
    source = inspect.getsource(original)
    assert before in source
    namespace = {}
    exec("from __future__ import annotations\n" + textwrap.dedent(source.replace(before, after, 1)),
         original.__globals__, namespace)
    monkeypatch.setattr(owner, name, namespace[name])
    if regression == "identity_pair":
        monkeypatch.setattr(repository, "_recovery_scope_matches", lambda *_: True)
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        if regression == "advanced":
            # capsys is only used by the CLI arm, not this acquisition arm.
            cases.test_recovery_bundle_advanced_publication_rederives_consumed_scope(
                tmp_path, monkeypatch, None, "acquire",
            )
        elif regression == "stale":
            cases.test_recovery_bundle_refuses_head_moved_after_acquire(tmp_path)
        elif regression == "consumed":
            cases.test_recovery_bundle_consumed_is_not_reapplied(tmp_path)
        elif regression == "divergence":
            cases.test_recovery_bundle_stranded_on_divergence(tmp_path, boundary)
        elif regression == "local_candidate":
            cases.test_recovery_bundle_does_not_replace_another_local_candidate(tmp_path)
        elif regression == "multiple":
            cases.test_recovery_bundle_multiple_candidates_restore_newest_tip(
                tmp_path, monkeypatch, boundary,
            )
        elif regression == "duplicate":
            cases.test_recovery_bundle_ordinary_scope_restore_shapes(
                tmp_path, monkeypatch, "duplicate_bundle",
            )
        elif regression == "superseded":
            cases.test_recovery_bundle_superseded_skipped_but_operator_can_restore(
                tmp_path, monkeypatch, capsys,
            )
        elif regression == "discard":
            cases.test_recovery_discard_stays_superseded_until_explicit_restore(
                tmp_path, monkeypatch, capsys, boundary,
            )
        elif regression == "discard_boundary":
            cases.test_recovery_discard_refuses_unsafe_targets(tmp_path, monkeypatch, boundary)
        elif regression == "abandon_identity":
            cases.test_abandon_does_not_supersede_foreign_leases_or_bundles(tmp_path, boundary)
        elif regression == "discard_live_race":
            cases.test_recovery_discard_rechecks_lease_liveness_before_archival(tmp_path, monkeypatch)
        elif regression == "abandon_attached":
            cases.test_abandon_cannot_replace_another_scopes_attached_lease(tmp_path)
        elif regression == "target":
            cases.test_recovery_bundle_target_refusals(tmp_path, monkeypatch, boundary)
        elif regression == "artifact":
            cases.test_recovery_bundle_fail_closed_artifacts(tmp_path, boundary)
        elif regression == "operator":
            cases.test_unverified_recovery_operator_fail_closed(tmp_path, monkeypatch, boundary)
        elif regression == "review_head":
            _repo, prior, _root, bundle, head = cases._reclaimed_repair(
                tmp_path, event_type="pr_review_requested",
            )
            raw = cases.json.loads(bundle.with_suffix(".json").read_text())["lease"]
            assert not repository._recovery_scope_matches(
                raw, cases.replace(prior, observed_head_sha=head),
            )
        elif regression == "attestation":
            cases.test_recovery_bundle_cli_lists_restores_and_preserves_attestation(
                tmp_path, monkeypatch, capsys, boundary,
            )
        elif regression == "handoff":
            cases.test_retained_repair_handoff(tmp_path, monkeypatch, boundary)
        elif regression == "forward_handoff":
            cases.test_retained_repair_after_pr_head_moves(tmp_path, monkeypatch, boundary)
        elif regression == "wake_target":
            cases.test_restored_lease_wake_requires_existing_checkout_in_root(tmp_path, boundary)
        else:
            cases.test_recovery_bundle_identity_boundary(tmp_path, boundary)
