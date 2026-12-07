"""Discriminating recovery-policy and fail-closed mutations, in memory.

Each mutant must make its ordinary regression test fail. monkeypatch restores
the original function after each case, including when the mutation survives.
"""
from __future__ import annotations

import inspect

import pytest

from tests import test_pr_checkout_lease as cases
from tests.test_pr_checkout_lease import selected_tracked_file_policy  # noqa: F401
from mimir_cultivate import repository


_MUTATIONS = [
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
     "if False:", "superseded", None),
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
    _MUTATIONS.append(("_restore_reclaimed_bundles",
                       f'"{field}": {expression},', "", "identity_pair", field))


@pytest.mark.usefixtures("selected_tracked_file_policy")
@pytest.mark.parametrize("function,before,after,regression,boundary", _MUTATIONS)
def test_recovery_guard_mutant_is_killed(
    tmp_path, monkeypatch, capsys, function, before, after, regression, boundary,
):
    original = getattr(repository, function)
    source = inspect.getsource(original)
    assert before in source
    monkeypatch.setattr(repository, function, original)  # register restoration
    exec("from __future__ import annotations\n" + source.replace(before, after, 1),
         vars(repository))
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
        else:
            cases.test_recovery_bundle_identity_boundary(tmp_path, boundary)
