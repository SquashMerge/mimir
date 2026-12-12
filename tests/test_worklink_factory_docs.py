from __future__ import annotations

from pathlib import Path

import os
import re

import pytest

if "cultivate" not in os.environ.get("MIMIR_PLUGINS", "").split(","):
    pytest.skip("factory documentation requires selected Cultivate", allow_module_level=True)

from mimir_cultivate.worklink.backends.feature_factory import (
    FACTORY_VERSION,
    _DEFAULT_FACTORY_MAX_RETRIES,
    _MAX_FACTORY_MAX_RETRIES,
)
from mimir_cultivate.worklink.tool_pins import DEFAULT_TOOL_PINS


ROOT = Path(__file__).resolve().parents[1]
FACTORY_DOCS = (
    "docs/code-building-pipeline.md",
    "docs/configuration.md",
    "docs/internal/WORKLINK.md",
)


def _image_factory_version() -> str:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    match = re.search(r"(?m)^ARG FACTORY_VERSION=([^\s]+)$", dockerfile)
    assert match is not None
    return match.group(1)


def test_current_factory_documentation_matches_runtime_version() -> None:
    factory_version = _image_factory_version()
    assert FACTORY_VERSION == factory_version == "0.15.1"
    for tool in DEFAULT_TOOL_PINS:
        if tool.name in {"feature-factory", "opencode2-feature-factory"}:
            assert tool.pin == factory_version
    for relative_path in FACTORY_DOCS:
        text = (ROOT / relative_path).read_text(encoding="utf-8")
        assert text.count(f"`feature-factory@{factory_version}`") == 1, relative_path
        assert text.count(f"`opencode2-feature-factory@{factory_version}`") == 1, relative_path
        assert "`feature-factory@0.7.0`" not in text, relative_path
        assert "`opencode-feature-factory@0.7.0`" not in text, relative_path


def test_claude_factory_docs_and_ci_verify_keys_match_pinned_release() -> None:
    plugins = (ROOT / "docs/plugins.md").read_text()
    assert f"`claude-code-feature-factory` **{FACTORY_VERSION}**" in plugins
    assert f"vendored factory **{FACTORY_VERSION}**" in plugins
    worklink = " ".join((ROOT / "docs/internal/WORKLINK.md").read_text().split())
    assert "`verify_unavailable_exit` (integer 1–255, classified as unavailable rather than failed)" in worklink
    assert '`verify_scope` (`"slice"` by default, or `"integration"`' in worklink
    assert "runs once at Step 5 on the integration head, after all slices are merged" in worklink
    assert "Merges, merge replays and base syncs do not run it." in worklink
    assert "exit 75 for Mimir CI" in worklink


def test_current_factory_admission_claims_match_runtime_version() -> None:
    configuration = (ROOT / "docs/configuration.md").read_text(encoding="utf-8")
    worklink = (ROOT / "docs/internal/WORKLINK.md").read_text(encoding="utf-8")

    factory_version = _image_factory_version()
    assert f"Package-bound feature-factory {factory_version} launcher" in configuration
    unused_defaults = {
        row.split("`")[1]
        for row in configuration.splitlines()
        if row.startswith("| `defaults.") and f"no {factory_version} runtime consumes it." in row
    }
    assert unused_defaults == {
        "defaults.epic_branch_prefix",
        "defaults.max_review_retries",
        "defaults.max_claim_attempts",
    }
    assert "`defaults.reviewer_backend`" not in configuration
    assert (
        "`defaults.trusted_test_retries` is **retired**, not an operator setting in\n"
        f"{factory_version}."
    ) in configuration
    assert f"ship in\n{factory_version}." in configuration
    assert f"package/adapter {factory_version} verification" in worklink


@pytest.mark.parametrize("relative_path", ["docs/internal/WORKLINK.md", "docs/code-building-pipeline.md"])
def test_factory_docs_describe_targeted_tests_and_shared_verification(relative_path: str) -> None:
    text = " ".join((ROOT / relative_path).read_text().split())
    assert "slice builders run targeted slice tests" in text.lower()
    assert "verification runs once per attempt in the factory's `observe` step" in text
    assert "Worklink's independent final repository gate" in text


def test_factory_launch_contract_is_identical_in_bounded_documentation() -> None:
    assert FACTORY_DOCS == (
        "docs/code-building-pipeline.md",
        "docs/configuration.md",
        "docs/internal/WORKLINK.md",
    )
    launch = (
        f'`--autonomous --max-retries {_DEFAULT_FACTORY_MAX_RETRIES} chainlink-<id>`'
    )
    retry = (
        f"`MIMIR_FACTORY_MAX_RETRIES` defaults to `{_DEFAULT_FACTORY_MAX_RETRIES}`, "
        f"accepts exactly ASCII `[0-9]+` in range `1..{_MAX_FACTORY_MAX_RETRIES}`, "
        f"and falls back to `{_DEFAULT_FACTORY_MAX_RETRIES}` for absent or invalid values."
    )
    staging = (
        "feature-factory 0.7.5 stages the workflow inside the run directory; "
        "exact token `--auto` is never passed."
    )
    base = (
        "Worklink's base selects the checkout start point and PR target; it is not factory "
        "`--base`, which is never passed."
    )

    for relative_path in FACTORY_DOCS:
        text = (ROOT / relative_path).read_text(encoding="utf-8")
        normalized = " ".join(text.split())
        assert launch in normalized, relative_path
        assert "command `feature`" in normalized, relative_path
        assert "--command feature" not in normalized, relative_path
        assert retry in normalized, relative_path
        assert staging in normalized, relative_path
        assert base in normalized, relative_path


def test_factory_identity_preflight_contract_is_identical_in_bounded_documentation() -> None:
    publication = (
        "For GitHub publication Worklink verifies the credential "
        "this process is already bound to, `GITHUB_TOKEN`, rather than selecting among "
        "candidates: `GH_TOKEN` is a child-only alias for `gh`, and verifying a second "
        "credential in a process that already verified one is refused by the forge identity "
        "memo before `/user` is ever reached. That token's owner is compared against the "
        "selected identity before dispatch, then both child aliases are normalized to it. "
        "`GH_TOKEN` and `GITHUB_TOKEN` set to different values fail dispatch as an operator "
        "ambiguity rather than one being preferred, and a missing `GITHUB_TOKEN` fails naming "
        "that variable - in both cases without disclosing values."
    )

    for relative_path in FACTORY_DOCS:
        normalized = " ".join((ROOT / relative_path).read_text(encoding="utf-8").split())
        for requirement in ("`git config --get user.name`", "`git config --get user.email`",
                            "nonblank", "trusted captured Git settings", "MIMIR_FACTORY_PUBLISHING_IDENTITY",
                            ".factory.json.publishing_identity", "There is no repository fallback.",
                            "reviewed repository edit"):
            assert requirement.lower() in normalized.lower(), (relative_path, requirement)
        assert publication in normalized, relative_path


def test_internal_factory_status_contract_matches_runtime_binding() -> None:
    worklink = (ROOT / "docs/internal/WORKLINK.md").read_text(encoding="utf-8")

    assert "additive top-level fields are ignored" in worklink
    assert (
        "`issue_key`, `pr_base`, `lock_session`, and `pr_url` are string-or-null"
        in worklink
    )
    assert "`validator` and `terminal_result` are object-or-null" in worklink
    assert "`park_snapshot` is string-or-null" in worklink
    assert "A null snapshot means the sandbox manifest is the only copy" in worklink
    assert "uses the run ID as identity; the issue key is optional display enrichment" in worklink
    assert "A null PR base is\n  allowed during recovery" in worklink
    assert "a populated base must always match the record" in worklink
    assert (
        "Completed\n  publication verification requires a non-null matching PR base before evidence"
        in worklink
    )


def test_daemon_rollout_docs_describe_shared_login_and_rotation_boundary() -> None:
    plugins = (ROOT / "docs/plugins.md").read_text()
    credentials = (ROOT / "docs/credentials.md").read_text()
    worklink = (ROOT / "docs/internal/WORKLINK.md").read_text()
    configuration = (ROOT / "docs/configuration.md").read_text()
    for text in (plugins, credentials, worklink):
        assert "worklink-opencode-login" not in text
        assert "credential API" in text or "`/api/credential`" in text
        assert "refreshable_unverified" in text
        assert "worklink-daemon" in text
    for text in (plugins, credentials):
        assert "MIMIR_WORKLINK_CODEX_RECONCILE_CRON" in text
        assert "auth.json.lock" in text
        assert "JWT expiry wins" in text
    assert "oauth_provenance" in credentials and "login_owner_id" in credentials
    for text in (plugins, credentials, worklink):
        assert "expires: 0" in text
        assert "20 minutes" in text
    assert "coordinated refresh API" in credentials
    assert "prevents simultaneous rotations" in credentials
    for text in (credentials, worklink, configuration):
        assert "--force-recreate" in text
    assert "reconciles its OAuth store" not in plugins
    assert "$XDG_DATA_HOME/opencode/auth.json" not in credentials
    assert "disabledTraces:[session,llm,tool]" in worklink
    assert "disabled_sensitive_otlp" in worklink
