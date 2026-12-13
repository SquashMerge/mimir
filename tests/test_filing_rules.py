"""chainlink #31 Phase 4: setup_home seeds memory/core/60-filing-rules.md.

The 60- block describes the filing boundaries for memory and state.
"""

from __future__ import annotations

from pathlib import Path

from mimir.cli import DEFAULT_FILING_RULES, setup_home


def test_setup_writes_filing_rules(tmp_path: Path):
    home = tmp_path / "agent"
    status = setup_home(home)

    rules = home / "memory" / "core" / "60-filing-rules.md"
    assert rules.is_file()

    body = rules.read_text()
    # Core block convention: first line is the desc comment INDEX.md reads.
    assert body.splitlines()[0].startswith("<!-- desc:")

    # Status report mentions the file when newly created.
    files = status["files_created"]
    assert "memory/core/60-filing-rules.md" in files


def test_setup_filing_rules_idempotent(tmp_path: Path):
    """Operator edits to 60-filing-rules.md (e.g., agent-specific layer
    additions) must not be clobbered on re-run. Mirrors the
    heartbeat-patterns idempotency contract."""
    home = tmp_path / "agent"
    setup_home(home)

    rules = home / "memory" / "core" / "60-filing-rules.md"
    user_body = "<!-- desc: customized -->\n# Filing Rules (operator edit)\n"
    rules.write_text(user_body)

    setup_home(home)
    assert rules.read_text() == user_body  # not clobbered


def test_default_filing_rules_starts_with_desc_comment():
    assert DEFAULT_FILING_RULES.startswith("<!-- desc:")


def test_default_filing_rules_keep_boundaries_and_fit_core_budget():
    body = DEFAULT_FILING_RULES
    assert len(body) < 2_000
    assert "the operator's merge approves" in body
    assert "reflection owns `memory/learnings-pending.md`" in body
    assert "direct edits are overwritten" in body
    assert "`state/raw/` so citations remain stable" in body
