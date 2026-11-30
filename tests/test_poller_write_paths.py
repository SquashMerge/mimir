"""Shipped and home-installed poller agent-write destinations."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from mimir.poller_write_paths import refused_poller_write_paths
from mimir.pollers import discover_pollers


def _audit_script(tmp_path: Path, source: str) -> tuple[str, ...]:
    script = tmp_path / "scripts"
    script.mkdir()
    (script / "poller.py").write_text(source, encoding="utf-8")
    entry = {"name": "example", "command": "python3 scripts/poller.py"}
    return refused_poller_write_paths(tmp_path, entry, tmp_path)


def test_module_docstring_read_paths_are_not_reported(tmp_path: Path):
    assert _audit_script(
        tmp_path,
        '"""Reads state/research/*.md; a research turn cannot write live state."""\n',
    ) == ()


def test_same_read_description_in_prompt_constant_is_reported(tmp_path: Path):
    assert _audit_script(
        tmp_path,
        'PROMPT = "Reads state/research/*.md; a research turn cannot write live state."\n',
    ) == ("state/research/*.md",)


@pytest.mark.parametrize("prefix", [
    "def poll():\n    ",
    "async def poll():\n    ",
    "class Poller:\n    ",
    "class Poller:\n    def poll(self):\n        ",
    "def poll():\n    class Inner:\n        ",
    "def poll():\n    async def inner():\n        ",
])
def test_nested_docstrings_are_not_reported(tmp_path: Path, prefix: str):
    assert _audit_script(
        tmp_path,
        f'{prefix}"""Write state/research/*.md."""\n',
    ) == ()


@pytest.mark.parametrize("source", [
    '"""Maintainer documentation."""\n"Write state/research/*.md"\n',
    'f"Write state/research/*.md"\n',
    'PROMPT = f"Write state/research/{name}.md"\n',
    'def poll():\n    """Maintainer documentation."""\n    "Write state/research/*.md"\n',
    'async def poll():\n    """Maintainer documentation."""\n    prompt = "Write state/research/*.md"\n',
    'class Poller:\n    """Maintainer documentation."""\n    PROMPT = "Write state/research/*.md"\n',
    'if True:\n    "Write state/research/*.md"\n',
])
def test_non_docstring_prompts_remain_reported(tmp_path: Path, source: str):
    expected = "state/research/{expression}.md" if "{name}" in source else "state/research/*.md"
    assert _audit_script(tmp_path, source) == (expected,)


def test_proposal_worktree_prompt_is_not_reported(tmp_path: Path):
    assert _audit_script(
        tmp_path, 'PROMPT = "Write state/research/report.md in a proposal worktree."\n',
    ) == ()


def test_declared_and_draft_env_paths_remain_reported(tmp_path: Path):
    entry = {
        "name": "example",
        "agent_write_paths": ["state/research/*.md", "${STATE_DIR}/notes.md"],
        "env": {
            "DRAFT_PATH": "Write ${STATE_DIR}/draft.md",
            "OTHER_PATH": "Write state/research/ignored.md",
        },
    }
    assert refused_poller_write_paths(tmp_path, entry, tmp_path) == (
        "state/pollers/example/draft.md",
        "state/pollers/example/notes.md",
        "state/research/*.md",
    )


def test_discovery_does_not_execute_or_import_poller(tmp_path: Path):
    assert _audit_script(
        tmp_path,
        'import nonexistent_poller_discovery_dependency\n'
        'raise AssertionError("Poller discovery must not execute this script")\n'
        'PROMPT = "Write state/research/*.md"\n',
    ) == ("state/research/*.md",)


def test_shipped_poller_prompts_and_declarations_have_no_vetoed_writes(tmp_path: Path):
    root = Path(__file__).resolve().parents[1] / "mimir"
    failures = []
    for skills in (root / "skills", root / "optional-skills"):
        for manifest in sorted(skills.rglob("pollers.json")):
            for entry in json.loads(manifest.read_text(encoding="utf-8"))["pollers"]:
                for path in refused_poller_write_paths(manifest.parent, entry, tmp_path):
                    failures.append(f"{entry['name']}: {path} ({manifest})")
    assert not failures, "\n".join(failures)


def test_vetoed_prompt_and_declaration_warn_for_home_poller(
    tmp_path: Path, caplog,
):
    skill = tmp_path / "skills" / "example"
    (skill / "scripts").mkdir(parents=True)
    (skill / "scripts" / "poller.py").write_text(
        'print({"prompt": "Write draft to state/pollers/example/drafts/note.md"})\n',
        encoding="utf-8",
    )
    entry = {
        "name": "example", "command": "python3 scripts/poller.py", "cron": "* * * * *",
        "agent_write_paths": ["$STATE_DIR/notes.md"],
    }
    (skill / "pollers.json").write_text(json.dumps({"pollers": [entry]}), encoding="utf-8")
    assert refused_poller_write_paths(skill, entry, tmp_path) == (
        "state/pollers/example/drafts/note.md", "state/pollers/example/notes.md",
    )
    with caplog.at_level(logging.WARNING, logger="mimir.pollers"):
        assert len(discover_pollers(tmp_path / "skills", state_root=tmp_path / "state" / "pollers")) == 1
    assert "poller=example path=state/pollers/example/drafts/note.md" in caplog.text
    assert "poller=example path=state/pollers/example/notes.md" in caplog.text


def test_scratch_and_proposal_destinations_are_not_reported(tmp_path: Path):
    entry = {"name": "example", "agent_write_paths": ["scratch/turns/this-turn/draft.md"]}
    assert refused_poller_write_paths(tmp_path, entry, tmp_path) == ()


def test_interpolated_poller_drafts_directory_is_detected(tmp_path: Path):
    script = tmp_path / "scripts"
    script.mkdir()
    (script / "poller.py").write_text(
        'STATE_DIR = None\nDRAFTS_DIR = STATE_DIR / "drafts"\n'
        'prompt = f"Write your draft to {DRAFTS_DIR}/report.md"\n',
        encoding="utf-8",
    )
    entry = {"name": "example", "command": "python3 scripts/poller.py"}
    assert refused_poller_write_paths(tmp_path, entry, tmp_path) == (
        "state/pollers/example/drafts/report.md",
    )
