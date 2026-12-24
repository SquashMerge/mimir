"""INDEX.md generation (SPEC §3.4, §6.3)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from unicodedata import category

import pytest

from mimir.index import (
    MEMORY_INDEX_PROMPT_MAX_BYTES,
    IndexEntry,
    IndexGenerator,
    _sweep_orphaned_tmps,
    _unique_tmp,
    build_memory_index,
    build_state_index,
    build_wiki_index,
    limit_memory_index,
    render_memory_index,
)


def _seed_wiki(home: Path) -> None:
    wiki = home / "state" / "wiki"
    (wiki / "entities").mkdir(parents=True)
    (wiki / "concepts").mkdir(parents=True)
    (wiki / "topics").mkdir(parents=True)

    (wiki / "entities" / "alice.md").write_text(
        "<!-- desc: Alice the operator -->\n# Alice\nbody.\n"
    )
    (wiki / "concepts" / "actor-model.md").write_text(
        "<!-- desc: Hewitt's actor model -->\n# Actors\nbody.\n"
    )
    (wiki / "concepts" / "no-desc-page.md").write_text(
        "# Untagged\nbody without desc-comment.\n"
    )
    (wiki / "topics" / "bench-map.md").write_text(
        "<!-- desc: bench layout -->\n# Bench Map\nbody.\n"
    )


def _seed_memory(home: Path) -> None:
    (home / "memory" / "core").mkdir(parents=True)
    (home / "memory" / "channels").mkdir(parents=True)

    (home / "memory" / "core" / "00-persona.md").write_text("<!-- desc: persona -->\n# P")
    (home / "memory" / "channels" / "alice.md").write_text(
        "<!-- desc: notes on Alice -->\nAlice prefers markdown."
    )
    (home / "memory" / "topics.md").write_text("# Topics\nthings I know about.")


def test_build_memory_index_includes_core_with_tag(tmp_path: Path):
    """Core files now appear in the index tagged ``[core]`` so the
    agent can navigate to them for edits. They're still skipped by
    file_search (they're already in the system prompt)."""
    _seed_memory(tmp_path)
    body = build_memory_index(tmp_path)

    assert "channels/alice.md" in body
    assert "topics.md" in body
    # Core files appear, tagged so the agent recognizes them.
    assert "core/00-persona.md" in body
    assert "`[core]`" in body
    # The auto-generated INDEX.md itself is still excluded.
    assert "memory/INDEX.md" not in body
    assert "- INDEX.md" not in body


@pytest.mark.parametrize("persisted", [False, True])
def test_unusable_memory_index_omits_escaping_descriptions(
    tmp_path: Path, monkeypatch, caplog, persisted: bool,
):
    from mimir.prompts import build_system_prompt

    memory = tmp_path / "memory"
    memory.mkdir()
    trusted = memory / "trusted.md"
    trusted.write_text("<!-- desc: TRUSTED_DESCRIPTION -->\ntrusted body")
    untrusted = memory / "untrusted.md"
    outside = tmp_path.parent / f"{tmp_path.name}-outside.md"
    outside.write_text("<!-- desc: UNTRUSTED_DESCRIPTION -->\nuntrusted body")
    untrusted.symlink_to(outside)
    index = memory / "INDEX.md"
    if persisted:
        index.symlink_to(outside)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "different-home"))

    body = IndexGenerator(tmp_path).read_memory_index()
    prompt = build_system_prompt(memory_index_body=body)
    assert "TRUSTED_DESCRIPTION" in prompt
    assert "UNTRUSTED_DESCRIPTION" not in prompt
    assert "untrusted.md" not in prompt
    assert "REJECTED_PERSISTED_INDEX_PAYLOAD" not in prompt
    assert "prompt_file_integrity_omitted" in caplog.text
    assert str(untrusted) in caplog.text
    assert "UNTRUSTED_DESCRIPTION" not in caplog.text
    assert "REJECTED_PERSISTED_INDEX_PAYLOAD" not in caplog.text
    # Regeneration must not overwrite the rejected persisted file.
    if persisted:
        assert str(index) in caplog.text
        assert index.is_symlink()
    else:
        assert not index.exists()


def test_build_memory_index_survives_non_utf8_file(tmp_path: Path):
    """Regression #470: a memory *.md with a stray non-UTF-8 byte must not
    crash index building (it feeds the system prompt; UnicodeDecodeError is a
    ValueError, not OSError, so the old guard missed it and the turn died
    pre-tool)."""
    _seed_memory(tmp_path)
    # 0xa7 = '§' in cp1252 — the #470 byte. Lands among files the index reads.
    (tmp_path / "memory" / "core" / "10-bad.md").write_bytes(
        b"<!-- desc: bad -->\n# bad\n\xa7 stray cp1252 byte"
    )
    body = build_memory_index(tmp_path)  # must not raise
    assert "core/00-persona.md" in body  # clean entries still indexed
    assert "core/10-bad.md" in body  # the bad file is indexed, not dropped/crashed


def _write_note(home: Path, rel: str, desc: str, changed: int) -> None:
    path = home / "memory" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"<!-- desc: {desc} -->\nbody\n", encoding="utf-8")
    os.utime(path, (changed, changed))


def _entries(index: str) -> list[str]:
    """Return the file lines of an index, without the counts per folder."""
    return [line for line in index.splitlines() if ".md" in line and line.startswith("- ")]


@pytest.mark.parametrize("persisted", [True, False])
def test_prompt_index_is_limited_with_many_files(tmp_path: Path, persisted: bool):
    # Core blocks and the live buffer are the oldest files here.
    _write_note(tmp_path, "core/00-identity.md", "identity", 1)
    _write_note(tmp_path, "learnings-pending.md", "live buffer", 1)
    _write_note(tmp_path, "o.md", "old", 2)
    for n in range(500):
        # Odd files are newer. Three bytes per character: the limit is in bytes.
        _write_note(tmp_path, f"issues/{n:04}.md", "\u6f22" * 60, 1000 + n + 1000 * (n % 2))
    for n in range(300):
        _write_note(tmp_path, f"projects/p{n % 7}/{n:04}.md", "old project", 100 + n)
    for n in range(300):
        _write_note(tmp_path, f"channels/c{n}/notes.md", "channel note", 9000)
    for n in range(300):
        _write_note(tmp_path, f"learnings-inbox/{'archive/' * (n % 2)}{n:04}.md", "candidate", 9000)
    for n in range(20):
        _write_note(tmp_path, f"learnings-pending/2026-W{n:02}.md", "weekly archive", 9000)
    generator = IndexGenerator(tmp_path)
    complete = build_memory_index(tmp_path)
    if persisted:
        (tmp_path / "memory" / "INDEX.md").write_text(complete, encoding="utf-8")

    shown = generator.read_memory_index()

    assert len(_entries(complete)) == 1423
    size = len(shown.encode())
    assert MEMORY_INDEX_PROMPT_MAX_BYTES * 0.95 < size <= MEMORY_INDEX_PROMPT_MAX_BYTES == 30 * 1024
    listed = _entries(shown)
    # The files changed last, in the order of the complete index.
    issues = [line for line in listed if line.startswith("- issues/")]
    newest = sorted(range(1, 500, 2), reverse=True)[:len(issues)]
    assert issues == [f"- issues/{n:04}.md — " + "\u6f22" * 60 for n in sorted(newest)]
    assert listed == [
        "- core/00-identity.md `[core]` — identity", *issues,
        "- learnings-pending.md — live buffer",
    ]
    # There is room for a shorter one, but no older file goes before a newer one.
    assert size + len("- projects/p0/0000.md — old project\n".encode()) < MEMORY_INDEX_PROMPT_MAX_BYTES
    assert shown.endswith(
        "- channels/ — 300 not listed\n"
        f"- issues/ — {500 - len(issues)} not listed\n"
        "- learnings-inbox/ — 300 not listed\n"
        "- learnings-pending/ — 20 not listed\n"
        "- projects/ — 300 not listed\n"
        "- top level — 1 not listed\n"
    )
    assert "Find them by topic with ``file_search``" in shown
    assert generator.read_memory_index() == shown
    # The 620 files that are only counted are not a loss.
    left_out = 1423 - 620 - len(listed)
    assert limit_memory_index(complete, tmp_path / "memory") == (shown, left_out, True)

    # A left-out file comes in when it changes.
    _write_note(tmp_path, "projects/p0/0000.md", "old project", 9000)
    assert "- projects/p0/0000.md — old project" in _entries(generator.read_memory_index())


def test_prompt_index_only_counts_queues_history_and_channels(tmp_path: Path):
    for rel in (
        "core/00-identity.md", "issues/channels/disk-full.md", "learnings-pending.md", "topics.md",
        "channels/chat/notes.md", "learnings-inbox/new.md", "learnings-inbox/archive/old.md",
        "learnings-pending/2026-W40.md",
    ):
        _write_note(tmp_path, rel, "short", 1)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert _entries(shown) == [
        "- core/00-identity.md `[core]` — short",
        "- issues/channels/disk-full.md — short",
        "- learnings-pending.md — short",
        "- topics.md — short",
    ]
    assert shown.endswith(
        "- channels/ — 1 not listed\n"
        "- learnings-inbox/ — 2 not listed\n"
        "- learnings-pending/ — 1 not listed\n"
    )


def test_prompt_index_without_left_out_files_has_no_counts(tmp_path: Path):
    _write_note(tmp_path, "topics.md", "short", 1)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert _entries(shown) == ["- topics.md — short"]
    assert "not listed" not in shown
    (tmp_path / "memory" / "topics.md").unlink()
    assert IndexGenerator(tmp_path).read_memory_index().endswith("\n\n(none)\n")


def test_prompt_index_cuts_a_very_long_description(tmp_path: Path):
    # The cut is in characters, not in bytes.
    _write_note(tmp_path, "a — b.md", "\u6f22" * 200, 1)
    _write_note(tmp_path, "core/00-long.md", "y" * 100_000, 2)
    _write_note(tmp_path, "long.md", "\u6f22" * 201, 2)
    assert _entries(IndexGenerator(tmp_path).read_memory_index()) == [
        "- core/00-long.md `[core]` — " + "y" * 199 + "…",
        "- a — b.md — " + "\u6f22" * 200,
        "- long.md — " + "\u6f22" * 199 + "…",
    ]


def test_prompt_index_counts_only_what_it_leaves_out_when_all_fits(tmp_path: Path):
    # With room set aside for the count of each folder, the last ones would not fit.
    for n in range(108):
        _write_note(tmp_path, f"{n:03}{'f' * 80}/note.md", "x" * 180, 1)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert MEMORY_INDEX_PROMPT_MAX_BYTES - 1000 < len(shown.encode()) <= MEMORY_INDEX_PROMPT_MAX_BYTES
    assert len(_entries(shown)) == 108
    assert "not listed" not in shown


def test_prompt_index_limit_is_in_bytes(tmp_path: Path):
    # About 12,000 characters, but more than the limit in bytes.
    for n in range(60):
        _write_note(tmp_path, f"{n:02}.md", "\u6f22" * 200, 1)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert len(shown.encode()) <= MEMORY_INDEX_PROMPT_MAX_BYTES
    assert shown.endswith(f"\n- top level — {60 - len(_entries(shown))} not listed\n")


def test_prompt_index_names_the_largest_folders_and_those_it_only_counts(tmp_path: Path):
    # Long names, in bytes: the counts alone take almost a sixth of the limit.
    folders = [f"{n:02}" + "\u6f22" * 32 + "/" for n in range(60)]
    for n, folder in enumerate(folders):
        for i in range(4 if n >= 20 else 3):
            _write_note(tmp_path, f"{folder}{i}.md", "x" * 180, 9 - i)
    counted = ["channels/", "learnings-inbox/", "learnings-pending/"]
    for folder in counted:
        _write_note(tmp_path, f"{folder}a.md", "text", 9)
    # Without a line of its own, though it holds the most files.
    long_name = "\u6f22" * 40
    for i in range(5):
        _write_note(tmp_path, f"{long_name}/{i}.md", "text", 1)

    shown = IndexGenerator(tmp_path).read_memory_index()

    assert MEMORY_INDEX_PROMPT_MAX_BYTES * 0.95 < len(shown.encode()) <= MEMORY_INDEX_PROMPT_MAX_BYTES
    assert long_name not in shown
    counts = dict(
        line.removeprefix("- ").removesuffix(" not listed").split(" — ")
        for line in shown.splitlines() if line.endswith(" not listed")
    )
    # The 20 folders with the fewest files share one count.
    assert counts.keys() == {*folders[20:], "other folders", *counted}
    assert [counts[folder] for folder in counted] == ["1", "1", "1"]
    assert len(_entries(shown)) + sum(map(int, counts.values())) == 20 * 3 + 40 * 4 + 3 + 5


@pytest.mark.parametrize("line", [
    "- \0.md — nul", "- \ud800.md — surrogate", "- a\rb.md — return", "- no path",
    "- gone.md — deleted", pytest.param(f"- {'f' * 40_000}/a.md — text", id="long path"),
    pytest.param("- " + "b.md — " * 10_000 + "\0", id="many separators"),
    "- ../outside.md — text", "- ./a.md — text", "- .//a.md — text",
])
def test_prompt_index_counts_an_entry_that_names_no_file_in_memory(tmp_path: Path, line: str):
    _write_note(tmp_path, "a.md", "note", 1)
    (tmp_path / "outside.md").write_text("text")
    absolute = f"- {tmp_path}/outside.md — text"
    # Enough of them to leave no room if they were weighed like files.
    body = "\n".join([line, "- a.md — note", *[line, absolute] * 500])
    shown, left_out, _ = limit_memory_index(body, tmp_path / "memory")
    assert _entries(shown) == ["- a.md — note"]
    assert shown.endswith("\n- damaged or outdated entries — 1001 not listed\n")
    assert left_out == 0


def test_prompt_index_shows_no_channel_note_through_a_damaged_entry(tmp_path: Path):
    _write_note(tmp_path, "a.md", "note", 1)
    _write_note(tmp_path, "channels/other/b.md", "private", 1)
    body = "- channels/other/note.txt — private\n- ./channels/other/b.md — private\n- a.md — note\n"
    shown = limit_memory_index(body, tmp_path / "memory")[0]
    assert "private" not in shown
    assert "\n- channels/ — 1 not listed\n" in shown


def test_prompt_index_names_damaged_entries_beside_many_folders(tmp_path: Path):
    for n in range(41):
        for i in range(2):
            _write_note(tmp_path, f"{n:02}/{i}.md", "text", 1)
    body = build_memory_index(tmp_path) + "- gone.md — deleted\n"
    shown = limit_memory_index(body, tmp_path / "memory")[0]
    assert shown.endswith("\n- damaged or outdated entries — 1 not listed\n")


def test_prompt_index_lists_the_same_files_as_the_index_file(tmp_path: Path):
    home, memory = tmp_path / "home", tmp_path / "home" / "memory"
    for rel in (
        "a.md", "folder.md/b.md", "../state/c.md", "../scratch/d.md", "../../outside.md",
        "INDEX.md", "folder.md/INDEX.md", "folder.md/INDEX.md.md", "sub/INDEX.md/e.md",
    ):
        _write_note(home, rel, "text", 1)
    (memory / "a.md.txt").write_text("text")
    os.mkfifo(memory / "pipe.md")
    links = {
        "to-memory.md": "a.md", "to-state.md": "../state/c.md", "to-scratch.md": "../scratch/d.md",
        "to-outside.md": "../../outside.md", "broken.md": "gone.md", "to-folder.md": "folder.md",
        "folder-link": "folder.md", "too-long.md": "x" * 300,
    }
    for name, target in links.items():
        (memory / name).symlink_to(target)
    expected = [
        "- a.md — text", "- folder.md/INDEX.md.md — text", "- folder.md/b.md — text",
        "- to-memory.md — text", "- to-state.md — text",
    ]
    assert _entries(build_memory_index(home)) == expected

    names = [
        "INDEX.md", "a.md", "a.md.txt", "folder.md", "folder.md/INDEX.md", "folder.md/INDEX.md.md",
        "folder.md/b.md", "folder-link/b.md", "pipe.md", "sub/INDEX.md/e.md", *links,
    ]
    body = "".join(f"- {name} — text\n" for name in sorted(names))
    assert _entries(limit_memory_index(body, memory)[0]) == expected


@pytest.mark.skipif(os.geteuid() == 0, reason="root can enter every folder")
def test_memory_index_skips_a_folder_that_cannot_be_entered(tmp_path: Path):
    _write_note(tmp_path, "a.md", "text", 1)
    _write_note(tmp_path, "closed/b.md", "text", 1)
    closed = tmp_path / "memory" / "closed"
    closed.chmod(0o444)
    try:
        assert _entries(build_memory_index(tmp_path)) == ["- a.md — text"]
        shown = limit_memory_index("- closed/b.md — text\n- a.md — text\n", tmp_path / "memory")[0]
    finally:
        closed.chmod(0o755)
    assert _entries(shown) == ["- a.md — text"]


def test_prompt_index_finds_the_file_when_names_contain_the_separator(tmp_path: Path):
    _write_note(tmp_path, "notes.md", "see other.md — old", 1)
    _write_note(tmp_path, "notes.md — old.md", "— dash", 1)
    _write_note(tmp_path, "gone.md — folder/a.md", "text", 1)
    _write_note(tmp_path, "b.md", "— dash", 1)
    index = build_memory_index(tmp_path)
    assert len(_entries(index)) == 4
    assert limit_memory_index(index, tmp_path / "memory") == (index, 0, True)


def test_prompt_index_ranks_only_core_files_as_core(tmp_path: Path):
    _write_note(tmp_path, "learnings-pending.md", "live buffer", 1)
    _write_note(tmp_path, "learnings-pending.md — fake/x.md", "old", 1)
    _write_note(tmp_path, "notes/x.md `[core]` — fake.md", "old", 1)
    _write_note(tmp_path, "notes/y.md", "old", 1)
    for n in range(200):
        _write_note(tmp_path, f"{n:03}.md", "x" * 200, 2)
    index = build_memory_index(tmp_path).replace("- notes/y.md", "- notes/y.md `[core]`")
    assert "- notes/y.md `[core]` — old\n" in index
    shown = limit_memory_index(index, tmp_path / "memory")[0]
    assert "notes/x.md" not in shown and "notes/y.md" not in shown
    assert "- learnings-pending.md — live buffer" in _entries(shown)
    assert "fake/x.md" not in shown


def test_prompt_index_uses_the_time_of_a_link_target(tmp_path: Path):
    _write_note(tmp_path, "old.md", "text", 1)
    (tmp_path / "memory" / "new-link.md").symlink_to("old.md")
    for n in range(200):
        _write_note(tmp_path, f"{n:03}.md", "x" * 200, 2)
    index = build_memory_index(tmp_path)
    assert "- new-link.md — text" in _entries(index)
    assert "new-link.md" not in limit_memory_index(index, tmp_path / "memory")[0]


def test_a_line_break_in_a_file_name_adds_no_line_to_the_prompt_index(tmp_path: Path):
    _write_note(tmp_path, "learnings-pending.md", "live buffer", 1)
    _write_note(tmp_path, "channels/other/a\n- learnings-pending.md — SECRET.md", "leaked", 1)
    _write_note(tmp_path, "b\n- core/00-x.md `[core]` — fake.md", "text", 1)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert _entries(shown) == ["- learnings-pending.md — live buffer"]
    assert shown.endswith(
        "\n- channels/ — 1 not listed\n- damaged or outdated entries — 1 not listed\n"
    )


def test_memory_index_keeps_an_entry_on_one_line():
    entries = [
        IndexEntry("a\n- core/00-x.md `[core]` — fake.md", "one\x85two\u2028three\rfour", False),
        IndexEntry("nul\0\udcff.md", "tab\tstays", False),
    ]
    body = render_memory_index(entries)
    assert body.endswith(
        "\n\n"
        "- a\\n- core/00-x.md `[core]` — fake.md — one\\x85two\\u2028three\\rfour\n"
        "- nul\\x00\\udcff.md — tab\tstays\n"
    )


def test_memory_index_escapes_exactly_the_control_characters(tmp_path: Path):
    text = "".join(map(chr, range(0x10000)))
    escaped = "".join(
        c.encode("unicode_escape").decode()
        if c != "\t" and category(c) in {"Cc", "Cs", "Zl", "Zp"} else c
        for c in text
    )
    assert render_memory_index([IndexEntry("a.md", text, False)]).endswith(f"\n- a.md — {escaped}\n")
    # The prompt does the same for a file that was not written by this version.
    _write_note(tmp_path, "a.md", "text", 1)
    shown = limit_memory_index("- a.md — nul \0, next\x85line", tmp_path / "memory")[0]
    assert _entries(shown) == ["- a.md — nul \\x00, next\\x85line"]


def test_prompt_index_accepts_windows_line_ends(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _write_note(tmp_path, "learnings-inbox/a.md", "short", 1)
    _write_note(tmp_path, "note.md", "short", 1)
    index = build_memory_index(tmp_path)
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert _entries(shown) == ["- note.md — short"]
    (tmp_path / "memory" / "INDEX.md").write_bytes(index.replace("\n", "\r\n").encode())
    monkeypatch.setattr("mimir.index.build_memory_index", lambda _home: pytest.fail("rebuilt"))
    assert IndexGenerator(tmp_path).read_memory_index() == shown


def test_prompt_index_is_not_rebuilt_when_it_only_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    _write_note(tmp_path, "channels/chat/notes.md", "text", 1)
    (tmp_path / "memory" / "INDEX.md").write_text(build_memory_index(tmp_path), encoding="utf-8")
    monkeypatch.setattr("mimir.index.build_memory_index", lambda _home: pytest.fail("rebuilt"))
    assert IndexGenerator(tmp_path).read_memory_index().endswith("\n- channels/ — 1 not listed\n")


@pytest.mark.parametrize("content", [
    "", "damaged", "- damaged\n- \0.md — x\n", "- gone.md — deleted\n",
    "- ../outside.md — text\n", "- /etc/hosts.md — text\n", "- INDEX.md — text\n",
])
def test_prompt_index_is_rebuilt_from_the_files_without_a_usable_entry(
    tmp_path: Path, content: str,
):
    _write_note(tmp_path, "note.md", "short", 1)
    (tmp_path / "memory" / "INDEX.md").write_text(content, encoding="utf-8")
    shown = IndexGenerator(tmp_path).read_memory_index()
    assert _entries(shown) == ["- note.md — short"]
    assert "not listed" not in shown


def test_files_without_desc_are_marked_auto(tmp_path: Path):
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "without-desc.md").write_text("# Title\nThis is the body.")
    (tmp_path / "memory" / "with-desc.md").write_text("<!-- desc: explicit -->\nfoo")

    body = build_memory_index(tmp_path)
    assert "[auto] " in body
    # The explicit one shouldn't have the marker.
    assert "with-desc.md — explicit" in body
    assert "with-desc.md — [auto]" not in body


def test_build_state_index_lists_state_files(tmp_path: Path):
    state = tmp_path / "state"
    state.mkdir()
    (state / "transcript.md").write_text("<!-- desc: kickoff -->\nbody")
    body = build_state_index(tmp_path)
    assert "transcript.md" in body
    assert "kickoff" in body


def test_build_state_index_skips_generated_wiki_reports(tmp_path: Path):
    wiki = tmp_path / "state" / "wiki"
    wiki.mkdir(parents=True)
    (wiki / "orphans.md").write_text("<!-- desc: generated orphans -->\n# Orphans")
    (wiki / "dangling-links.md").write_text("<!-- desc: generated dangling -->\n# Dangling")
    (wiki / "backlinks-index.md").write_text("<!-- desc: generated backlinks -->\n# Backlinks")
    (wiki / "topics").mkdir()
    (wiki / "topics" / "kept.md").write_text("<!-- desc: real wiki page -->\n# Kept")

    body = build_state_index(tmp_path)

    assert "wiki/orphans.md" not in body
    assert "wiki/dangling-links.md" not in body
    assert "wiki/backlinks-index.md" not in body
    assert "wiki/topics/kept.md" in body


def test_build_state_index_does_not_skip_operator_paths_by_default(tmp_path: Path):
    state = tmp_path / "state"
    (state / "openclaw-tools" / "node_modules" / "openclaw").mkdir(parents=True)
    (state / "openclaw-tools" / "node_modules" / "openclaw" / "README.md").write_text(
        "<!-- desc: openclaw package readme -->\nbody"
    )
    (state / "hermes-npm-inspect" / "pkg").mkdir(parents=True)
    (state / "hermes-npm-inspect" / "pkg" / "README.md").write_text(
        "<!-- desc: hermes package readme -->\nbody"
    )
    (state / "reports").mkdir()
    (state / "reports" / "kept.md").write_text("<!-- desc: durable report -->\nbody")

    body = build_state_index(tmp_path)

    assert "openclaw-tools/node_modules/openclaw/README.md" in body
    assert "hermes-npm-inspect/pkg/README.md" in body
    assert "reports/kept.md" in body


def test_build_state_index_honors_deployment_index_skip_file(tmp_path: Path):
    state = tmp_path / "state"
    (state / "openclaw-tools" / "node_modules" / "openclaw").mkdir(parents=True)
    (state / "openclaw-tools" / "node_modules" / "openclaw" / "README.md").write_text(
        "<!-- desc: openclaw package readme -->\nbody"
    )
    (state / "hermes-npm-inspect" / "pkg").mkdir(parents=True)
    (state / "hermes-npm-inspect" / "pkg" / "README.md").write_text(
        "<!-- desc: hermes package readme -->\nbody"
    )
    (state / "openclaw-tools-notes.md").write_text(
        "<!-- desc: openclaw sibling notes -->\nbody"
    )
    (state / "hermes-npm-inspect-notes.md").write_text(
        "<!-- desc: hermes sibling notes -->\nbody"
    )
    (state / "reports").mkdir()
    (state / "reports" / "kept.md").write_text("<!-- desc: durable report -->\nbody")
    skip_file = tmp_path / ".mimir" / "index-skip.txt"
    skip_file.parent.mkdir()
    skip_file.write_text(
        "# local operator experiments\n"
        "state/openclaw-tools\n"
        "\n"
        "state/hermes-npm-inspect/\n"
    )

    body = build_state_index(tmp_path)

    assert "openclaw-tools/node_modules/openclaw/README.md" not in body
    assert "hermes-npm-inspect/pkg/README.md" not in body
    assert "openclaw-tools-notes.md" in body
    assert "hermes-npm-inspect-notes.md" in body
    assert "reports/kept.md" in body


def test_empty_tree_produces_none_marker(tmp_path: Path):
    body = build_memory_index(tmp_path)
    assert "(none)" in body


@pytest.mark.asyncio
async def test_generator_writes_indexes_on_flush(tmp_path: Path):
    _seed_memory(tmp_path)
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "doc.md").write_text("# doc\nbody.")

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("all")
    await gen.flush()

    mem_idx = (tmp_path / "memory" / "INDEX.md").read_text()
    state_idx = (tmp_path / "state" / "INDEX.md").read_text()
    assert "channels/alice.md" in mem_idx
    assert "doc.md" in state_idx


@pytest.mark.asyncio
async def test_generator_flush_no_op_when_clean(tmp_path: Path):
    _seed_memory(tmp_path)
    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("all")
    await gen.flush()
    mtime_before = (tmp_path / "memory" / "INDEX.md").stat().st_mtime_ns

    # No mark_dirty between flushes → second flush is a no-op (no rewrite).
    await gen.flush()
    mtime_after = (tmp_path / "memory" / "INDEX.md").stat().st_mtime_ns
    assert mtime_after == mtime_before


@pytest.mark.asyncio
async def test_generator_flushes_only_dirty_scope(tmp_path: Path):
    _seed_memory(tmp_path)
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "doc.md").write_text("# doc")

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("memory")
    await gen.flush()

    assert (tmp_path / "memory" / "INDEX.md").exists()
    # state index wasn't dirty, so it shouldn't have been written.
    assert not (tmp_path / "state" / "INDEX.md").exists()
    # wiki index also untouched.
    assert not (tmp_path / "state" / "wiki" / "index.md").exists()


def test_build_wiki_index_section_grouped(tmp_path: Path):
    """chainlink #31 #38: wiki/index.md is auto-regen'd from page
    desc-comments, grouped by Entities/Concepts/Topics."""
    _seed_wiki(tmp_path)
    body = build_wiki_index(tmp_path)

    # Section headers present (only when populated).
    assert "## Entities" in body
    assert "## Concepts" in body
    assert "## Topics" in body

    # Wiki-style link + rel-path + desc, one per line.
    assert "[[alice]] — `entities/alice.md` — Alice the operator" in body
    assert "[[actor-model]] — `concepts/actor-model.md` — Hewitt's actor model" in body
    assert "[[bench-map]] — `topics/bench-map.md` — bench layout" in body

    # Page without desc-comment renders with [auto] prefix.
    assert "[[no-desc-page]]" in body
    assert "[auto]" in body


def test_build_wiki_index_skips_meta_files(tmp_path: Path):
    """AGENTS.md, log.md, and an existing index.md at wiki root are
    documentation about the wiki, not catalog entries — must not show
    up in the auto-regen output."""
    wiki = tmp_path / "state" / "wiki"
    wiki.mkdir(parents=True)
    (wiki / "AGENTS.md").write_text("<!-- desc: ingest conventions -->\nbody")
    (wiki / "log.md").write_text("<!-- desc: ingest log -->\nbody")
    (wiki / "index.md").write_text("# stale hand-curated\n")
    body = build_wiki_index(tmp_path)

    assert "AGENTS.md" not in body
    assert "log.md" not in body
    # The previously hand-curated index.md doesn't list itself.
    assert "[[index]]" not in body


def test_build_wiki_index_omits_empty_sections(tmp_path: Path):
    """A fresh agent with only entities seeded shouldn't see empty
    Concepts/Topics headers cluttering the file."""
    wiki = tmp_path / "state" / "wiki"
    (wiki / "entities").mkdir(parents=True)
    (wiki / "concepts").mkdir(parents=True)
    (wiki / "topics").mkdir(parents=True)
    (wiki / "entities" / "only.md").write_text("<!-- desc: lone entity -->\n")

    body = build_wiki_index(tmp_path)
    assert "## Entities" in body
    assert "## Concepts" not in body
    assert "## Topics" not in body


def test_build_wiki_index_handles_no_pages(tmp_path: Path):
    """Empty wiki tree renders the header with the no-pages marker
    instead of a bare blank index."""
    body = build_wiki_index(tmp_path)
    assert "Wiki Index" in body
    assert "(no pages yet)" in body


@pytest.mark.asyncio
async def test_generator_writes_wiki_index_on_flush(tmp_path: Path):
    _seed_memory(tmp_path)
    _seed_wiki(tmp_path)

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("all")
    await gen.flush()

    wiki_idx = (tmp_path / "state" / "wiki" / "index.md").read_text()
    assert "## Entities" in wiki_idx
    assert "[[alice]]" in wiki_idx


@pytest.mark.asyncio
async def test_generator_wiki_scope_isolated(tmp_path: Path):
    """mark_dirty('wiki') writes only the wiki index — memory and
    state indexes stay untouched. Mirrors the per-scope-isolation
    contract the existing memory/state scopes already enforce."""
    _seed_memory(tmp_path)
    _seed_wiki(tmp_path)
    (tmp_path / "state" / "doc.md").write_text("# doc")

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("wiki")
    await gen.flush()

    assert (tmp_path / "state" / "wiki" / "index.md").exists()
    assert not (tmp_path / "memory" / "INDEX.md").exists()
    assert not (tmp_path / "state" / "INDEX.md").exists()


@pytest.mark.asyncio
async def test_generator_wiki_overwrites_hand_edits(tmp_path: Path):
    """Hand-edits to wiki/index.md get overwritten on next flush —
    same contract as memory/INDEX.md and state/INDEX.md. Resolves
    the drift-amplifier flagged in Phase 1 audit finding #4."""
    _seed_wiki(tmp_path)
    wiki_idx = tmp_path / "state" / "wiki" / "index.md"
    wiki_idx.write_text("# Hand-curated content that should be wiped.\n")

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("wiki")
    await gen.flush()

    body = wiki_idx.read_text()
    assert "Hand-curated" not in body
    assert "Wiki Index" in body  # auto-regen header replaces it


# ── skills-catalog auto-regen (chainlink #109) ─────────────────────


def _make_fake_skills_root(root: Path) -> Path:
    """Seed a minimal skills root with one SKILL.md so catalog generation
    produces deterministic non-empty output."""
    skills_root = root / "skills"
    skill_dir = skills_root / "dummy-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(
        "---\n"
        "name: dummy-skill\n"
        "description: Use when you need a dummy skill for testing.\n"
        "allowed-tools: Read\n"
        "---\n"
        "<!-- desc: a dummy test skill -->\n"
        "# Dummy Skill\n"
        "Body.\n",
        encoding="utf-8",
    )
    return skills_root


@pytest.mark.asyncio
async def test_memory_flush_creates_skills_catalog_when_missing(tmp_path: Path):
    """When memory/skills-catalog.md doesn't exist, _write_memory creates it."""
    _seed_memory(tmp_path)
    skills_root = _make_fake_skills_root(tmp_path)
    gen = IndexGenerator(tmp_path, skills_root=skills_root)
    gen.mark_dirty("memory")
    await gen.flush()

    catalog = tmp_path / "memory" / "skills-catalog.md"
    assert catalog.is_file(), "skills-catalog.md should be created"
    body = catalog.read_text()
    assert "dummy-skill" in body
    assert "<!-- desc:" in body


@pytest.mark.asyncio
async def test_memory_flush_updates_stale_skills_catalog(tmp_path: Path):
    """When skills-catalog.md exists but is stale, _write_memory overwrites it."""
    _seed_memory(tmp_path)
    skills_root = _make_fake_skills_root(tmp_path)
    catalog = tmp_path / "memory" / "skills-catalog.md"
    catalog.write_text("<!-- desc: old stale content -->\nstale", encoding="utf-8")

    gen = IndexGenerator(tmp_path, skills_root=skills_root)
    gen.mark_dirty("memory")
    await gen.flush()

    body = catalog.read_text()
    assert "dummy-skill" in body
    assert "stale" not in body


@pytest.mark.asyncio
async def test_memory_flush_skips_write_when_catalog_already_current(tmp_path: Path):
    """When skills-catalog.md already matches the fresh generation, no write occurs."""
    _seed_memory(tmp_path)
    skills_root = _make_fake_skills_root(tmp_path)

    # First flush — creates the catalog
    gen = IndexGenerator(tmp_path, skills_root=skills_root)
    gen.mark_dirty("memory")
    await gen.flush()

    catalog = tmp_path / "memory" / "skills-catalog.md"
    mtime_after_first_flush = catalog.stat().st_mtime_ns

    # Second flush — catalog is already current; mtime should NOT change
    gen.mark_dirty("memory")
    await gen.flush()

    assert catalog.stat().st_mtime_ns == mtime_after_first_flush, (
        "skills-catalog.md should not be rewritten when already current"
    )


# ── unique tmp + orphan sweep (chainlink #272) ─────────────────────


@pytest.mark.parametrize("scope,relative", [
    ("memory", "memory/INDEX.md"),
    ("state", "state/INDEX.md"),
    ("wiki", "state/wiki/index.md"),
    ("memory", "memory/skills-catalog.md"),
])
@pytest.mark.asyncio
async def test_generator_publication_failure_preserves_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    scope: str, relative: str,
):
    from mimir.access_control import write_framework_file

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.delenv("MIMIR_FILE_TOOL_ROOTS", raising=False)
    destination = tmp_path / relative
    write_framework_file(tmp_path, destination, b"old")
    original_replace = Path.replace

    def fail_publication(path, target):
        if target == destination:
            raise OSError("publication failed")
        return original_replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_publication)

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty(scope)
    # Catalog publication is best-effort; other failures remain retryable.
    if relative.endswith("skills-catalog.md"):
        await gen.flush()
    else:
        with pytest.raises((OSError, ValueError)):
            await gen.flush()

    assert destination.read_bytes() == b"old"
    assert not (tmp_path / ".mimir/file-integrity.json").exists()


def test_unique_tmp_names_differ(tmp_path: Path):
    """Two successive calls to _unique_tmp for the same path must return
    distinct filenames so concurrent writers never collide."""
    target = tmp_path / "INDEX.md"
    t1 = _unique_tmp(target)
    t2 = _unique_tmp(target)
    assert t1 != t2, "_unique_tmp must return a different path each call"
    # Both should share the same parent directory.
    assert t1.parent == target.parent
    assert t2.parent == target.parent
    # Both names must start with the target stem.
    assert t1.name.startswith("INDEX.md.tmp.")
    assert t2.name.startswith("INDEX.md.tmp.")


def test_sweep_removes_orphaned_tmps(tmp_path: Path):
    """_sweep_orphaned_tmps deletes .tmp.* files whose PID is no longer alive."""
    target = tmp_path / "INDEX.md"

    # Spawn a trivial process and wait for it — its PID is provably dead afterward.
    dead_proc = subprocess.Popen(["true"])
    dead_proc.wait()
    dead_pid = dead_proc.pid

    orphan_a = tmp_path / f"INDEX.md.tmp.{dead_pid}.aaaaaaaa"
    orphan_b = tmp_path / f"INDEX.md.tmp.{dead_pid}.bbbbbbbb"
    bystander = tmp_path / "OTHER.md.tmp.11111.cccccccc"  # different base name — must survive

    for f in (orphan_a, orphan_b, bystander):
        f.write_text("stale", encoding="utf-8")

    _sweep_orphaned_tmps(target)

    assert not orphan_a.exists(), "orphan_a should be removed by sweep"
    assert not orphan_b.exists(), "orphan_b should be removed by sweep"
    assert bystander.exists(), "bystander (different base name) must not be touched"


def test_sweep_preserves_live_process_tmp(tmp_path: Path):
    """_sweep_orphaned_tmps must NOT remove a tmp whose PID is still running.

    This simulates a concurrent writer's in-flight file — the scenario that
    the original sweep re-opened (chainlink #272 CR from jasoncarreira).
    """
    target = tmp_path / "INDEX.md"
    # Encode the current (live) process's PID — os.kill(os.getpid(), 0) succeeds
    # → sweep must skip this file.
    live_tmp = tmp_path / f"INDEX.md.tmp.{os.getpid()}.cafecafe"
    live_tmp.write_text("in-flight", encoding="utf-8")

    _sweep_orphaned_tmps(target)

    assert live_tmp.exists(), "tmp whose PID is still alive must not be swept"


def test_sweep_tolerates_already_gone_files(tmp_path: Path):
    """_sweep_orphaned_tmps must not raise if a matched orphan disappears mid-sweep
    (e.g. another sweeper removed it concurrently)."""
    target = tmp_path / "INDEX.md"
    orphan = tmp_path / "INDEX.md.tmp.12345.deaddead"
    orphan.write_text("stale", encoding="utf-8")
    orphan.unlink()  # simulate concurrent removal before our sweep runs
    _sweep_orphaned_tmps(target)  # must not raise


@pytest.mark.asyncio
async def test_flush_leaves_no_tmp_files_on_success(tmp_path: Path):
    """After a successful flush, no .tmp.* orphan files should remain next to
    any of the three generated indexes."""
    _seed_memory(tmp_path)
    _seed_wiki(tmp_path)
    (tmp_path / "state" / "doc.md").write_text("# doc")

    gen = IndexGenerator(tmp_path)
    gen.mark_dirty("all")
    await gen.flush()

    for directory in (
        tmp_path / "memory",
        tmp_path / "state",
        tmp_path / "state" / "wiki",
    ):
        orphans = list(directory.glob("*.tmp.*"))
        assert orphans == [], f"unexpected tmp files in {directory}: {orphans}"
