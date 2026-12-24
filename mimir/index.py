"""Auto-generated INDEX.md files (SPEC §3.4).

Three indexes:
- ``memory/INDEX.md`` — all memory files except itself. The system prompt gets
  a version of it that is limited in size (``limit_memory_index``).
- ``state/INDEX.md`` — bulk state files. NOT in the prompt; the agent reads
  it on demand via ``read_file`` or finds files via ``file_search`` (Phase 3).
- ``state/wiki/index.md`` — section-grouped catalog of wiki pages
  (entities/, concepts/, topics/). NOT in the prompt; surfaces the wiki
  layout for browse, with each entry's desc-comment as its description.

All three rebuild end-of-turn (debounced — N writes in one turn collapse
to one tree walk per dirty scope). Files without an explicit
``<!-- desc: -->`` comment render with an ``[auto]`` prefix so the agent
can see its own omissions and self-correct. An entry of the memory index is
in the prompt only while there is room for it.
The wiki regen replaces the previously hand-curated wiki/index.md
(chainlink #31 #38) — hand-edits are overwritten same way the other two
indexes already worked.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import stat
import uuid
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from ._paths import live_loader_path_allowed
from .core_blocks import _prompt_file_is_trusted, describe_file, read_text_lossy
from .index_skip import deployment_index_skip_entries, is_index_skipped

log = logging.getLogger(__name__)

# Upper size of the memory index in the system prompt.
MEMORY_INDEX_PROMPT_MAX_BYTES = 30 * 1024
# Longer descriptions are cut there. ``[auto]`` ones have at most 120 characters.
_PROMPT_DESCRIPTION_MAX_CHARS = 200
# The prompt only counts these: review queues, history and per-channel notes.
_PROMPT_COUNTED_FOLDERS = frozenset({"channels/", "learnings-inbox/", "learnings-pending/"})
# More folders and longer names share one count, so that the counts are limited too.
_PROMPT_MAX_FOLDERS = 40
_PROMPT_FOLDER_MAX_BYTES = 100
# Counts the entries that name no file. maintenance.md explains it.
_PROMPT_UNKNOWN_ENTRIES = "damaged or outdated entries"
# Line breaks, other control characters and surrogates, which UTF-8 cannot encode.
_CONTROLS = re.compile(r"[\x00-\x08\x0a-\x1f\x7f-\x9f\u2028\u2029\ud800-\udfff]")

# Matches the PID embedded in ``_unique_tmp``'s suffix: ``.tmp.<pid>.<8-hex>``.
_ORPHAN_TMP_PAT = re.compile(r"\.tmp\.(\d+)\.[0-9a-f]{8}$")


def _unique_tmp(path: Path) -> Path:
    """Return a unique per-call tmp path next to *path*.

    Using a fixed suffix like ``.md.tmp`` is a race — two concurrent writers
    share the same name and one writer's ``tmp.replace(path)`` raises
    ``FileNotFoundError`` when the other already consumed the file.  A
    PID + random-hex suffix makes each writer's tmp unique so concurrent
    writers never step on each other (chainlink #272).
    """
    tag = f"{os.getpid()}.{uuid.uuid4().hex[:8]}"
    return path.with_name(path.name + f".tmp.{tag}")


def _sweep_orphaned_tmps(path: Path) -> None:
    """Remove leftover ``*.tmp.*`` files adjacent to *path* from prior crashes.

    Called at the start of each ``_write_*`` method.  Only unlinks tmps whose
    encoded PID is no longer alive — a concurrent writer's in-flight tmp is
    protected because ``os.kill(live_pid, 0)`` succeeds and the file is skipped.

    Guard logic (per-PID liveness, chainlink #272):

    - Parse the PID from the ``.tmp.<pid>.<8-hex>`` suffix via ``_ORPHAN_TMP_PAT``.
    - ``os.kill(pid, 0)`` raises ``ProcessLookupError`` when the PID is dead
      → safe to unlink.  Raises ``PermissionError`` when the PID exists but we
      cannot signal it → treat as alive (conservative).  Returns normally when
      the process is alive → skip.
    - Files whose name doesn't match ``_ORPHAN_TMP_PAT`` are skipped
      (unrecognised format → conservative).
    """
    for orphan in path.parent.glob(path.name + ".tmp.*"):
        m = _ORPHAN_TMP_PAT.search(orphan.name)
        if m is None:
            continue  # unrecognised suffix — skip conservatively
        pid = int(m.group(1))
        try:
            os.kill(pid, 0)
            continue  # PID alive → in-flight tmp; leave it alone
        except ProcessLookupError:
            pass  # PID dead → safe to unlink
        except PermissionError:
            continue  # PID exists but we can't probe it → treat as alive
        try:
            orphan.unlink(missing_ok=True)
        except OSError:
            pass  # already gone — race with another sweeper; harmless


@dataclass
class IndexEntry:
    rel_path: str
    description: str
    is_auto: bool
    is_core: bool = False


def _walk_tree(root: Path, exclude_names: set[str]) -> list[Path]:
    if not live_loader_path_allowed(root) or not root.is_dir():
        return []
    out: list[Path] = []
    for path in root.rglob("*.md"):
        # Unlike Path.is_file(), this skips a file that cannot be examined.
        if not live_loader_path_allowed(path) or not os.path.isfile(path):
            continue
        if path.name in exclude_names:
            continue
        # Exclude any path that has a segment in exclude_names (e.g. memory/core).
        if any(part in exclude_names for part in path.relative_to(root).parts):
            continue
        out.append(path)
    return sorted(out)


def _build_entries(root: Path, files: list[Path]) -> list[IndexEntry]:
    entries: list[IndexEntry] = []
    for path in files:
        if not live_loader_path_allowed(path):
            continue
        try:
            text = read_text_lossy(path)
        except OSError:
            continue
        desc, is_auto = describe_file(text)
        rel = path.relative_to(root).as_posix()
        is_core = rel.startswith("core/")
        entries.append(IndexEntry(
            rel_path=rel, description=desc, is_auto=is_auto, is_core=is_core,
        ))
    return entries


_MEMORY_INDEX_HEADER = (
    "# Memory Index\n\n"
    "Files under memory/. Core blocks are tagged ``[core]``: they are inlined in "
    "every system prompt under ``## Core memory`` and change through "
    "``open_proposal``. Read directly with ``read_file`` if you know the path; "
    "use ``file_search`` to find non-core files by topic (file_search "
    "skips core because it's already in the prompt).\n\n"
)


def _escape_controls(line: str) -> str:
    return _CONTROLS.sub(
        lambda match: match[0].encode("unicode_escape").decode("ascii"), line,
    )


def render_memory_index(entries: list[IndexEntry]) -> str:
    """Render the memory/INDEX.md body.

    Core blocks are listed with a ``[core]`` tag. They're already
    inlined in every system prompt under ``## Core memory``, but the
    index needs to know they exist so the agent can edit them when
    it wants to (the index is the agent's "where do I edit X?" map).
    Control characters are escaped, so that an entry is always one line."""
    if not entries:
        return _MEMORY_INDEX_HEADER + "(none)\n"
    # Core first (numeric prefix order), then non-core. Within each
    # group preserve the lexicographic order from the walker.
    core_entries = [e for e in entries if e.is_core]
    other_entries = [e for e in entries if not e.is_core]
    lines: list[str] = []
    for e in core_entries:
        prefix = "[auto] " if e.is_auto else ""
        body = e.description or "(no description)"
        lines.append(f"- {e.rel_path} `[core]` — {prefix}{body}")
    if core_entries and other_entries:
        lines.append("")
    for e in other_entries:
        prefix = "[auto] " if e.is_auto else ""
        body = e.description or "(no description)"
        lines.append(f"- {e.rel_path} — {prefix}{body}")
    return _MEMORY_INDEX_HEADER + "\n".join(map(_escape_controls, lines)) + "\n"


def _memory_file_times(memory_root: Path) -> dict[str, int]:
    """Return when each file that an index entry can name was last changed.

    These are the files that ``build_memory_index`` lists, without the folders
    that the prompt only counts.
    """
    times: dict[str, int] = {}
    for folder, subfolders, names in os.walk(memory_root):
        if Path(folder) == memory_root:
            subfolders[:] = [n for n in subfolders if f"{n}/" not in _PROMPT_COUNTED_FOLDERS]
        for path in (Path(folder, name) for name in names if name.endswith(".md")):
            try:
                info = path.lstat()
                if stat.S_ISLNK(info.st_mode) and _prompt_file_is_trusted(memory_root.parent, path):
                    info = path.stat()
            except OSError:
                continue
            path = path.relative_to(memory_root)
            if stat.S_ISREG(info.st_mode) and "INDEX.md" not in path.parts:
                times[path.as_posix()] = info.st_mtime_ns
    return times


def _split_entry(line: str, files: dict[str, int], longest: int) -> tuple[str, int] | None:
    """Return the file that an index entry names, and where its description starts.

    A name may contain the separator, so the longest path that is a file counts.
    ``longest`` is the length of the longest path, so that a long line stays cheap.
    """
    end = len("-  `[core]` — ") + longest
    while (end := line.rfind(" — ", 0, end + 2)) > 0:
        path = line[2:end].removesuffix(" `[core]`")
        if path in files:
            return path, end + len(" — ")
    return None


def limit_memory_index(body: str, memory_root: Path) -> tuple[str, int, bool]:
    """Return the system prompt's version of a complete memory index.

    The second value is the number of entries that did not fit, and the third
    one tells whether ``body`` has any usable entry. Core blocks and the live
    learnings buffer come first, then the files changed last. Only the files
    decide, so a turn that changes none leaves the prompt cache intact.
    """
    times = _memory_file_times(memory_root)
    longest = max(map(len, times), default=0)
    folders: list[str] = []  # one per entry, for the counts
    lines: dict[int, str] = {}
    priority: dict[int, tuple[bool, int, int]] = {}
    for line in body.split("\n"):
        if not line.startswith("- "):
            continue
        folder = line[2:line.find("/") + 1]
        if folder in _PROMPT_COUNTED_FOLDERS:
            folders.append(folder)
            continue
        line = _escape_controls(line.removesuffix("\r"))
        entry = _split_entry(line, times, longest)
        if entry is None:
            folders.append(_PROMPT_UNKNOWN_ENTRIES)
            continue
        path, start = entry
        if len(line) - start > _PROMPT_DESCRIPTION_MAX_CHARS:
            line = line[:start + _PROMPT_DESCRIPTION_MAX_CHARS - 1] + "…"
        first = path.startswith("core/") or path == "learnings-pending.md"
        i = len(folders)
        folders.append(path[:path.find("/") + 1] or "top level")
        lines[i] = line + "\n"
        priority[i] = (not first, -times[path], i)
    if not folders:
        return _MEMORY_INDEX_HEADER + "(none)\n", 0, False

    usable = any(name != _PROMPT_UNKNOWN_ENTRIES for name in folders)
    short = Counter(name for name in folders if len(name.encode()) <= _PROMPT_FOLDER_MAX_BYTES)
    named = {name for name, _ in short.most_common(_PROMPT_MAX_FOLDERS)}
    named |= _PROMPT_COUNTED_FOLDERS | {_PROMPT_UNKNOWN_ENTRIES}
    labels = [name if name in named else "other folders" for name in folders]

    def render(listed: Iterable[int]) -> str:
        listed = sorted(listed)
        text = _MEMORY_INDEX_HEADER + "".join(lines[i] for i in listed)
        counts = Counter(labels) - Counter(labels[i] for i in listed)
        if counts:
            text += (
                "\nFiles not listed above, by folder. Find them by topic with "
                "``file_search`` or by name with ``ls``.\n"
            )
        return text + "".join(f"- {name} — {counts[name]} not listed\n" for name in sorted(counts))

    text = render(lines)
    if len(text.encode()) <= MEMORY_INDEX_PROMPT_MAX_BYTES:
        return text, 0, usable
    # Set room aside for the counts of all folders; the real ones are never longer.
    room = MEMORY_INDEX_PROMPT_MAX_BYTES - len(render([]).encode())
    listed: list[int] = []
    for i in sorted(lines, key=priority.__getitem__):
        room -= len(lines[i].encode())
        if room < 0:
            break
        listed.append(i)
    return render(listed), len(lines) - len(listed), usable


# Section-grouped wiki layout. Order matters — Entities first (the
# named referents), then Concepts (ideas), then Topics (long-form
# writeups). Mirrors the existing hand-curated wiki/index.md shape so
# the auto-regen is a drop-in replacement.
_WIKI_SECTIONS: tuple[tuple[str, str], ...] = (
    ("entities", "Entities"),
    ("concepts", "Concepts"),
    ("topics", "Topics"),
)


def render_wiki_index(entries_by_section: dict[str, list[IndexEntry]]) -> str:
    r"""Render state/wiki/index.md as section-grouped catalog
    (chainlink #31 #38). Each section lists pages from its subdir
    in lexicographic order; per-page format is the wiki-style
    ``[[link]] — \`<rel>\` — <desc>`` shape.

    Sections with no pages are omitted from output (no empty
    ``## Concepts`` headers cluttering the file when a fresh agent
    has no concept pages yet)."""
    header = (
        "<!-- desc: catalog of wiki pages — directory placement implies type -->\n"
        "# Wiki Index\n\n"
        "Catalog of wiki pages. Directory placement is the source of truth "
        "for type (`entities/`, `concepts/`, `topics/`); this file groups "
        "them for quick browse. Auto-regenerated end-of-turn from each "
        "page's `<!-- desc: -->` first-line comment — hand-edits are "
        "overwritten.\n"
    )
    sections_rendered: list[str] = []
    for subdir, label in _WIKI_SECTIONS:
        section_entries = entries_by_section.get(subdir, [])
        if not section_entries:
            continue
        lines = [f"\n## {label}\n"]
        for e in section_entries:
            # rel_path is wiki-relative, e.g. "concepts/foo.md"
            stem = Path(e.rel_path).stem
            prefix = "[auto] " if e.is_auto else ""
            body = e.description or "(no description)"
            lines.append(f"- [[{stem}]] — `{e.rel_path}` — {prefix}{body}")
        sections_rendered.append("\n".join(lines) + "\n")

    if not sections_rendered:
        return header + "\n(no pages yet)\n"
    return header + "".join(sections_rendered)


def render_state_index(entries: list[IndexEntry]) -> str:
    """Render the state/INDEX.md body."""
    header = (
        "# State Index\n\n"
        "Verbatim bulk content. Read directly with `read_file` if you know "
        "the path; use `file_search` to find by topic.\n\n"
    )
    if not entries:
        return header + "(none)\n"
    lines: list[str] = []
    for e in entries:
        prefix = "[auto] " if e.is_auto else ""
        body = e.description or "(no description)"
        lines.append(f"- {e.rel_path} — {prefix}{body}")
    return header + "\n".join(lines) + "\n"


def build_memory_index(home: Path) -> str:
    memory_root = home / "memory"
    # Core files ARE included in the memory index now (so the agent
    # knows where to edit them). They're still skipped by ``file_search``
    # because they're already inlined in the system prompt.
    files = _walk_tree(memory_root, exclude_names={"INDEX.md"})
    # The missing-index fallback also feeds descriptions into the prompt.
    files = [path for path in files if _prompt_file_is_trusted(home, path)]
    entries = _build_entries(memory_root, files)
    return render_memory_index(entries)


def build_wiki_index(home: Path) -> str:
    """Render state/wiki/index.md (chainlink #31 #38). Walks each
    section subdir under state/wiki/ and groups pages by section.
    Skips meta files at the wiki root (AGENTS.md, index.md, log.md)
    — those are documentation about the wiki, not catalog entries."""
    wiki_root = home / "state" / "wiki"
    by_section: dict[str, list[IndexEntry]] = {}
    for subdir, _label in _WIKI_SECTIONS:
        section_root = wiki_root / subdir
        files = _walk_tree(section_root, exclude_names={"INDEX.md", "index.md"})
        # Build entries with section-relative rel_path (e.g.
        # "concepts/foo.md"), so the rendered link is wiki-relative
        # rather than section-relative.
        entries: list[IndexEntry] = []
        for path in files:
            if not live_loader_path_allowed(path, home):
                continue
            try:
                text = read_text_lossy(path)
            except OSError:
                continue
            desc, is_auto = describe_file(text)
            rel = f"{subdir}/{path.relative_to(section_root).as_posix()}"
            entries.append(IndexEntry(
                rel_path=rel, description=desc, is_auto=is_auto, is_core=False,
            ))
        if entries:
            by_section[subdir] = entries
    return render_wiki_index(by_section)


def build_state_index(home: Path) -> str:
    """Render state/INDEX.md. Mirrors search.py's exclusion rules so the
    listed files match what file_search can actually find — listing a
    file in INDEX.md while the indexer skips it is a misleading promise
    to the agent."""
    state_root = home / "state"
    deployment_entries = (
        deployment_index_skip_entries(home)
        if live_loader_path_allowed(home / ".mimir" / "index-skip.txt", home)
        else ()
    )
    files = _walk_tree(state_root, exclude_names={"INDEX.md"})
    files = [
        p for p in files
        if (rel := f"state/{p.relative_to(state_root).as_posix()}")
        and not is_index_skipped(rel, home, deployment_entries)
    ]
    entries = _build_entries(state_root, files)
    return render_state_index(entries)


class IndexGenerator:
    """End-of-turn debounced rebuilder. Call ``mark_dirty()`` from any write
    path; call ``flush()`` from the agent loop after a turn completes.

    ``skills_root`` is the directory containing one sub-directory per skill,
    each with a ``SKILL.md`` file.  When ``None`` (default) the bundled
    ``mimir/skills/`` directory is used (via ``skill_catalog.DEFAULT_SKILLS_ROOT``).
    The memory flush path regenerates ``memory/skills-catalog.md`` if its
    content drifts from a fresh generation — so any SKILL.md edit is picked
    up at the next memory rebuild rather than only when the operator manually
    runs ``mimir skills catalog`` (chainlink #109).
    """

    def __init__(self, home: Path, skills_root: Path | None = None) -> None:
        self._home = home
        self._skills_root = skills_root  # None → defer to DEFAULT_SKILLS_ROOT
        self._dirty_memory = False
        self._dirty_state = False
        self._dirty_wiki = False
        self._lock = asyncio.Lock()

    def mark_dirty(self, scope: str = "all") -> None:
        if scope in ("memory", "all"):
            self._dirty_memory = True
        if scope in ("state", "all"):
            self._dirty_state = True
        if scope in ("wiki", "all"):
            self._dirty_wiki = True

    async def flush(self) -> None:
        """Write any indexes marked dirty. Returns immediately if nothing dirty."""
        async with self._lock:
            if self._dirty_memory:
                await asyncio.to_thread(self._write_memory)
                self._dirty_memory = False
            if self._dirty_state:
                await asyncio.to_thread(self._write_state)
                self._dirty_state = False
            if self._dirty_wiki:
                await asyncio.to_thread(self._write_wiki)
                self._dirty_wiki = False

    def _write_memory(self) -> None:
        path = self._home / "memory" / "INDEX.md"
        body = build_memory_index(self._home)
        self._write_generated_file(path, body)
        # Regenerate skills-catalog.md if drift detected (chainlink #109).
        # A diff check prevents unnecessary writes when nothing changed.
        self._refresh_skills_catalog()

    def _refresh_skills_catalog(self) -> None:
        """Write ``memory/skills-catalog.md`` if it differs from a fresh
        generation.  Silent on errors — catalog drift is recoverable; a
        write failure here must not crash the index flush."""
        catalog_path = self._home / "memory" / "skills-catalog.md"
        if not live_loader_path_allowed(catalog_path, self._home) or not catalog_path.parent.is_dir():
            return
        from .skill_catalog import generate as _gen_catalog  # local import: keeps cli callers thin
        try:
            fresh = _gen_catalog(self._skills_root)
        except Exception:  # noqa: BLE001 — defensive; catalog regen is best-effort
            log.warning("skills-catalog.md regeneration failed", exc_info=True)
            return
        existing: str = ""
        if catalog_path.is_file():
            try:
                existing = read_text_lossy(catalog_path)
            except OSError:
                pass  # treat missing/unreadable as empty → always write
        if fresh == existing:
            return  # already current; skip the write
        try:
            self._write_generated_file(catalog_path, fresh)
        except (OSError, ValueError):
            log.warning("failed to write skills-catalog.md", exc_info=True)

    def _write_state(self) -> None:
        path = self._home / "state" / "INDEX.md"
        body = build_state_index(self._home)
        self._write_generated_file(path, body)

    def _write_wiki(self) -> None:
        # Lowercase index.md (not INDEX.md) — the wiki convention pre-dates
        # the auto-regen and the existing hand-curated file uses lowercase.
        # Keeping the filename matches the wiki/AGENTS.md doc + every page's
        # link reference.
        path = self._home / "state" / "wiki" / "index.md"
        body = build_wiki_index(self._home)
        self._write_generated_file(path, body)

    def _write_generated_file(self, path: Path, body: str) -> None:
        from .access_control import publish_framework_files

        content = body.encode("utf-8")

        def publish() -> None:
            path.parent.mkdir(parents=True, exist_ok=True)
            _sweep_orphaned_tmps(path)
            tmp = _unique_tmp(path)
            with tmp.open("xb") as stream:
                stream.write(content)
            tmp.replace(path)

        publish_framework_files(self._home, {path: content}, publish)

    def read_memory_index(self) -> str:
        """Return the system prompt's index, limited in size.

        The source is the file if it is trusted and has a usable entry, else a
        new index from the trusted memory files.
        """
        memory_root = self._home / "memory"
        path = memory_root / "INDEX.md"
        body = ""
        if (
            live_loader_path_allowed(path, self._home)
            and path.is_file()
            and _prompt_file_is_trusted(self._home, path)
        ):
            try:
                body = read_text_lossy(path)
            except OSError:
                pass
        text, _, usable = limit_memory_index(body, memory_root)
        if not usable:
            text = limit_memory_index(build_memory_index(self._home), memory_root)[0]
        return text
