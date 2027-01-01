"""Bundled + operator skills location (SPEC §8.4).

**Architecture (post-2026-05-22, restoring open-strix-base's pattern):**

Skills live in two locations under ``<home>/``:

* ``<home>/skills/<name>/`` — **operator-installed and customized skills**.
  Operator-writable; tracked in deployment git (via the deployment's
  ``.gitignore`` allowlist). New skills land here via
  ``mimir skills install``; operator can edit freely.

* ``<home>/.mimir_builtin_skills/<name>/`` — **bundled skills, read-only**.
  Refreshed from ``mimir/skills/<name>/`` (in the mimir package) on every
  startup; skills that the package no longer contains are removed.
  Gitignored. The operator never edits these directly; to
  override a bundled skill, install a same-named skill in
  ``<home>/skills/`` (operator location wins on name collision per the
  framework's last-source-wins rule).

The dual-location split mirrors open-strix-base's pattern. Both paths
get passed to deepagents' ``SkillsMiddleware`` via the ``skills=`` kwarg
on ``create_deep_agent``; the framework discovers SKILL.md files in
both, with operator-location entries shadowing bundle entries when
names collide.

**Migration**: existing deployments with skills under
``<home>/.claude/skills/`` get their content moved to ``<home>/skills/``
on first run via :func:`migrate_legacy_skills_dir`. Idempotent (no-op
after the first run, since the source dir is gone). After migration the
legacy path is dead data the operator can delete.

The bundled refresh is **unconditional** (overwrites every startup) so
the read-only bundle always matches the mimir source. This differs from
the legacy ``seed_skills`` semantics which only-copied-if-missing —
operator customizations of bundled skills are no longer supported in
place. Customize by installing under ``<home>/skills/<name>/`` instead;
the framework's name-collision shadowing makes that the operator's
override.

**Poller workflows** live alongside skills under ``<home>/skills/``
with a ``pollers.json`` manifest as the polling-infra marker. They
appear in the discoverable catalog like any other skill (matches
open-strix-base's pattern — the catalog describes what each poller
does, while the poller infrastructure runs them on cron via the
manifest). The catalog reader and the poller scheduler are
independent of each other.
"""

from __future__ import annotations

import ctypes
import logging
import os
import shutil
import stat
import sys
from pathlib import Path, PurePath

from ._rmtree import rmtree_missing_ok

log = logging.getLogger(__name__)


def reject_escaping_symlinks(src: Path) -> None:
    """Raise ``ValueError`` if any symlink under ``src`` resolves outside
    ``src`` (#500).

    Skill copy uses ``copytree(symlinks=True)`` to preserve links rather than
    dereference their contents at copy time, but a later skills-catalog read
    would still follow an escaping link (e.g. a bundle smuggling ``leak.txt ->
    /etc/passwd`` or ``-> <home>/.env``), pulling host-file contents into the
    model prompt. Reject such a bundle outright before copying. Links that stay
    within the bundle are allowed."""
    src_resolved = src.resolve()
    for dirpath, dirnames, filenames in os.walk(src, followlinks=False):
        for entry in (*dirnames, *filenames):
            path = Path(dirpath) / entry
            if not path.is_symlink():
                continue
            target = path.resolve()
            if not target.is_relative_to(src_resolved):
                raise ValueError(
                    f"skill bundle {src.name!r} contains a symlink escaping the "
                    f"bundle ({path} -> {target}); refusing install"
                )

#: Directory under the agent's home where bundled skills get refreshed
#: every startup. Read-only by convention; gitignored in deployments.
BUILTIN_SKILLS_DIR_NAME = ".mimir_builtin_skills"

#: Directory under the agent's home where operator-installed and
#: customized skills live. Tracked in deployment git (allowlisted).
SKILLS_DIR_NAME = "skills"

#: Legacy location from when skills lived under ``.claude/skills/``.
#: Read-only for migration; never written to in new code.
_LEGACY_SKILLS_DIR_NAME = ".claude/skills"

_BUNDLED_ROOT = Path(__file__).parent / "skills"

_AT_FDCWD = -100
_RENAME_EXCHANGE = 2
_RENAME_SWAP = 0x00000002


def _atomic_exchange_directories(staged: Path, destination: Path) -> None:
    """Atomically exchange two existing directories on Linux or Darwin."""
    libc = ctypes.CDLL(None, use_errno=True)
    staged_bytes = os.fsencode(staged)
    destination_bytes = os.fsencode(destination)
    if sys.platform.startswith("linux"):
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is None:
            raise OSError("renameat2(RENAME_EXCHANGE) is unavailable on Linux")
        renameat2.argtypes = (
            ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p,
            ctypes.c_uint,
        )
        renameat2.restype = ctypes.c_int
        result = renameat2(
            _AT_FDCWD, staged_bytes,
            _AT_FDCWD, destination_bytes,
            _RENAME_EXCHANGE,
        )
    elif sys.platform == "darwin":
        renamex_np = getattr(libc, "renamex_np", None)
        if renamex_np is None:
            raise OSError("renamex_np(RENAME_SWAP) is unavailable on Darwin")
        renamex_np.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
        renamex_np.restype = ctypes.c_int
        result = renamex_np(staged_bytes, destination_bytes, _RENAME_SWAP)
    else:
        raise OSError(
            f"atomic directory exchange is unsupported on {sys.platform}"
        )
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), destination)


#: Default ``scheduler.yaml`` shipped with mimir. Seeded to the
#: deployment home on first setup so a fresh install has working
#: heartbeat + reflect entries out of the gate. Operators edit /
#: remove entries as their deployment evolves; subsequent runs
#: don't overwrite — :func:`seed_scheduler` only writes when the
#: target file is missing.
_BUNDLED_SCHEDULER = Path(__file__).parent / "scheduler_template.yaml"


def seed_scheduler(home: Path) -> str:
    """Seed ``<home>/scheduler.yaml`` from the bundled template if it
    doesn't already exist. Returns the status: ``"created"`` when
    seeded, ``"present"`` when the target was left alone, ``"skipped"``
    on copy failure or missing template.

    Operator customizations to ``<home>/scheduler.yaml`` are preserved
    across re-runs (the function only writes when target is absent).
    """
    target = home / "scheduler.yaml"
    if target.exists():
        return "present"
    if not _BUNDLED_SCHEDULER.is_file():
        log.warning("seed_scheduler: bundled template missing at %s", _BUNDLED_SCHEDULER)
        return "skipped"
    try:
        shutil.copy2(_BUNDLED_SCHEDULER, target)
        log.info("seeded default scheduler.yaml at %s", target)
        return "created"
    except OSError as exc:
        log.warning("seed_scheduler: copy failed: %s", exc)
        return "skipped"


def home_skills_dir(home: Path) -> Path:
    """The operator-writable skills directory: ``<home>/skills``."""
    return home / SKILLS_DIR_NAME


def home_builtin_skills_dir(home: Path) -> Path:
    """The read-only bundled skills directory:
    ``<home>/.mimir_builtin_skills``. Refreshed from the package on
    every startup."""
    return home / BUILTIN_SKILLS_DIR_NAME


def is_builtin_skill_staging(path: PurePath) -> bool:
    """Whether a host or backend path is inside a built-in staging tree."""
    return any(
        parent.name == BUILTIN_SKILLS_DIR_NAME
        and path.relative_to(parent).parts[0].endswith(".tmp")
        for parent in path.parents
    )


def _remove_skill_tree(path: Path) -> None:
    """Make a staging tree owner-writable and remove it, without following links."""
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return

    def make_writable(entry: Path) -> None:
        mode = entry.lstat().st_mode
        if stat.S_ISLNK(mode):
            return
        bits = stat.S_IRWXU if stat.S_ISDIR(mode) else stat.S_IWUSR
        entry.chmod(stat.S_IMODE(mode) | bits, follow_symlinks=False)

    make_writable(path)
    if not stat.S_ISDIR(mode):
        path.unlink()
        return

    def fail(exc: OSError) -> None:
        raise exc

    # Top-down: restore traversal permissions before descending into children.
    for root, dirs, files in os.walk(path, followlinks=False, onerror=fail):
        for name in (*dirs, *files):
            make_writable(Path(root) / name)
    shutil.rmtree(path)


def _bundled_skill_inventory() -> tuple[list[str], bool]:
    """List the skill folders that ship with the package.

    The flag says whether every entry could be read. Without it, a skill missing
    from the list may still be bundled, so it is no reason to remove a copy.
    """
    names: list[str] = []
    complete = True
    try:
        entries = sorted(_BUNDLED_ROOT.iterdir())
    except OSError as exc:
        log.warning("could not list bundled skills at %s: %s", _BUNDLED_ROOT, exc)
        return [], False
    for entry in entries:
        try:
            if not stat.S_ISDIR(entry.stat().st_mode):
                continue
            marker = entry / "SKILL.md"
            try:
                marker.lstat()
            except FileNotFoundError:
                continue
            # A link without a target raises: that skill is damaged, not gone.
            if stat.S_ISREG(marker.stat().st_mode):
                names.append(entry.name)
        except OSError as exc:
            log.warning("could not read bundled skill %s: %s", entry, exc)
            complete = False
    return names, complete


def _bundled_skill_names() -> list[str]:
    """List the readable skill folders that ship with the package."""
    return _bundled_skill_inventory()[0]


def _remove_obsolete_builtin_skills(root: Path, bundled_names: list[str]) -> None:
    """Remove skill folders that the package no longer bundles."""
    # A case-insensitive filesystem can list a current skill in another case.
    current = {name.casefold() for name in bundled_names}
    try:
        # Bind inspection and removal to the directory itself, even if the
        # pathname has been redirected since refresh prepared it.
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        root_fd = os.open(root, flags)
        try:
            for name in sorted(os.listdir(root_fd)):
                if name.casefold() in current or is_builtin_skill_staging(root / name):
                    continue
                try:
                    # Refresh only creates real folders with a SKILL.md. Leave
                    # links and everything else alone.
                    if not stat.S_ISDIR(os.stat(name, dir_fd=root_fd, follow_symlinks=False).st_mode):
                        continue
                    skill_fd = os.open(name, flags, dir_fd=root_fd)
                    try:
                        marker = os.stat("SKILL.md", dir_fd=skill_fd, follow_symlinks=False)
                    finally:
                        os.close(skill_fd)
                    if stat.S_ISDIR(marker.st_mode):
                        continue
                    # No reader looks into a staging tree, so an interrupted or
                    # failed removal never leaves part of the skill in use. What
                    # it leaves behind only takes disk space.
                    retired = f"{name}.tmp"
                    rmtree_missing_ok(retired, dir_fd=root_fd, make_writable=True)
                    os.rename(name, retired, src_dir_fd=root_fd, dst_dir_fd=root_fd)
                    rmtree_missing_ok(retired, dir_fd=root_fd, make_writable=True)
                    log.info("removed obsolete bundled skill %s", name)
                except FileNotFoundError:
                    # Not a skill folder, or another refresh removed it.
                    continue
                except (OSError, NotImplementedError) as exc:
                    log.warning("could not remove obsolete bundled skill %s: %s", name, exc)
        finally:
            os.close(root_fd)
    except (OSError, NotImplementedError) as exc:
        log.warning("could not scan built-in skills for removal at %s: %s", root, exc)


def installed_skill_names(home: Path) -> list[str]:
    """Enumerate every skill currently available in the home —
    operator-installed (under ``<home>/skills/``) plus bundled (under
    ``<home>/.mimir_builtin_skills/``). Operator entries shadow bundled
    entries when names collide, so the returned set is the deduped
    union.

    Returns the bundled set alone when neither directory exists yet
    (fresh-install home before first ``refresh_builtin_skills`` runs).
    """
    names: set[str] = set()
    for d in (home_skills_dir(home), home_builtin_skills_dir(home)):
        if not d.is_dir():
            continue
        for entry in d.iterdir():
            if is_builtin_skill_staging(entry):
                continue
            if entry.is_dir() and (entry / "SKILL.md").is_file():
                names.add(entry.name)
    if not names:
        return sorted(_bundled_skill_names())
    return sorted(names)


def migrate_legacy_skills_dir(home: Path) -> dict[str, str]:
    """One-shot migration: move ``<home>/.claude/skills/<name>/`` →
    ``<home>/skills/<name>/`` for any skill at the old path that isn't
    already at the new operator location.

    Idempotent — running again after the move is a no-op (the source is
    gone or empty). Returns a ``{name: status}`` map for telemetry.
    Statuses: ``"moved"``, ``"new_path_exists"`` (legacy entry left
    alone because the operator location already has this skill),
    ``"skipped"`` (move failed).

    Called from setup BEFORE :func:`refresh_builtin_skills` so the
    operator's customizations land at their canonical location before
    the bundled refresh touches the builtin directory.
    """
    legacy = home / _LEGACY_SKILLS_DIR_NAME
    target_root = home_skills_dir(home)
    if not legacy.is_dir():
        return {}
    target_root.mkdir(parents=True, exist_ok=True)
    out: dict[str, str] = {}
    for entry in legacy.iterdir():
        if not entry.is_dir():
            continue
        name = entry.name
        dst = target_root / name
        if dst.exists():
            out[name] = "new_path_exists"
            continue
        try:
            shutil.move(str(entry), str(dst))
            out[name] = "moved"
            log.info(
                "migrated skill %s from .claude/skills/ to skills/", name,
            )
        except OSError as exc:
            log.warning(
                "migrate_legacy_skills_dir: failed to move %s: %s", name, exc,
            )
            out[name] = "skipped"
    return out


def refresh_builtin_skills(home: Path) -> dict[str, str]:
    """Sync bundled skills from ``mimir/skills/`` (the package) to
    ``<home>/.mimir_builtin_skills/`` (the operator's home, read-only
    by convention).

    Unlike the legacy ``seed_skills``, this **always overwrites** — the
    bundle is the source of truth, never operator-edited in place.
    If the whole bundle could be read and refreshed, skills that it no longer
    contains are removed from the built-in directory.
    Operators who want to customize a bundled skill install a
    same-named skill under ``<home>/skills/<name>/``; the framework's
    last-source-wins shadowing picks up the operator copy.

    Returns ``{name: status}`` where status is ``"refreshed"`` or
    ``"skipped"`` (refresh failed). Per-skill copy is atomic: each lands
    in a sibling ``<name>.tmp`` directory then renames into place.
    """
    bundled_names, complete = _bundled_skill_inventory()
    if not bundled_names:
        return {}

    target_root = home_builtin_skills_dir(home)
    try:
        target_root.mkdir(parents=True, exist_ok=True)
        if not stat.S_ISDIR(target_root.lstat().st_mode):
            raise OSError("built-in skills root is not a real directory")
    except OSError as exc:
        log.warning("could not prepare built-in skills root at %s: %s", target_root, exc)
        return {}
    from .access_control import publish_framework_files

    out: dict[str, str] = {}
    for name in bundled_names:
        src = _BUNDLED_ROOT / name
        dst = target_root / name
        tmp = target_root / f"{name}.tmp"

        try:
            # Also recover read-only old trees left by an earlier exchange.
            _remove_skill_tree(tmp)
            # Defense-in-depth (#500): bundled skills are trusted, but reject
            # any escaping symlink and preserve safe links instead of
            # dereferencing their contents.
            reject_escaping_symlinks(src)
            shutil.copytree(src, tmp, symlinks=True)
            files = {
                dst / source.relative_to(src): source.read_bytes()
                for source in src.rglob("*") if source.is_file()
            }

            def publish() -> None:
                # Exchange keeps dst present throughout an update. Afterward
                # tmp names the old tree, including removed package assets.
                if dst.exists():
                    _atomic_exchange_directories(tmp, dst)
                    _remove_skill_tree(tmp)
                else:
                    tmp.rename(dst)

            publish_framework_files(home, files, publish)
            out[name] = "refreshed"
        except (OSError, ValueError, NotImplementedError) as exc:
            log.warning(
                "refresh_builtin_skills: failed to refresh %s: %s: %s",
                name, type(exc).__name__, exc,
            )
            try:
                _remove_skill_tree(tmp)
            except (OSError, NotImplementedError) as cleanup_exc:
                log.warning(
                    "refresh_builtin_skills: failed to remove staging tree for %s: %s: %s",
                    name, type(cleanup_exc).__name__, cleanup_exc,
                )
            out[name] = "skipped"
    skipped = sorted(name for name, status in out.items() if status == "skipped")
    if skipped:
        log.warning("refresh_builtin_skills: skipped built-in skills: %s", ", ".join(skipped))
    if complete and not skipped:
        _remove_obsolete_builtin_skills(target_root, bundled_names)
    else:
        log.warning("refresh_builtin_skills: kept obsolete built-in skills until the whole bundle can be refreshed")
    return out


# Backward-compatibility alias for the legacy seed_skills name. New
# code should use refresh_builtin_skills directly; this alias exists
# so the migration PR can land without breaking external imports
# (e.g. test harnesses, ad-hoc scripts).
def seed_skills(home: Path) -> dict[str, str]:
    """Deprecated alias — calls :func:`refresh_builtin_skills`."""
    return refresh_builtin_skills(home)
