"""Selected plugins' installable package skills; no provider module imports."""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from .defaults import plugin_default_files, safe_destination
from .discovery import PluginCandidate, discover_plugins, enabled_plugins


@dataclass(frozen=True)
class PluginSkill:
    candidate: PluginCandidate
    name: str
    forge: str | None
    default: bool

    @property
    def label(self) -> str:
        return f"{self.candidate.name}:{self.name}"

    @property
    def dirname(self) -> str:
        return f"{self.candidate.name}-{self.name}"


_unreadable_reported: set[str] = set()
_unreadable_report_lock = threading.Lock()


def _report_unreadable(skill: PluginSkill) -> None:
    from mimir.event_logger import log_event_sync

    with _unreadable_report_lock:
        if skill.label in _unreadable_reported:
            return
        try:
            # No file names, exception messages or home bytes in diagnostics.
            log_event_sync("plugin_skill_inventory_unreadable", skill=skill.label)
        except RuntimeError:
            # CLI/direct callers need not initialise the server's event logger.
            # Leave it eligible for a later call after logger initialisation.
            return
        _unreadable_reported.add(skill.label)


def selected_skills() -> list[PluginSkill]:
    return skills_for_candidates(enabled_plugins())


def skills_for_candidates(candidates) -> list[PluginSkill]:
    result = []
    for candidate in candidates:
        manifest = candidate.manifest
        if manifest is None:
            continue
        for path in manifest.defaults.get("skills", ()):
            result.append(PluginSkill(candidate, Path(path).name, None, True))
        for path, forge in manifest.optional_skills:
            result.append(PluginSkill(candidate, Path(path).name, forge, False))
    return result


def skill_files(skill: PluginSkill) -> dict[Path, str]:
    return plugin_default_files(skill.candidate, skill=skill.name)


def skill_inventory(skill: PluginSkill) -> dict[str, str]:
    """Current package's complete relative-path/sha256 inventory."""
    prefix = Path("skills") / skill.dirname
    return {rel.relative_to(prefix).as_posix(): hashlib.sha256(text.encode("utf-8")).hexdigest()
            for rel, text in skill_files(skill).items()}


_RELEASE_LEDGER = "skill_releases.json"
_RELEASE_DIRECTORY = "skill_releases"
_SHA256 = re.compile(r"[0-9a-f]{64}")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate key")
    return result


def _read_release_file(defaults: Path, relative: Path) -> dict:
    try:
        path = safe_destination(defaults, relative)
        if not path.is_file():
            raise ValueError("expected a regular file")
        data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
    except ValueError as exc:
        raise ValueError(f"{defaults / relative}: invalid release inventory: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"{path}: invalid release inventory: expected a JSON object")
    return data


def _validate_release(path: Path, name: str, release: object) -> None:
    if not name.strip() or not isinstance(release, dict) or not release:
        raise ValueError(f"{path}: invalid release inventory for {name!r}")
    for skill, files in release.items():
        if not skill.strip() or not isinstance(files, dict) or not files:
            raise ValueError(f"{path}: invalid release inventory for {name!r}, skill {skill!r}")
        for relative, digest in files.items():
            if (not isinstance(digest, str) or not _SHA256.fullmatch(digest) or "\\" in relative
                    or any(part in {"", ".", ".."} for part in relative.split("/"))):
                raise ValueError(f"{path}: invalid release inventory for {name!r}, path {relative!r}")


def read_skill_releases(
    legacy: Path | None, fragments: Iterable[Path],
) -> dict[str, dict[str, dict[str, str]]]:
    """Read the aggregate ledger and standalone releases named by their file stems.

    Each ``skill_releases/<name>.json`` contains the same skill-to-inventory
    mapping as one entry in ``skill_releases.json``.
    """
    releases = {}
    if legacy is not None:
        releases = _read_release_file(legacy.parent, Path(legacy.name))
        for name, release in releases.items():
            _validate_release(legacy, name, release)
    for path in sorted(fragments):
        name = path.name.removesuffix(".json")
        if name in releases:
            raise ValueError(f"{path}: duplicate skill release {name!r}")
        release = _read_release_file(path.parent.parent, Path(path.parent.name, path.name))
        _validate_release(path, name, release)
        releases[name] = release
    return releases


def previous_skill_inventories(skill: PluginSkill) -> dict[str, dict[str, str]]:
    """Read recorded release inventories, including the current packaged release.

    Kept under the original API name for callers; skill_state checks the current
    inventory first, so only a different recorded inventory enables an upgrade.
    """
    dist = skill.candidate.entry_point.dist
    if dist is None or (files := dist.files) is None:
        return {}
    legacy = []
    fragments = []
    for item in files:
        if item.parts[-2:] == ("defaults", _RELEASE_LEDGER):
            legacy.append(Path(dist.locate_file(item)))
        elif item.parts[-3:-1] == ("defaults", _RELEASE_DIRECTORY) and item.name.endswith(".json"):
            fragments.append(Path(dist.locate_file(item)))
    if len(legacy) > 1:
        raise ValueError(f"{skill.label}: ambiguous release inventory")
    releases = read_skill_releases(legacy[0] if legacy else None, fragments)
    return {name: release[skill.name] for name, release in releases.items()
            if skill.name in release}


def skill_state(home: Path, skill: PluginSkill) -> str:
    """Match the whole installed tree against the inventoried package files."""
    try:
        try:
            root = safe_destination(home, Path("skills") / skill.dirname)
        except ValueError:
            return "modified"
        try:
            root_mode = root.stat().st_mode
        except FileNotFoundError:
            return "not installed"
        if not stat.S_ISDIR(root_mode):
            return "modified"
        expected = skill_inventory(skill)
        actual: dict[str, str] = {}

        def walk_error(error: OSError) -> None:
            raise error

        # Path.rglob may suppress scandir errors. Never accept a partial tree.
        for directory, dirs, files in os.walk(root, onerror=walk_error, followlinks=False):
            base = Path(directory)
            for name in (*dirs, *files):
                if (base / name).is_symlink():
                    return "modified"
            # Match packaged cache exclusions. Seeded pollers currently execute
            # their script as __main__ without sibling imports; revisit this trust
            # assumption before adding imports that can load unchecked cache pycs.
            dirs[:] = [name for name in dirs if name not in {"__pycache__", ".pytest_cache"}]
            for name in files:
                path = base / name
                if not stat.S_ISREG(path.lstat().st_mode):
                    return "modified"
                actual[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual == expected:
            return "installed"
        return ("upgrade available" if any(actual == previous for previous in previous_skill_inventories(skill).values())
                else "modified")
    except OSError:
        _report_unreadable(skill)
        return "modified"


def pending_skill_upgrades(home: Path, selected: list[PluginSkill] | None = None) -> list[PluginSkill]:
    return [skill for skill in (selected if selected is not None else selected_skills())
            if skill_state(home, skill) == "upgrade available"]


def upgrade_command(skill: PluginSkill) -> str:
    return f"mimir skills install {skill.label} --restore"


async def notify_skill_upgrades(home: Path, candidates, operator_channel: str, send) -> None:
    """Emit one content-free event and one operator alert per skill/release."""
    from mimir.event_logger import log_event

    for skill in pending_skill_upgrades(home, skills_for_candidates(candidates)):
        version = str(skill.candidate.manifest.defaults.get("version", skill.candidate.manifest.version))
        inventory = skill_inventory(skill)
        target = hashlib.sha256(json.dumps(inventory, sort_keys=True,
                                           separators=(",", ":")).encode("utf-8")).hexdigest()
        release = next((key for key, recorded in previous_skill_inventories(skill).items()
                        if recorded == inventory), f"sha256:{target}")
        marker = Path(".mimir/plugin-skill-upgrades") / skill.dirname / target
        for kind in ("event", "alert"):
            if kind == "alert" and not operator_channel:
                continue
            path = safe_destination(home, marker / kind)
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "w"):
                    pass
            except FileExistsError:
                continue
            try:
                if kind == "event":
                    await log_event("plugin_skill_upgrade_available", skill=skill.label,
                                    version=version, target_release=release)
                else:
                    await send(operator_channel, f"Plugin skill upgrade available: {skill.label}. "
                               f"Run `{upgrade_command(skill)}` to apply it (backup kept).", final=True)
            except Exception:
                path.unlink(missing_ok=True)
                raise


def resolve_skill(name: str, core_names: set[str]) -> PluginSkill | None:
    from mimir.skill_install import _validate_skill_name

    if ":" in name:
        owner, _, local = name.partition(":")
        _validate_skill_name(owner)
        _validate_skill_name(local)
    else:
        _validate_skill_name(name)
        owner, local = None, name
    matches = [s for s in selected_skills() if s.name == local and (owner is None or s.candidate.name == owner)]
    if (owner is None and local in core_names and matches) or len(matches) > 1:
        raise ValueError(f"ambiguous skill {name!r}; use <plugin>:<skill>")
    if matches:
        return matches[0]
    if owner is not None or local not in core_names:
        unavailable = [c.name for c in discover_plugins(enable="") if c.manifest and
                       (owner is None or c.name == owner) and
                       local in {Path(p).name for p in (*c.manifest.defaults.get("skills", ()),
                                                       *(p for p, _ in c.manifest.optional_skills))}]
        if unavailable:
            raise ValueError(f"skill {name!r} belongs to an unselected plugin ({', '.join(unavailable)}); "
                             "select it with MIMIR_PLUGINS")
        if owner is None:
            return None  # core installer supplies its usual missing-source diagnostic
        raise ValueError(f"plugin skill {name!r} unavailable; check MIMIR_PLUGINS and `mimir skills list-optional`")
    return None


def install_skill(home: Path, skill: PluginSkill, *, restore: bool = False) -> tuple[Path, Path | None]:
    """Install an inventoried skill; on restore preserve the old tree first."""
    root = safe_destination(home, Path("skills"))
    dest_rel = Path("skills") / skill.dirname
    dest = safe_destination(home, dest_rel)
    if dest.exists() and not restore:
        raise FileExistsError(f"{dest} already exists ({skill_state(home, skill)}); "
                              "use --restore to back up and replace it")
    if dest.is_symlink():
        raise ValueError(f"symlink in plugin skill destination: {dest}")
    if restore and not dest.exists():
        raise ValueError(f"{dest} is not installed; omit --restore")
    files = skill_files(skill)
    for rel in files:
        safe_destination(home, rel)
    root.mkdir(parents=True, exist_ok=True)
    safe_destination(home, dest_rel)
    stage = Path(tempfile.mkdtemp(prefix=f".{skill.dirname}-", dir=root))
    backup = None
    try:
        for rel, text in files.items():
            target = safe_destination(stage, rel.relative_to(dest_rel))
            target.parent.mkdir(parents=True, exist_ok=True)
            with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644),
                           "w", encoding="utf-8") as stream:
                stream.write(text)
        # Publish with the seeder's normal directory permissions, not mkdtemp's 0700.
        # Do not write seed-plugin-defaults: only the seeder owns scheduler state.
        stage.chmod(0o755)
        safe_destination(home, dest_rel)
        if restore:
            stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            backup_rel = Path(".mimir/plugin-skill-backups") / f"{skill.dirname}-{stamp}"
            backup = safe_destination(home, backup_rel)
            backup.parent.mkdir(parents=True, exist_ok=True)
            safe_destination(home, backup_rel)
            if backup.exists():
                raise FileExistsError(f"backup already exists: {backup}")
            dest.rename(backup)
        try:
            stage.rename(dest)
        except BaseException:
            if backup is not None:
                backup.rename(dest)
            raise
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return dest, backup


def log_optional_hint(home: Path, candidates, logger) -> None:
    """One boot hint for missing optionals, using the frozen selection only."""
    missing = uninstalled_optional(home, [
        PluginSkill(candidate, Path(path).name, forge, False)
        for candidate in candidates
        for path, forge in (candidate.manifest.optional_skills if candidate.manifest else ())
    ])
    if missing:
        logger.info("optional plugin skills available: %s; install with `mimir skills install <plugin>:<skill>` "
                    "or `mimir skills install --forge <name>`",
                    ", ".join(skill.label for skill in missing))
    for skill in pending_skill_upgrades(home, skills_for_candidates(candidates)):
        logger.info("plugin skill upgrade available: %s; run `%s`", skill.label, upgrade_command(skill))


def uninstalled_optional(home: Path, selected: list[PluginSkill] | None = None) -> list[PluginSkill]:
    return [skill for skill in (selected if selected is not None else selected_skills())
            if not skill.default and skill_state(home, skill) == "not installed"]
