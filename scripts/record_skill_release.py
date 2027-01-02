"""Record a Cultivate skill's current checkout inventory as a release fragment."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import subprocess
import tempfile
import tomllib
from pathlib import Path

from mimir.plugins.defaults import safe_destination
from mimir.plugins.skills import read_skill_releases


REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGIN_ROOT = REPO_ROOT / "plugins/cultivate"
CACHES = {"__pycache__", ".pytest_cache"}


def source_skill_directories(plugin_root: Path) -> dict[str, Path]:
    manifest = tomllib.loads((plugin_root / "mimir-plugin.toml").read_text(encoding="utf-8"))
    paths = (*manifest["defaults"]["skills"], *(entry["path"] for entry in manifest["optional"]["skills"]))
    return {Path(path).name: plugin_root / "mimir_cultivate" / path for path in paths}


def source_skill_inventory(tree: Path) -> dict[str, str]:
    """Use the checkout, with the same text hashing and cache exclusions as the package."""
    safe_destination(tree.parent, Path(tree.name))
    inventory = {}

    def scan_failed(error: OSError) -> None:
        raise error

    # Path.rglob may hide scan errors. Never record a partial skill.
    for folder, dirs, files in os.walk(tree, onerror=scan_failed):
        dirs[:] = [name for name in dirs if name not in CACHES]
        for name in (*dirs, *files):
            path = Path(folder, name)
            mode = path.lstat().st_mode  # Path.is_file() may hide errors too.
            if stat.S_ISLNK(mode):
                raise ValueError(f"symlink in skill source: {path}")
            if stat.S_ISREG(mode):
                try:
                    text = path.read_text(encoding="utf-8")
                except UnicodeDecodeError as exc:
                    raise ValueError(f"{path}: not UTF-8 text") from exc
                inventory[path.relative_to(tree).as_posix()] = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if not inventory:
        raise ValueError(f"{tree}: no skill files")
    return inventory


def refuse_ignored_files(tree: Path) -> None:
    """Git would not commit these, so a release that lists them never matches a clean checkout."""
    result = subprocess.run(
        ["git", "ls-files", "-z", "--others", "--ignored", "--exclude-standard", "--", "."],
        cwd=tree, capture_output=True, text=True, check=False,
    )
    if result.returncode:
        raise ValueError(f"could not list ignored files: {result.stderr.strip()}")
    ignored = [name for name in result.stdout.split("\0") if name and not CACHES.intersection(Path(name).parts)]
    if ignored:
        raise ValueError(f"remove the files that Git ignores from {tree}: {', '.join(ignored)}")


def source_releases(defaults: Path) -> dict[str, dict[str, dict[str, str]]]:
    directory = safe_destination(defaults, Path("skill_releases"))
    try:
        names = os.listdir(directory)  # Path.glob may hide scan errors.
    except FileNotFoundError:
        names = []
    return read_skill_releases(
        defaults / "skill_releases.json", [directory / name for name in names if name.endswith(".json")],
    )


def record_skill_release(defaults: Path, tree: Path) -> Path | None:
    inventory = source_skill_inventory(tree)
    releases = source_releases(defaults)
    if any(release.get(tree.name) == inventory for release in releases.values()):
        return None

    release = {tree.name: inventory}
    contents = json.dumps(release, indent=2, sort_keys=True) + "\n"
    digest = hashlib.sha256(contents.encode("utf-8")).hexdigest()
    name = f"{tree.name}-{digest}"
    directory = defaults / "skill_releases"
    directory.mkdir(exist_ok=True)
    path = directory / f"{name}.json"
    # Publish a complete fragment without overwriting any existing inventory.
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory) as stream:
        stream.write(contents)
        stream.flush()
        os.fchmod(stream.fileno(), 0o644)  # Temporary files start as 0600.
        try:
            os.link(stream.name, path)
        except FileExistsError:
            if read_skill_releases(None, [path])[name] == release:
                return None
            raise
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    trees = source_skill_directories(PLUGIN_ROOT)
    parser.add_argument("skill", choices=sorted(trees))
    args = parser.parse_args()
    try:
        refuse_ignored_files(trees[args.skill])
        path = record_skill_release(PLUGIN_ROOT / "mimir_cultivate/defaults", trees[args.skill])
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if path is None:
        print(f"{args.skill} is already recorded")
    else:
        print(f"Recorded {path.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
