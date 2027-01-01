"""Record a Cultivate skill's current checkout inventory as a release fragment."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
import tomllib
from pathlib import Path

from mimir.plugins.defaults import safe_destination
from mimir.plugins.skills import read_skill_releases


REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGIN_ROOT = REPO_ROOT / "plugins/cultivate"


def source_skill_directories(plugin_root: Path) -> dict[str, Path]:
    manifest = tomllib.loads((plugin_root / "mimir-plugin.toml").read_text(encoding="utf-8"))
    paths = (*manifest["defaults"]["skills"], *(entry["path"] for entry in manifest["optional"]["skills"]))
    return {Path(path).name: plugin_root / "mimir_cultivate" / path for path in paths}


def source_skill_inventory(tree: Path) -> dict[str, str]:
    """Use the checkout, with the same text hashing and cache exclusions as the package."""
    safe_destination(tree.parent, Path(tree.name))
    inventory = {}
    for path in tree.rglob("*"):
        relative = path.relative_to(tree)
        if {"__pycache__", ".pytest_cache"}.intersection(relative.parts):
            continue
        if path.is_symlink():
            raise ValueError(f"symlink in skill source: {path}")
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            inventory[relative.as_posix()] = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if not inventory:
        raise ValueError(f"{tree}: no skill files")
    return inventory


def source_releases(defaults: Path) -> dict[str, dict[str, dict[str, str]]]:
    directory = safe_destination(defaults, Path("skill_releases"))
    return read_skill_releases(defaults / "skill_releases.json", directory.glob("*.json"))


def record_skill_release(defaults: Path, tree: Path) -> Path | None:
    inventory = source_skill_inventory(tree)
    releases = source_releases(defaults)
    if any(release.get(tree.name) == inventory for release in releases.values()):
        return None

    release = {tree.name: inventory}
    contents = json.dumps(release, indent=2, sort_keys=True) + "\n"
    digest = hashlib.sha256(contents.encode("utf-8")).hexdigest()
    name = f"{tree.name}-{digest}"
    if name in releases:
        raise ValueError(f"duplicate skill release {name!r}")
    directory = defaults / "skill_releases"
    directory.mkdir(exist_ok=True)
    path = directory / f"{name}.json"
    # Publish a complete fragment without overwriting any existing inventory.
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory) as stream:
        stream.write(contents)
        stream.flush()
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
        path = record_skill_release(PLUGIN_ROOT / "mimir_cultivate/defaults", trees[args.skill])
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if path is None:
        print(f"{args.skill} is already recorded")
    else:
        print(f"Recorded {path.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
