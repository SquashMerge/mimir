"""Skill seeding into <home>/.mimir_builtin_skills/ (SPEC §8.4)."""

from __future__ import annotations

import os
import shutil
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

import mimir.skill_defs as skill_defs
from mimir import access_control

from mimir.skill_defs import (
    _bundled_skill_names,
    installed_skill_names,
    reject_escaping_symlinks,
    seed_skills,
)


@pytest.fixture(autouse=True)
def restore_tmp_permissions(tmp_path):
    """Always unseal test-owned publication trees, even after assertion failures.

    Keep this independent of the production removal helper (and Path.chmod,
    which security tests patch), so a regression cannot break session cleanup.
    """
    try:
        yield
    finally:
        for root, dirs, files in os.walk(tmp_path, topdown=True, followlinks=False):
            for entry in (Path(root), *(Path(root) / name for name in (*dirs, *files))):
                mode = entry.lstat().st_mode
                if stat.S_ISLNK(mode):
                    continue
                bits = stat.S_IRWXU if stat.S_ISDIR(mode) else stat.S_IWUSR
                os.chmod(entry, stat.S_IMODE(mode) | bits, follow_symlinks=False)


# ─── #500: escaping-symlink guard ──────────────────────────────────────


def test_reject_escaping_symlinks_raises_on_escape(tmp_path: Path):
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "leak.txt").symlink_to(outside)
    with pytest.raises(ValueError, match="symlink escaping"):
        reject_escaping_symlinks(bundle)


def test_reject_escaping_symlinks_allows_in_bundle_link(tmp_path: Path):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "real.txt").write_text("ok")
    (bundle / "alias.txt").symlink_to("real.txt")  # relative, stays inside
    reject_escaping_symlinks(bundle)  # no raise


def test_reject_escaping_symlinks_noop_without_symlinks(tmp_path: Path):
    bundle = tmp_path / "bundle"
    (bundle / "sub").mkdir(parents=True)
    (bundle / "sub" / "f.txt").write_text("x")
    reject_escaping_symlinks(bundle)  # no raise


def test_bundled_skills_include_expected_set():
    names = set(_bundled_skill_names())
    # Verbatim ports + the rewritten/adapted ones. Skills dropped from
    # the bundle (because they were never loaded in production and the
    # WHEN/WHY guidance fit better as in-prompt convention or didn't
    # apply to mimir-the-agent's workload): ``mountaineering`` (open-
    # strix climb pattern — bench-shaped, never used outside benchmarks);
    # ``journal`` (per-turn checkpoint — superseded by turns.jsonl).
    expected = {
        "alert",  # v0.4 §6
        "five-whys",
        "introspection",
        "long-running-jobs",
        "memory",
        "onboarding",
        "pollers",
        "skill-acquisition",
        "skill-creator",
        "view-attachment",
        "wiki",
    }
    missing = expected - names
    assert not missing, f"missing bundled skills: {missing}"


def test_wiki_skill_is_domain_neutral():
    """The wiki skill should NOT mention bench-specific domains. The whole
    point is that it's general-purpose graph memory; benchmark guidance
    belongs in the bench-task prompts, not the bundled skill."""
    skill = (Path(__file__).parent.parent / "mimir" / "skills" / "wiki" / "SKILL.md").read_text()
    body = skill.lower()
    for bad in ("bluesky", "bsky", "bench-", "minimax"):
        assert bad not in body, f"wiki skill leaks domain reference: {bad}"


def test_memory_skill_references_wiki(tmp_path: Path):
    seed_skills(tmp_path)
    body = (tmp_path / ".mimir_builtin_skills" / "memory" / "SKILL.md").read_text()
    assert "state/wiki" in body or "wiki skill" in body.lower(), (
        "memory skill should point at the wiki layer for graph-shaped content"
    )


def test_memory_skill_visibility_tiers():
    """Tier count (SKILL.md) and seam annotations (DESIGN.md) must stay in sync.

    Tiers live in SKILL.md (operator/agent-facing); impl-seam annotations
    live in the sibling DESIGN.md (developer-facing, not loaded by the
    agent). Pinning both counts prevents silent drift: adding a tier to
    SKILL.md without a matching seam in DESIGN.md (or vice versa)
    fails loudly. (chainlink #110)
    """
    import re

    skill_dir = Path(__file__).parent.parent / "mimir" / "skills" / "memory"
    skill_path = skill_dir / "SKILL.md"
    seams_path = skill_dir / "DESIGN.md"

    body = skill_path.read_text()

    # Extract the visibility section bounded by the "What gets seen"
    # section header and the next H2.
    section_match = re.search(
        r"## What gets seen turn-to-turn(.*?)(?=\n## |\Z)",
        body,
        re.DOTALL,
    )
    assert section_match, "memory/SKILL.md must contain '## What gets seen turn-to-turn'"
    section = section_match.group(1)

    # SKILL.md: exactly tiers 1-12.
    tier_lines = re.findall(r"^\s*(\d+)\.", section, re.MULTILINE)
    tier_numbers = [int(n) for n in tier_lines]
    assert tier_numbers == list(range(1, 13)), (
        f"Expected tiers 1-12 in memory/SKILL.md, got {tier_numbers}. "
        "Update this test if you intentionally add or remove a visibility tier."
    )

    # SKILL.md must NOT contain impl-seam annotations (moved to DESIGN.md).
    skill_seam_count = body.count("_→ ")
    assert skill_seam_count == 0, (
        f"memory/SKILL.md contains {skill_seam_count} impl-seam annotation(s) (_→ ...). "
        "These belong in DESIGN.md (developer reference), not SKILL.md."
    )

    # DESIGN.md: must exist and have ≥12 impl-seam annotations.
    assert seams_path.exists(), (
        "memory/DESIGN.md is missing. "
        "Impl-seam annotations (code paths per tier) belong there, "
        "not in SKILL.md (developer reference; not loaded by the agent)."
    )
    seams_body = seams_path.read_text()
    seam_count = seams_body.count("_→ ")
    assert seam_count >= 12, (
        f"Expected ≥12 impl-seam annotations (_→ ...) in memory/DESIGN.md, "
        f"found {seam_count}. Add a seam cross-reference for any new tier."
    )


def test_refresh_creates_builtin_skills(tmp_path: Path):
    """Bundled skills land under ``<home>/.mimir_builtin_skills/``
    on first refresh. Status is ``"refreshed"`` (always overwrite,
    even on a fresh install)."""
    out = seed_skills(tmp_path)
    target = tmp_path / ".mimir_builtin_skills"
    assert target.is_dir()
    for name, status in out.items():
        assert status == "refreshed", f"{name}: {status}"
        assert (target / name / "SKILL.md").is_file()


def test_refresh_overwrites_existing_content(tmp_path: Path):
    """Unlike the pre-2026-05-22 seed_skills, refresh ALWAYS overwrites.
    The bundle is read-only — there's no user-customization path in
    place. Operator customization happens by installing under
    ``<home>/skills/<name>/``, not by editing the bundle."""
    target = tmp_path / ".mimir_builtin_skills" / "memory"
    target.mkdir(parents=True)
    (target / "SKILL.md").write_text("# stale content from before refresh\n")

    out = seed_skills(tmp_path)
    assert out["memory"] == "refreshed"
    # Content was replaced with the canonical bundle.
    body = (target / "SKILL.md").read_text()
    assert "stale content from before refresh" not in body


@pytest.fixture
def upgraded_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    package = tmp_path / "package"
    builtin = skill_defs.home_builtin_skills_dir(home)
    for root, name, description in (
        (package, "current", "New bundled instructions"),
        (builtin, "current", "Old bundled instructions"),
        (builtin, "retired", "Retired bundled instructions"),
        (builtin, "retired-custom", "Retired bundled copy"),
        (home / "skills", "retired-custom", "Operator instructions"),
    ):
        skill = root / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: {description}\n---\n\n{description}\n"
        )
    (package / "README.md").write_text("Package notes")
    monkeypatch.setattr(skill_defs, "_BUNDLED_ROOT", package)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    return home, package


def test_upgrade_retires_builtins_from_listing_and_agent(upgraded_home):
    from mimir.agent import Agent, _SynthesisSkillsMiddleware
    from mimir.readonly_backend import WriteGuardBackend

    home, package = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    operator = home / "skills/retired-custom/SKILL.md"
    operator_content = operator.read_bytes()

    def agent_catalog():
        agent = SimpleNamespace(_config=SimpleNamespace(home=home))
        middleware = _SynthesisSkillsMiddleware(
            backend=WriteGuardBackend(home, writable_dirs=[]),
            sources=Agent._current_skill_sources(agent),
            home=home,
            policy=None,
        )
        update = middleware.before_agent({}, None, None)
        assert update["skills_load_errors"] == []
        return {
            skill["name"]: (Path(skill["path"]), skill["description"])
            for skill in update["skills_metadata"]
        }

    assert installed_skill_names(home) == ["current", "retired", "retired-custom"]
    assert agent_catalog()["retired"][0] == Path("/.mimir_builtin_skills/retired/SKILL.md")

    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert installed_skill_names(home) == ["current", "retired-custom"]
    assert not (builtin / "retired").exists()
    assert not (builtin / "retired-custom").exists()
    assert operator.read_bytes() == operator_content
    current = builtin / "current/SKILL.md"
    assert current.read_bytes() == (package / "current/SKILL.md").read_bytes()
    assert agent_catalog() == {
        "current": (Path("/.mimir_builtin_skills/current/SKILL.md"), "New bundled instructions"),
        "retired-custom": (Path("/skills/retired-custom/SKILL.md"), "Operator instructions"),
    }
    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}


@pytest.mark.parametrize("problem", ["empty", "unreadable-root"])
def test_upgrade_keeps_installed_skills_without_catalog(upgraded_home, monkeypatch, problem):
    home, package = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    before = {path: path.read_bytes() for path in builtin.glob("*/SKILL.md")}
    real_iterdir = Path.iterdir

    def iterdir(path):
        if path == package:
            raise PermissionError("cannot list fixture bundle")
        return real_iterdir(path)

    if problem == "empty":
        (package / "current/SKILL.md").unlink()
        (package / "not-a-skill/SKILL.md").mkdir(parents=True)
    else:
        monkeypatch.setattr(Path, "iterdir", iterdir)

    assert skill_defs.refresh_builtin_skills(home) == {}
    assert {path: path.read_bytes() for path in builtin.glob("*/SKILL.md")} == before
    assert installed_skill_names(home) == ["current", "retired", "retired-custom"]


@pytest.mark.parametrize("problem", ["entry", "marker", "dangling-marker"])
def test_upgrade_with_damaged_bundle_entry_refreshes_the_rest_and_removes_nothing(
    upgraded_home, monkeypatch, caplog, problem,
):
    home, package = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    # Still bundled, but this installation cannot read it.
    damaged = package / "retired"
    damaged.mkdir()
    if problem == "dangling-marker":
        (damaged / "SKILL.md").symlink_to("missing.md")
    else:
        (damaged / "SKILL.md").write_text("# Still bundled")
        blocked = damaged if problem == "entry" else damaged / "SKILL.md"
        real_stat = Path.stat

        def stat_path(path, **kwargs):
            if path == blocked and kwargs.get("follow_symlinks", True):
                raise PermissionError("cannot inspect fixture skill")
            return real_stat(path, **kwargs)

        monkeypatch.setattr(Path, "stat", stat_path)

    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert "New bundled instructions" in (builtin / "current/SKILL.md").read_text()
    assert "Retired bundled instructions" in (builtin / "retired/SKILL.md").read_text()
    assert installed_skill_names(home) == ["current", "retired", "retired-custom"]
    assert "could not read bundled skill" in caplog.text
    assert "kept obsolete built-in skills" in caplog.text


def test_upgrade_keeps_installed_skills_when_bundle_content_cannot_be_read(
    upgraded_home, monkeypatch, caplog,
):
    home, package = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    real_read_bytes = Path.read_bytes

    def read_bytes(path):
        if path == package / "current/SKILL.md":
            raise PermissionError("cannot read fixture skill")
        return real_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    assert skill_defs.refresh_builtin_skills(home) == {"current": "skipped"}
    assert set(path.parent.name for path in builtin.glob("*/SKILL.md")) == {
        "current", "retired", "retired-custom",
    }
    assert "Old bundled instructions" in (builtin / "current/SKILL.md").read_text()
    assert installed_skill_names(home) == ["current", "retired", "retired-custom"]
    assert "cannot read fixture skill" in caplog.text


def test_upgrade_leaves_entries_that_are_not_skills_alone(upgraded_home, caplog):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    kept = [
        builtin / "notes.md",
        builtin / "notes/README.md",
        builtin / "odd/SKILL.md/README.md",
        builtin / "other.tmp/SKILL.md",
    ]
    for path in kept:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("left alone")
    (builtin / "alias").symlink_to(home / "skills/retired-custom", target_is_directory=True)

    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert [path.read_text() for path in kept] == ["left alone"] * len(kept)
    assert (builtin / "alias").is_symlink()
    assert "could not remove" not in caplog.text


def test_upgrade_keeps_a_current_skill_listed_in_another_case(upgraded_home):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    # One folder on a case-insensitive filesystem, two on any other.
    (builtin / "current").rename(builtin / "Current")

    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert "New bundled instructions" in (builtin / "current/SKILL.md").read_text()
    assert (builtin / "Current/SKILL.md").is_file()
    assert not (builtin / "retired").exists()


def test_upgrade_removes_read_only_skill_without_touching_link_targets(upgraded_home):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    operator = home / "skills/retired-custom"
    original = (operator / "SKILL.md").read_bytes()
    (builtin / "retired/linked").symlink_to(operator, target_is_directory=True)
    # A dangling marker still identifies a stale skill tree. Do not resolve it.
    (builtin / "retired/SKILL.md").unlink()
    (builtin / "retired/SKILL.md").symlink_to(operator / "missing.md")
    (builtin / "retired").chmod(0o555)
    # A staging tree of that name can be left over from an earlier removal.
    (builtin / "retired.tmp").mkdir()
    (builtin / "retired.tmp/SKILL.md").write_text("old")

    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert sorted(path.name for path in builtin.iterdir()) == ["current"]
    assert (operator / "SKILL.md").read_bytes() == original


def test_upgrade_refuses_redirected_builtin_root(upgraded_home, caplog):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    builtin.rename(home / "old-builtins")
    builtin.symlink_to(home / "skills", target_is_directory=True)
    staged = home / "skills/current.tmp/SKILL.md"
    staged.parent.mkdir()
    staged.write_text("operator staging")

    result = skill_defs.refresh_builtin_skills(home)
    assert staged.read_text() == "operator staging"
    assert (home / "skills/retired-custom/SKILL.md").is_file()
    assert result == {}
    assert "built-in skills root is not a real directory" in caplog.text


def test_upgrade_cleanup_refuses_root_replaced_with_symlink(upgraded_home, monkeypatch, caplog):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    operator = home / "skills/retired-custom/SKILL.md"
    original = operator.read_bytes()
    real_open = os.open

    def replace_root_then_open(path, flags, *args, **kwargs):
        if path == builtin:
            builtin.rename(home / "old-builtins")
            builtin.symlink_to(operator.parent.parent, target_is_directory=True)
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", replace_root_then_open)
    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert operator.read_bytes() == original
    assert "could not scan built-in skills for removal" in caplog.text


@pytest.mark.parametrize("error", [PermissionError, NotImplementedError])
@pytest.mark.parametrize("step", ["retire", "remove"])
def test_upgrade_removal_failure_logs_and_continues(upgraded_home, monkeypatch, caplog, step, error):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    real_rename, real_remove = os.rename, skill_defs.rmtree_missing_ok

    def rename(source, target, **kwargs):
        if source == "retired":
            raise error("fixture removal denied")
        return real_rename(source, target, **kwargs)

    def remove(name, **kwargs):
        if name == "retired.tmp" and (builtin / name).exists():
            raise error("fixture removal denied")
        return real_remove(name, **kwargs)

    if step == "retire":
        monkeypatch.setattr(os, "rename", rename)
    else:
        monkeypatch.setattr(skill_defs, "rmtree_missing_ok", remove)
    assert skill_defs.refresh_builtin_skills(home) == {"current": "refreshed"}
    assert not (builtin / "retired-custom").exists()
    assert "could not remove obsolete bundled skill retired: fixture removal denied" in caplog.text
    # Once it is moved aside, the skill is out of use even if removal fails.
    assert installed_skill_names(home) == ["current", *(["retired"] if step == "retire" else []), "retired-custom"]


def test_upgrade_continues_if_builtin_root_cannot_be_created(upgraded_home, caplog):
    home, _ = upgraded_home
    builtin = skill_defs.home_builtin_skills_dir(home)
    shutil.rmtree(builtin)
    builtin.write_text("not a folder")

    assert skill_defs.refresh_builtin_skills(home) == {}
    assert builtin.read_text() == "not a folder"
    assert "could not prepare built-in skills root" in caplog.text


@pytest.mark.skipif(
    not skill_defs.sys.platform.startswith("linux")
    and skill_defs.sys.platform != "darwin",
    reason="atomic directory exchange is supported on Linux and Darwin",
)
def test_refresh_atomically_exchanges_existing_directory(tmp_path: Path, monkeypatch):
    target = tmp_path / ".mimir_builtin_skills" / "memory"
    target.mkdir(parents=True)
    (target / "SKILL.md").write_text("# old\n")
    real_exchange = skill_defs._atomic_exchange_directories
    exchanges = 0

    def observing_exchange(staged: Path, destination: Path) -> None:
        nonlocal exchanges
        exchanges += 1
        assert destination.is_dir()
        assert (destination / "SKILL.md").read_text() == "# old\n"
        real_exchange(staged, destination)
        assert destination.is_dir()

    monkeypatch.setattr(
        skill_defs, "_atomic_exchange_directories", observing_exchange,
    )
    out = seed_skills(tmp_path)

    assert out["memory"] == "refreshed"
    assert exchanges >= 1
    assert "# old" not in (target / "SKILL.md").read_text()


def test_atomic_exchange_uses_darwin_rename_swap(tmp_path: Path, monkeypatch):
    staged = tmp_path / "staged"
    destination = tmp_path / "destination"
    staged.mkdir()
    destination.mkdir()
    calls: list[tuple[bytes, bytes, int]] = []

    class FakeRename:
        argtypes = None
        restype = None

        def __call__(self, source: bytes, target: bytes, flags: int) -> int:
            calls.append((source, target, flags))
            return 0

    class FakeLibC:
        renamex_np = FakeRename()

    monkeypatch.setattr(skill_defs.sys, "platform", "darwin")
    monkeypatch.setattr(skill_defs.ctypes, "CDLL", lambda *args, **kwargs: FakeLibC())

    skill_defs._atomic_exchange_directories(staged, destination)

    assert calls == [
        (skill_defs.os.fsencode(staged), skill_defs.os.fsencode(destination), 2),
    ]


def test_atomic_exchange_rejects_unsupported_platform(tmp_path: Path, monkeypatch):
    staged = tmp_path / "staged"
    destination = tmp_path / "destination"
    staged.mkdir()
    destination.mkdir()
    monkeypatch.setattr(skill_defs.sys, "platform", "win32")

    with pytest.raises(OSError, match="unsupported on win32"):
        skill_defs._atomic_exchange_directories(staged, destination)


def test_memory_skill_no_brand_leaks(tmp_path: Path):
    seed_skills(tmp_path)
    body = (tmp_path / ".mimir_builtin_skills" / "memory" / "SKILL.md").read_text()
    # Adapted from open-strix-base; brand references should be gone.
    assert "open_strix_builtin" not in body
    assert "open-strix" not in body
    # Mimir-specific surface should be present.
    assert "memory/core/" in body
    assert "saga_store" in body or "SAGA" in body or "memory_store" in body


def test_refresh_recovers_poisoned_destination(tmp_path: Path):
    """A pre-existing skill folder missing SKILL.md (a half-copy from a
    crashed prior run) gets fully overwritten by the refresh. The
    half-copy's stray files don't survive — refresh is rmtree-then-copy."""
    target = tmp_path / ".mimir_builtin_skills" / "memory"
    target.mkdir(parents=True)
    (target / "stray.md").write_text("partial")

    out = seed_skills(tmp_path)
    assert out["memory"] == "refreshed"
    assert (target / "SKILL.md").is_file()
    assert not (target / "stray.md").exists(), "poisoned remnants should be gone"


def test_seed_skills_cleans_up_tmp_from_prior_crash(tmp_path: Path):
    """A leftover ``<name>.tmp`` from a crashed prior copy is wiped before
    the next attempt."""
    leftover = tmp_path / ".mimir_builtin_skills" / "memory.tmp"
    leftover.mkdir(parents=True)
    (leftover / "garbage.md").write_text("from a dead process")

    seed_skills(tmp_path)
    # The .tmp dir was either renamed into place (success) or wiped (error).
    # Either way it shouldn't survive as ``<name>.tmp``.
    assert not leftover.exists()
    assert (tmp_path / ".mimir_builtin_skills" / "memory" / "SKILL.md").is_file()


def test_installed_skill_names_includes_operator_installed_skills(tmp_path: Path):
    """Operator-installed skills under ``<home>/skills/`` are picked
    up by the ranker alongside the bundled ``.mimir_builtin_skills/``
    entries. Per the post-2026-05-22 dual-location split, this is
    the canonical "user adds a skill" surface — the bundled dir is
    read-only and overwritten every boot, so anything an operator
    writes there gets clobbered."""
    seed_skills(tmp_path)
    user_skill = tmp_path / "skills" / "my-custom-skill"
    user_skill.mkdir(parents=True)
    (user_skill / "SKILL.md").write_text("---\nname: my-custom-skill\n---\nbody")

    names = installed_skill_names(tmp_path)
    assert "my-custom-skill" in names
    # Bundled set still present.
    assert "memory" in names


def test_installed_skill_names_falls_back_to_bundled_for_fresh_home(tmp_path: Path):
    """No .claude/skills dir yet: fall back to the bundled set so a
    fresh agent that hasn't run setup still gets a populated ranker."""
    names = installed_skill_names(tmp_path)
    assert "memory" in names
    assert "onboarding" in names


def test_installed_skill_names_skips_dirs_without_skill_md(tmp_path: Path):
    """A directory without a SKILL.md is not a valid skill — skip it."""
    skills = tmp_path / ".mimir_builtin_skills"
    skills.mkdir(parents=True)
    (skills / "broken").mkdir()  # no SKILL.md
    names = installed_skill_names(tmp_path)
    assert "broken" not in names


@pytest.fixture
def publication_bundle(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    package = tmp_path / "package"
    source = package / "example"
    source.mkdir(parents=True)
    (source / "SKILL.md").write_text("# Package documentation\n")
    (source / "script.py").write_text("print('package')\n")
    monkeypatch.setattr(skill_defs, "_BUNDLED_ROOT", package)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    metadata = home / ".mimir/file-integrity.json"
    metadata.parent.mkdir()
    metadata.write_text("{broken legacy ledger")
    return home, source, metadata


def test_refresh_ignores_legacy_ledger(publication_bundle):
    home, source, metadata = publication_bundle
    for version in ("first", "second"):
        (source / "SKILL.md").write_text(version)
        assert skill_defs.refresh_builtin_skills(home) == {"example": "refreshed"}
        for name in ("SKILL.md", "script.py"):
            target = home / ".mimir_builtin_skills/example" / name
            assert target.read_bytes() == (source / name).read_bytes()
            assert access_control._filesystem_result_integrity(None, str(target)) == (
                "trusted", "informational",
            )
        assert metadata.read_text() == "{broken legacy ledger"


def test_builtin_refresh_removes_deleted_package_files(publication_bundle):
    home, source, metadata = publication_bundle
    skill_defs.refresh_builtin_skills(home)
    stray = home / ".mimir_builtin_skills/stray.md"
    stray.write_text("unrecorded")
    (source / "script.py").unlink()
    skill_defs.refresh_builtin_skills(home)
    assert stray.read_text() == "unrecorded"
    assert metadata.read_text() == "{broken legacy ledger"
    assert not (home / ".mimir_builtin_skills/example/script.py").exists()


def test_failed_atomic_refresh_preserves_old_tree(publication_bundle, monkeypatch):
    import shutil

    home, source, metadata = publication_bundle
    target = home / ".mimir_builtin_skills/example"
    shutil.copytree(source, target)
    old = (target / "SKILL.md").read_bytes()
    (source / "SKILL.md").write_text("new package")

    def fail(staged, destination):
        assert destination.is_dir()
        raise OSError("exchange unavailable")

    monkeypatch.setattr(skill_defs, "_atomic_exchange_directories", fail)
    assert skill_defs.refresh_builtin_skills(home) == {"example": "skipped"}
    assert (target / "SKILL.md").read_bytes() == old
    assert not target.with_name("example.tmp").exists()


def test_builtin_refresh_does_not_follow_redirected_skill(publication_bundle):
    import shutil

    home, source, metadata = publication_bundle
    outside = home / "docs/redirected"
    shutil.copytree(source, outside)
    root = home / ".mimir_builtin_skills"
    root.mkdir()
    (root / "example").symlink_to(outside, target_is_directory=True)
    (source / "SKILL.md").write_text("new package")
    assert skill_defs.refresh_builtin_skills(home) == {"example": "skipped"}
    assert (outside / "SKILL.md").read_text() == "# Package documentation\n"


@pytest.fixture
def readonly_publication(tmp_path, monkeypatch):
    """Model read-only deployments, including permission enforcement under root."""
    package = tmp_path / "package"
    for name in ("alpha", "beta"):
        source = package / name
        (source / "nested").mkdir(parents=True)
        (source / "SKILL.md").write_text(f"# {name}\n")
        (source / "nested/script.py").write_text("original")
    monkeypatch.setattr(skill_defs, "_BUNDLED_ROOT", package)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    real_publish = access_control.publish_framework_files
    real_rmtree = shutil.rmtree

    def seal(tree):
        for path in tree.rglob("*"):
            if not path.is_symlink():
                path.chmod(0o555 if path.is_dir() else 0o444)
        tree.chmod(0o555)

    def publish(home, files, callback):
        result = real_publish(home, files, callback)
        for name in skill_defs._bundled_skill_names():
            tree = skill_defs.home_builtin_skills_dir(home) / name
            if tree.exists():
                seal(tree)
        return result

    def permission_checked_rmtree(path, *args, **kwargs):
        # Root bypasses POSIX write checks. Require the permission repair there
        # too, so the regression/mutation tests discriminate in root CI.
        tree = Path(path)
        if tree.exists() and tree.name.endswith(".tmp"):
            for entry in (tree, *tree.rglob("*")):
                if entry.is_symlink():
                    continue
                mode = entry.stat().st_mode
                required = stat.S_IRWXU if entry.is_dir() else stat.S_IWUSR
                if mode & required != required:
                    if kwargs.get("ignore_errors"):
                        return
                    raise PermissionError(f"read-only staging entry: {entry}")
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(access_control, "publish_framework_files", publish)
    monkeypatch.setattr(shutil, "rmtree", permission_checked_rmtree)
    return home, package, seal


def test_refresh_readonly_two_consecutive_calls_leave_no_tmp(readonly_publication):
    home, package, _ = readonly_publication
    expected = {"alpha": "refreshed", "beta": "refreshed"}
    assert skill_defs.refresh_builtin_skills(home) == expected
    root = skill_defs.home_builtin_skills_dir(home)
    for version in ("second", "third"):
        for name in expected:
            assert (root / name).stat().st_mode & 0o222 == 0
            (package / name / "SKILL.md").write_text(version)
        assert skill_defs.refresh_builtin_skills(home) == expected
        assert list(root.glob("*.tmp")) == []
        for name in expected:
            assert (root / name / "SKILL.md").read_text() == version
            assert (root / name).stat().st_mode & 0o222 == 0


def test_refresh_recovers_readonly_leftover(readonly_publication):
    home, package, seal = readonly_publication
    root = skill_defs.home_builtin_skills_dir(home)
    leftover = root / "alpha.tmp"
    shutil.copytree(package / "alpha", leftover)
    seal(leftover)
    assert skill_defs.refresh_builtin_skills(home) == {
        "alpha": "refreshed", "beta": "refreshed",
    }
    assert list(root.glob("*.tmp")) == []
    assert (root / "alpha/SKILL.md").is_file()


@pytest.mark.parametrize("root_link", [False, True])
def test_remove_skill_tree_never_follows_symlinks(tmp_path, root_link):
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret"
    secret.write_text("untouched")
    secret.chmod(0o400)
    outside.chmod(0o500)
    staging = tmp_path / "example.tmp"
    if root_link:
        staging.symlink_to(outside, target_is_directory=True)
    else:
        staging.mkdir()
        (staging / "directory-link").symlink_to(outside, target_is_directory=True)
        (staging / "file-link").symlink_to(secret)
        (staging / "dangling-link").symlink_to(tmp_path / "absent")
        staging.chmod(0o500)
    skill_defs._remove_skill_tree(staging)
    assert not staging.exists()
    assert not staging.is_symlink()
    assert secret.read_text() == "untouched"
    assert stat.S_IMODE(secret.stat().st_mode) == 0o400
    assert stat.S_IMODE(outside.stat().st_mode) == 0o500


@pytest.mark.parametrize("simulate_lchmod", [False, True])
def test_remove_skill_tree_chmod_refuses_symlink_substitution(
    tmp_path, monkeypatch, simulate_lchmod,
):
    outside = tmp_path / "outside"
    outside.write_text("untouched")
    outside.chmod(0o400)
    staging = tmp_path / "example.tmp"
    staging.mkdir()
    entry = staging / "file"
    entry.write_text("staged")
    real_chmod = Path.chmod

    def substitute(path, mode, **kwargs):
        if path == entry:
            path.unlink()
            path.symlink_to(outside)
            if simulate_lchmod and kwargs.get("follow_symlinks") is False:
                # Exercise successful link-only chmod even on Linux, which
                # does not support it. The target must still stay untouched.
                return
        return real_chmod(path, mode, **kwargs)

    monkeypatch.setattr(Path, "chmod", substitute)
    try:
        skill_defs._remove_skill_tree(staging)
    except (OSError, NotImplementedError):
        # Linux may reject chmod on the substituted link; macOS can chmod the
        # link itself and finish removal. Both must leave its target untouched.
        assert not simulate_lchmod
    else:
        assert not staging.exists()
    assert stat.S_IMODE(outside.stat().st_mode) == 0o400
    assert outside.read_text() == "untouched"


def test_remove_skill_tree_restores_directory_traversal(tmp_path):
    staging = tmp_path / "example.tmp"
    child = staging / "nested"
    child.mkdir(parents=True)
    (child / "file").write_text("staged")
    child.chmod(0o000)
    staging.chmod(0o000)
    skill_defs._remove_skill_tree(staging)
    assert not staging.exists()


@pytest.mark.parametrize("when", ["before_copy", "after_exchange"])
def test_refresh_cleanup_failure_warns_and_continues(
    readonly_publication, monkeypatch, caplog, when,
):
    home, _, _ = readonly_publication
    assert set(skill_defs.refresh_builtin_skills(home).values()) == {"refreshed"}
    real_remove = skill_defs._remove_skill_tree
    target = skill_defs.home_builtin_skills_dir(home) / "alpha.tmp"
    if when == "before_copy":
        target.mkdir()

    def fail(path):
        if path == target and path.exists():
            raise PermissionError("fixture cleanup denied")
        return real_remove(path)

    monkeypatch.setattr(skill_defs, "_remove_skill_tree", fail)
    caplog.clear()
    assert skill_defs.refresh_builtin_skills(home) == {
        "alpha": "skipped", "beta": "refreshed",
    }
    warnings = [r.message for r in caplog.records if r.levelname == "WARNING"]
    assert any("alpha" in message and "PermissionError" in message for message in warnings)
    summaries = [message for message in warnings if "skipped built-in skills:" in message]
    assert summaries == ["refresh_builtin_skills: skipped built-in skills: alpha"]


def test_refresh_summarizes_all_skipped_skills_once(readonly_publication, monkeypatch, caplog):
    home, _, _ = readonly_publication

    def fail(*args, **kwargs):
        raise OSError("fixture copy denied")

    monkeypatch.setattr(shutil, "copytree", fail)
    assert skill_defs.refresh_builtin_skills(home) == {"alpha": "skipped", "beta": "skipped"}
    summaries = [
        record.message for record in caplog.records
        if record.levelname == "WARNING" and "skipped built-in skills:" in record.message
    ]
    assert summaries == ["refresh_builtin_skills: skipped built-in skills: alpha, beta"]
