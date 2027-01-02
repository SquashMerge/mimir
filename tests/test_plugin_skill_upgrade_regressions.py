"""Whole-tree upgrade classification and notification regression coverage."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from mimir.plugins import skills


def _agent(home, manager):
    from mimir.agent import Agent

    agent = Agent.__new__(Agent)
    agent._config = SimpleNamespace(home=home, plugin_manager=manager,
                                   operator_alert_channel="alerts", writable_dirs=[],
                                   access_control_enforced=False)
    agent._indexes = None
    return agent


@pytest.mark.parametrize("failure", ["read", "walk", "permissions", "manifest"])
@pytest.mark.parametrize("consumer", ["pollers", "visibility", "prompt"])
def test_unreadable_home_tree_fails_closed_without_breaking_consumers(
    tmp_path, monkeypatch, request, failure, consumer,
):
    from mimir.plugins.manager import load_plugins
    from mimir.pollers import discover_pollers
    from mimir.skill_visibility import hidden_home_skill_dirs

    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("GITHUB_REPOS", "o/r")
    manager = load_plugins(enable="cultivate")
    skill = next(s for s in skills.skills_for_candidates(manager.policy.selected_plugin_candidates)
                 if s.name == "github-poller")
    dest, _ = skills.install_skill(tmp_path, skill)
    agent = _agent(tmp_path, manager)
    full_prompt = agent._build_system_prompt(emit_health_events=False)
    assert "## Core memory" in full_prompt
    events = []
    monkeypatch.setattr(skills, "_unreadable_reported", set())
    monkeypatch.setattr("mimir.event_logger.log_event_sync",
                        lambda name, **fields: events.append((name, fields)))
    unreadable = dest / ("pollers.json" if failure == "manifest" else "tests/conftest.py")
    if failure in {"read", "manifest"}:
        original = Path.read_bytes
        def read_bytes(path):
            if path == unreadable:
                raise PermissionError("private filename and contents")
            return original(path)
        monkeypatch.setattr(Path, "read_bytes", read_bytes)
    elif failure == "permissions":
        mode = unreadable.stat().st_mode
        request.addfinalizer(lambda: unreadable.chmod(mode))
        unreadable.chmod(0)
        try:
            unreadable.read_bytes()
        except PermissionError:
            pass
        else:
            pytest.skip("runner can read mode-000 files; injected read/walk cases remain mandatory")
    else:
        original_walk = skills.os.walk
        def walk(root, **kwargs):
            if root == dest:
                kwargs["onerror"](PermissionError("private filename and contents"))
            yield from original_walk(root, **kwargs)
        monkeypatch.setattr(skills.os, "walk", walk)
    assert skills.skill_state(tmp_path, skill) == "modified"
    if consumer == "pollers":
        registered = {p.name: p for p in discover_pollers(tmp_path / "skills", policy=manager.policy)}
        assert registered["github-activity"].authority.github_activity
        assert registered["github-activity"].manifest_path != dest / "pollers.json"
        assert "worklink-tool-pins" in registered
    elif consumer == "visibility":
        assert hidden_home_skill_dirs(tmp_path, manager.policy) == frozenset()
    else:
        assert agent._build_system_prompt(emit_health_events=False) == full_prompt
    assert events
    assert set(name for name, _ in events) == {"plugin_skill_inventory_unreadable"}
    assert all(fields == {"skill": skill.label} for _, fields in events)


@pytest.mark.parametrize("consumer", ["state", "visibility", "pollers", "prompt"])
def test_unreadable_tree_without_initialised_event_logger(tmp_path, monkeypatch, consumer):
    from mimir import event_logger
    from mimir.plugins.manager import load_plugins
    from mimir.pollers import discover_pollers
    from mimir.skill_visibility import hidden_home_skill_dirs

    pytest.importorskip("mimir_cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("GITHUB_REPOS", "o/r")
    manager = load_plugins(enable="cultivate")
    skill = next(s for s in skills.skills_for_candidates(manager.policy.selected_plugin_candidates)
                 if s.name == "github-poller")
    dest, _ = skills.install_skill(tmp_path, skill)
    agent = _agent(tmp_path, manager)
    full_prompt = agent._build_system_prompt(emit_health_events=False)
    assert "## Core memory" in full_prompt
    # Own the singleton state, but do not replace the failing production API.
    monkeypatch.setattr(event_logger, "_logger", None)
    monkeypatch.setattr(skills, "_unreadable_reported", set())
    original = Path.read_bytes
    def read_bytes(path):
        if path == dest / "SKILL.md":
            raise PermissionError("private filename and contents")
        return original(path)
    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    for _ in range(2):
        if consumer == "state":
            assert skills.skill_state(tmp_path, skill) == "modified"
        elif consumer == "visibility":
            assert hidden_home_skill_dirs(tmp_path, manager.policy) == frozenset()
        elif consumer == "pollers":
            registered = {p.name: p for p in discover_pollers(tmp_path / "skills", policy=manager.policy)}
            assert registered["github-activity"].authority.github_activity
            assert registered["github-activity"].manifest_path != dest / "pollers.json"
        else:
            assert agent._build_system_prompt(emit_health_events=False) == full_prompt


def test_unreadable_tree_cli_without_logger_and_late_logger_dedupe(tmp_path, monkeypatch, capsys):
    from mimir import event_logger
    from tests.test_defaults_upgrade import _plugin
    from tests.test_plugin_skills_cli import cli

    candidate = _plugin(tmp_path)
    skill = skills.PluginSkill(candidate, "helper", "github", False)
    home = tmp_path / "home"
    dest, _ = skills.install_skill(home, skill)
    monkeypatch.setattr(skills, "selected_skills", lambda: [skill])
    monkeypatch.setattr(event_logger, "_logger", None)
    monkeypatch.setattr(skills, "_unreadable_reported", set())
    original = Path.read_bytes
    def read_bytes(path):
        if path == dest / "SKILL.md":
            raise PermissionError("private filename and contents")
        return original(path)
    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    assert cli("list-optional", "--home", str(home)) == 0
    assert "modified" in capsys.readouterr().out
    assert cli("install", "--forge", "github", "--home", str(home)) == 3
    assert "--restore" in capsys.readouterr().out
    # A failed telemetry attempt must not suppress the first event after init.
    log_path = tmp_path / "events.jsonl"
    monkeypatch.setattr(event_logger, "_logger", event_logger.EventLogger(log_path, "test"))
    for _ in range(4):
        assert skills.skill_state(home, skill) == "modified"
    # Same label in another home is still once per process per skill.
    other_home = tmp_path / "other-home"
    other_dest, _ = skills.install_skill(other_home, skill)
    def other_read_bytes(path):
        if path == other_dest / "SKILL.md":
            raise PermissionError("another private error")
        return read_bytes(path)
    monkeypatch.setattr(Path, "read_bytes", other_read_bytes)
    assert skills.skill_state(other_home, skill) == "modified"
    records = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert len(records) == 1
    assert records[0]["type"] == "plugin_skill_inventory_unreadable"
    assert records[0]["skill"] == skill.label
    assert "private" not in log_path.read_text()


def test_non_regular_inventory_file_is_rejected_before_read(tmp_path, monkeypatch):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    home = tmp_path / "home"
    dest, _ = skills.install_skill(home, skill)
    fifo = dest / "pipe"
    skills.os.mkfifo(fifo)
    original = Path.read_bytes
    def read_bytes(path):
        # Test-owned interlock: removing S_ISREG fails instead of hanging.
        assert path != fifo, "non-regular file must never be opened"
        return original(path)
    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    assert skills.skill_state(home, skill) == "modified"


def test_existing_non_directory_skill_root_is_modified_not_missing(tmp_path):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    home = tmp_path / "home"
    root = home / "skills" / skill.dirname
    assert skills.skill_state(home, skill) == "not installed"
    root.parent.mkdir(parents=True)
    root.write_text("operator-owned file")
    assert skills.skill_state(home, skill) == "modified"
    assert root.read_text() == "operator-owned file"


def test_reserved_identity_rejects_previous_inventory_directly(tmp_path, monkeypatch):
    from mimir.plugins.manager import load_plugins
    from mimir.pollers import _is_selected_cultivate_default

    pytest.importorskip("mimir_cultivate")
    manager = load_plugins(enable="cultivate")
    skill = next(s for s in skills.skills_for_candidates(manager.policy.selected_plugin_candidates)
                 if s.name == "github-poller")
    dest, _ = skills.install_skill(tmp_path, skill)
    manifest = dest / "pollers.json"
    assert _is_selected_cultivate_default(manifest, manager.policy)
    old = skills.skill_inventory(skill)
    new = {**old, "new-file": hashlib.sha256(b"new").hexdigest()}
    monkeypatch.setattr(skills, "skill_inventory", lambda s: new if s.name == skill.name else old)
    monkeypatch.setattr(skills, "previous_skill_inventories", lambda s: {"old": old})
    assert skills.skill_state(tmp_path, skill) == "upgrade available"
    assert not _is_selected_cultivate_default(manifest, manager.policy)


@pytest.mark.parametrize("cache", ["__pycache__", ".pytest_cache"])
def test_runtime_caches_ignored_for_current_and_previous_inventory(tmp_path, monkeypatch, cache):
    from tests.test_defaults_upgrade import _plugin

    candidate = _plugin(tmp_path)
    skill = skills.PluginSkill(candidate, "helper", None, True)
    home = tmp_path / "home"
    dest, _ = skills.install_skill(home, skill)
    cached = dest / "scripts" / cache / "runtime.pyc"
    cached.parent.mkdir(parents=True)
    cached.write_bytes(b"runtime")
    assert skills.skill_state(home, skill) == "installed"
    old = skills.skill_inventory(skill)
    monkeypatch.setattr(skills, "previous_skill_inventories", lambda s: {"old": old})
    (tmp_path / "sample/skills/helper/SKILL.md").write_text("next release\n")
    assert skills.skill_state(home, skill) == "upgrade available"
    # Ignoring cache bytes must not allow a symlink to pass ownership checks.
    link = dest / "__pycache__"
    link.symlink_to(cached.parent, target_is_directory=True)
    assert skills.skill_state(home, skill) == "modified"


def test_hidden_seed_logs_once_per_middleware(tmp_path, monkeypatch, caplog):
    from mimir.readonly_backend import WriteGuardBackend
    from mimir.skill_visibility import SeedFilteredSkillsMiddleware

    hidden = tmp_path / "skills/sample-helper"
    monkeypatch.setattr("mimir.skill_visibility.hidden_home_skill_dirs", lambda *args: frozenset({hidden}))
    middleware = SeedFilteredSkillsMiddleware(
        backend=WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"]),
        sources=[str(tmp_path / "skills")], home=tmp_path, policy=None,
    )
    entries = [{"name": "helper", "path": str(hidden / "SKILL.md")}]
    for _ in range(3):
        assert middleware._filter(entries) == []
    records = [record for record in caplog.records if "skill_plugin_seed_hidden" in record.message]
    assert len(records) == 1


_LEDGER = Path("package/defaults/skill_releases.json")
_FRAGMENTS = _LEDGER.with_suffix("")


def _add_release_file(skill, relative, contents):
    dist = skill.candidate.entry_point.dist
    path = dist.locate_file(relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    dist.files += (relative,)
    return path


def test_previous_skill_inventories_reads_only_packaged_json_fragments(tmp_path):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    inventory = skills.skill_inventory(skill)
    assert skills.previous_skill_inventories(skill) == {}
    _add_release_file(skill, _FRAGMENTS / "fragment.json", json.dumps({skill.name: inventory}))
    _add_release_file(skill, _FRAGMENTS / "README.md", "not a release")
    _add_release_file(skill, _FRAGMENTS / "nested/not-a-fragment.json", "not a release")
    unlisted = skill.candidate.entry_point.dist.locate_file(_FRAGMENTS / "unlisted.json")
    unlisted.write_text(json.dumps({skill.name: inventory}), encoding="utf-8")
    assert skills.previous_skill_inventories(skill) == {"fragment": inventory}


@pytest.mark.parametrize("duplicate", ["ledger-key", "legacy-and-fragment", "fragments"])
def test_previous_skill_inventories_rejects_duplicate_release_names(tmp_path, duplicate):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    # Duplicates are invalid across the plugin even if neither record is for this skill.
    other_skill = json.dumps({"other": skills.skill_inventory(skill)})
    if duplicate == "ledger-key":
        _add_release_file(skill, _LEDGER, f'{{"same": {other_skill}, "same": {other_skill}}}')
    else:
        _add_release_file(skill, _FRAGMENTS / "same.json", other_skill)
        if duplicate == "legacy-and-fragment":
            _add_release_file(skill, _LEDGER, f'{{"same": {other_skill}}}')
        else:
            _add_release_file(skill, Path("another/defaults/skill_releases/same.json"), other_skill)
    with pytest.raises(ValueError, match="duplicate"):
        skills.previous_skill_inventories(skill)


@pytest.mark.parametrize("where", ["fragment", "ledger"])
@pytest.mark.parametrize("contents", [
    "not JSON",
    "[]",
    "{}",
    '["helper"]',
    '{"": {"SKILL.md": "' + "a" * 64 + '"}}',
    '{"helper": ["SKILL.md"]}',
    '{"helper": {}}',
    '{"helper": {"SKILL.md": "not a digest"}}',
    '{"helper": {"SKILL.md": 1}}',
    '{"helper": {"SKILL.md": "' + "a" * 65 + '"}}',
    '{"helper": {"../SKILL.md": "' + "a" * 64 + '"}}',
    '{"helper": {"./SKILL.md": "' + "a" * 64 + '"}}',
    '{"helper": {"tests//SKILL.md": "' + "a" * 64 + '"}}',
    '{"helper": {"tests\\\\SKILL.md": "' + "a" * 64 + '"}}',
])
def test_previous_skill_inventories_rejects_invalid_releases(tmp_path, contents, where):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    if where == "fragment":
        path = _add_release_file(skill, _FRAGMENTS / "broken.json", contents)
    else:
        path = _add_release_file(skill, _LEDGER, f'{{"broken": {contents}}}')
    with pytest.raises(ValueError, match=rf"{re.escape(path.name)}: invalid release inventory"):
        skills.previous_skill_inventories(skill)


@pytest.mark.parametrize("contents", ["[]", '{" ": {"helper": {"SKILL.md": "' + "a" * 64 + '"}}}'])
def test_previous_skill_inventories_rejects_invalid_legacy_file(tmp_path, contents):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    _add_release_file(skill, _LEDGER, contents)
    with pytest.raises(ValueError, match=r"skill_releases\.json: invalid release inventory"):
        skills.previous_skill_inventories(skill)


def test_previous_skill_inventories_rejects_two_ledgers(tmp_path):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    _add_release_file(skill, _LEDGER, "{}")
    _add_release_file(skill, Path("another/defaults/skill_releases.json"), "{}")
    with pytest.raises(ValueError, match="ambiguous release inventory"):
        skills.previous_skill_inventories(skill)


def test_previous_skill_inventories_lists_the_ledger_first_and_sorts_fragments(tmp_path):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    release = json.dumps({skill.name: skills.skill_inventory(skill)})
    for name in ("c", "a", "b"):
        _add_release_file(skill, _FRAGMENTS / f"{name}.json", release)
    _add_release_file(skill, _LEDGER, f'{{"z": {release}, "y": {release}}}')
    assert list(skills.previous_skill_inventories(skill)) == ["z", "y", "a", "b", "c"]


def test_previous_skill_inventories_rejects_missing_fragment(tmp_path):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    contents = json.dumps({skill.name: skills.skill_inventory(skill)})
    path = _add_release_file(skill, _FRAGMENTS / "missing.json", contents)
    path.unlink()
    with pytest.raises(ValueError, match=r"missing\.json: invalid release inventory"):
        skills.previous_skill_inventories(skill)


@pytest.mark.parametrize("symlink", ["ledger", "fragment", "fragment-directory", "defaults-directory"])
def test_previous_skill_inventories_rejects_symlinked_release_files(tmp_path, symlink):
    from tests.test_defaults_upgrade import _plugin

    skill = skills.PluginSkill(_plugin(tmp_path), "helper", None, True)
    release = {skill.name: skills.skill_inventory(skill)}
    if symlink == "ledger":
        link = _add_release_file(skill, _LEDGER, json.dumps({"release": release}))
    else:
        link = _add_release_file(skill, _FRAGMENTS / "release.json", json.dumps(release))
        if symlink == "fragment-directory":
            link = link.parent
        elif symlink == "defaults-directory":
            link = link.parent.parent
    assert skills.previous_skill_inventories(skill) == {"release": release[skill.name]}
    is_dir = link.is_dir()
    target = link.rename(tmp_path / "outside")
    link.symlink_to(target, target_is_directory=is_dir)
    with pytest.raises(ValueError, match="invalid release inventory"):
        skills.previous_skill_inventories(skill)


@pytest.mark.asyncio
async def test_successive_upgrades_same_defaults_version_each_notify_once(tmp_path, monkeypatch):
    from tests.test_defaults_upgrade import _plugin

    candidate = _plugin(tmp_path)
    candidate.manifest.version = "1.0"
    skill = skills.PluginSkill(candidate, "helper", None, True)
    home = tmp_path / "home"
    skills.install_skill(home, skill)
    initial = skills.skill_inventory(skill)
    _add_release_file(skill, _LEDGER, json.dumps({"initial": {skill.name: initial}}))
    assert skills.previous_skill_inventories(skill) == {"initial": initial}
    recorded = {"initial": initial}
    events, sent = [], []
    async def event(name, **fields):
        events.append((name, fields))
    async def send(channel, text, *, final):
        sent.append((channel, text, final))
    monkeypatch.setattr("mimir.event_logger.log_event", event)
    # Legacy version-keyed markers must not suppress even the first target.
    legacy = home / ".mimir/plugin-skill-upgrades" / skill.dirname / "1.0"
    legacy.mkdir(parents=True)
    for kind in ("event", "alert"):
        (legacy / kind).touch()
    for index in (1, 2):
        source = tmp_path / "sample/skills/helper/SKILL.md"
        source.write_text(f"release {index}\n")
        name = f"release-{index}"
        recorded[name] = skills.skill_inventory(skill)
        _add_release_file(skill, _FRAGMENTS / f"{name}.json", json.dumps({skill.name: recorded[name]}))
        assert skills.previous_skill_inventories(skill) == recorded
        assert candidate.manifest.defaults["version"] == "1.0"
        assert skills.skill_state(home, skill) == "upgrade available"
        for _ in range(3):
            await skills.notify_skill_upgrades(home, (candidate,), "alerts", send)
        assert len(events) == len(sent) == index
        assert events[-1] == ("plugin_skill_upgrade_available", {
            "skill": skill.label, "version": "1.0", "target_release": f"release-{index}",
        })
        assert sent[-1] == ("alerts", f"Plugin skill upgrade available: {skill.label}. "
                            f"Run `{skills.upgrade_command(skill)}` to apply it (backup kept).", True)
        skills.install_skill(home, skill, restore=True)
        assert skills.skill_state(home, skill) == "installed"
        await skills.notify_skill_upgrades(home, (candidate,), "alerts", send)
        assert len(events) == len(sent) == index
