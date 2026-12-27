"""Staging copies must never participate in built-in skill discovery."""

from __future__ import annotations

import json
import os
import threading
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from deepagents.backends.filesystem import FilesystemBackend
from deepagents.backends.protocol import LsResult

from mimir import access_control, read_policy, readonly_backend
from mimir.readonly_backend import FileToolRouter, WriteGuardBackend
from mimir.skill_defs import installed_skill_names, is_builtin_skill_staging
from mimir.skill_visibility import SeedFilteredSkillsMiddleware, _StagingFilteredSkillBackend


@pytest.fixture
def skill_home(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    for root, directory, name, marker in (
        (".mimir_builtin_skills", "demo", "demo", "BUILTIN"),
        (".mimir_builtin_skills", "stale.tmp", "stale", "STAGING"),
        ("skills", "demo", "demo", "OPERATOR"),
    ):
        skill = tmp_path / root / directory
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: {marker}\n"
            f"requires_extras: [{marker.lower()}]\n"
            f"env:\n  required:\n    - name: {marker}_KEY\n"
            "success_criteria:\n  any_of:\n    - tool_call: {name: send_message}\n"
            f"---\n\n{marker} instructions.\n"
        )
        (skill / "dockerfile.fragment").write_text(f"RUN echo {marker}")
        (skill / "pollers.json").write_text(json.dumps({"pollers": [{
            "name": f"{marker.lower()}-watch",
            "command": "echo test",
            "cron": "*/15 * * * *",
            "pass_env": [f"{marker}_KEY"],
        }]}))
    return tmp_path


@pytest.mark.parametrize("path, expected", [
    ("/home/.mimir_builtin_skills/demo.tmp", True),
    ("/.mimir_builtin_skills/demo.tmp/nested/SKILL.md", True),
    (".mimir_builtin_skills/demo.tmp/SKILL.md", True),
    ("/home/.mimir_builtin_skills/demo/SKILL.md", False),
    ("/home/skills/operator.tmp/SKILL.md", False),
    ("/home/.mimir_builtin_skills/demo/tmp/SKILL.md", False),
    ("/home/.mimir_builtin_skills/demo.tmp-backup/SKILL.md", False),
])
def test_builtin_staging_boundary(path, expected):
    assert is_builtin_skill_staging(Path(path)) is expected


def test_builtin_staging_not_in_installed_names(skill_home):
    assert installed_skill_names(skill_home) == ["demo"]


def test_builtin_staging_not_in_poller_resolution(skill_home):
    from mimir.skill_resolver import find_skill_for_channel

    roots = [skill_home / "skills", skill_home / ".mimir_builtin_skills"]
    assert find_skill_for_channel("poller:staging-watch", roots) is None
    assert find_skill_for_channel("poller:operator-watch", roots) == (
        "demo", "OPERATOR instructions.\n",
    )


def test_builtin_staging_not_in_outcomes(skill_home):
    from mimir.skill_outcomes import (
        _skill_from_read_path, _skill_roots, load_skill_success_criteria,
    )

    assert set(load_skill_success_criteria(skill_home)) == {"demo"}
    roots = _skill_roots(skill_home)
    path = ".mimir_builtin_skills/stale.tmp/SKILL.md"
    assert _skill_from_read_path(path, roots) is None
    assert _skill_from_read_path(str(skill_home / path), roots) is None


def test_builtin_staging_not_in_docker_inputs(skill_home):
    from mimir.scaffold_docker import collect_fragments, collect_required_env_vars

    fragments = collect_fragments(skill_home)
    assert [(f.skill_name, f.content) for f in fragments] == [
        ("demo", "RUN echo OPERATOR"),
    ]
    env = collect_required_env_vars(skill_home)
    assert "BUILTIN_KEY" in env and "OPERATOR_KEY" in env
    assert "STAGING_KEY" not in env


def test_builtin_staging_not_in_setup_or_extras(skill_home):
    from mimir.commands.setup import _skill_env_summary
    from mimir.skill_install import find_skill_path, required_extras

    summary = _skill_env_summary(skill_home)
    assert [skill["name"] for skill in summary] == ["demo"]
    assert summary[0]["required"][0]["name"] == "OPERATOR_KEY"
    assert required_extras(skill_home) == ["builtin", "operator"]
    assert find_skill_path(skill_home, "stale.tmp") is None
    assert find_skill_path(skill_home, "demo") == skill_home / "skills/demo"


def test_builtin_staging_not_in_catalogs(skill_home):
    from mimir.chat_skills import _load_effective_chat_skills
    from mimir.skill_catalog import load_catalog

    catalog = _load_effective_chat_skills(skill_home)
    assert set(catalog) == {"demo"}
    assert catalog["demo"].prompt_body == "OPERATOR instructions."
    assert [skill.name for skill in load_catalog(
        skill_home / ".mimir_builtin_skills",
    )] == ["demo"]


def test_builtin_staging_not_in_poller_discovery(skill_home):
    from mimir.pollers import discover_pollers

    found = discover_pollers(skill_home / ".mimir_builtin_skills")
    assert [poller.name for poller in found] == ["builtin-watch"]


@pytest.mark.parametrize("virtual", [False, True])
async def test_builtin_staging_never_parsed_by_deepagents(skill_home, caplog, virtual):
    backend = FilesystemBackend(root_dir=skill_home, virtual_mode=virtual)
    prefix = Path("/") if virtual else skill_home
    middleware = SeedFilteredSkillsMiddleware(
        backend=backend,
        sources=[str(prefix / ".mimir_builtin_skills"), str(prefix / "skills")],
        home=skill_home, policy=None,
    )
    for update in (
        middleware.before_agent({}, None, None),
        await middleware.abefore_agent({}, None, None),
    ):
        loaded = update["skills_metadata"]
        assert [(skill["name"], skill["description"]) for skill in loaded] == [
            ("demo", "OPERATOR"),
        ]
        assert update["skills_load_errors"] == []
    assert not any(".tmp/SKILL.md" in record.message for record in caplog.records)
    # Metadata from an older checkpoint must be purged too.
    checkpoint = {"skills_metadata": [*loaded, {
        "name": "stale", "path": str(prefix / ".mimir_builtin_skills/stale.tmp/SKILL.md"),
    }]}
    assert middleware.before_agent(checkpoint, None, None)["skills_metadata"] == loaded
    assert (await middleware.abefore_agent(checkpoint, None, None))["skills_metadata"] == loaded
    assert middleware.before_agent({"skills_metadata": loaded}, None, None) is None


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("obstacle", ["slow-entries", "slow-root", "busy-pool"])
async def test_skill_loader_keeps_complete_catalog(skill_home, monkeypatch, use_async, obstacle):
    source = skill_home / ".mimir_builtin_skills"
    names = [f"extra-{index}" for index in range(4)]
    for name in [*names, "withheld"]:
        directory = source / name
        directory.mkdir()
        (directory / "SKILL.md").write_text(f"---\nname: {name}\ndescription: {name}\n---\n")
    home_backend = WriteGuardBackend(skill_home, writable_dirs=["state"])
    home_backend._fs._ls_timeout_seconds = 60
    backend = FileToolRouter(default=home_backend, routes={})
    middleware = SeedFilteredSkillsMiddleware(
        backend=backend, sources=[str(source)], home=skill_home, policy=None,
    )
    clock = SimpleNamespace(now=100.0)
    real_check = read_policy.protected_read_result_reason
    checked = []
    provenance_source = Mock(wraps=access_control.protected_result_source)
    monkeypatch.setattr(access_control, "protected_result_source", provenance_source)

    def check(path, **kwargs):
        checked.append(path)
        if obstacle == "slow-root" and path == source:
            clock.now += 60
        if obstacle == "slow-entries" and path.parent == source:
            clock.now += 18
        if path == source / "withheld":
            return "protected_read_result"
        return real_check(path, **kwargs)

    if obstacle == "busy-pool":
        slots = threading.BoundedSemaphore(8)
        for _ in range(8):
            assert slots.acquire(blocking=False)
        # Model eight occupied workers without waiting on a real-clock timeout.
        acquire = Mock(side_effect=lambda *, timeout: slots.acquire(blocking=False))
        monkeypatch.setattr(readonly_backend, "_traversal_worker_slots", lambda root: SimpleNamespace(acquire=acquire))
    monkeypatch.setattr(readonly_backend, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)

    if use_async:
        update = await middleware.abefore_agent({}, None, None)
    else:
        update = middleware.before_agent({}, None, None)

    assert {source, *(source / name for name in ["demo", "stale.tmp", "withheld", *names])} <= set(checked)
    assert [(skill["name"], skill["description"]) for skill in update["skills_metadata"]] == [
        ("demo", "BUILTIN"), *((name, name) for name in names),
    ]
    assert update["skills_load_errors"] == []
    assert str(source) in [call.kwargs["resource_id"] for call in provenance_source.call_args_list]
    if obstacle == "busy-pool":
        acquire.assert_not_called()

    clock.now = 100.0
    listing = await backend.als(str(source)) if use_async else backend.ls(str(source))
    assert listing.error is None
    assert "listing is incomplete" in listing.incomplete_notice
    if obstacle == "busy-pool":
        acquire.assert_called_once_with(timeout=60)


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_skill_loader_omits_stale_link_without_load_error(skill_home, monkeypatch, caplog, use_async):
    source = skill_home / "skills"
    (source / "stale").symlink_to("removed-skill", target_is_directory=True)
    backend = FileToolRouter(default=WriteGuardBackend(skill_home, writable_dirs=["state"]), routes={})
    middleware = SeedFilteredSkillsMiddleware(
        backend=backend, sources=[str(source)], home=skill_home, policy=None,
    )
    denials = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denials)

    capture = read_policy.begin_read_policy_refusal_capture()
    try:
        update = await middleware.abefore_agent({}, None, None) if use_async else middleware.before_agent({}, None, None)
    finally:
        refusal = read_policy.end_read_policy_refusal_capture(capture)

    assert [(skill["name"], skill["description"]) for skill in update["skills_metadata"]] == [("demo", "OPERATOR")]
    assert update["skills_load_errors"] == []
    assert "Cannot load skills from" not in caplog.text
    assert refusal is None
    denials.assert_not_called()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "before_error", [("demo", "stale.tmp"), ("stale.tmp",), ()],
    ids=["usable-skill", "staging-only", "no-verified-entries"],
)
async def test_skill_loader_reports_listing_errors_with_verified_entries(
    skill_home, monkeypatch, caplog, use_async, before_error,
):
    source = skill_home / ".mimir_builtin_skills"
    backend = FileToolRouter(default=WriteGuardBackend(skill_home, writable_dirs=["state"]), routes={})
    middleware = SeedFilteredSkillsMiddleware(
        backend=backend, sources=[str(source)], home=skill_home, policy=None,
    )
    real_scandir = os.scandir

    def interrupted(entries):
        for entry in entries:
            if entry.name in before_error:
                yield entry
        raise OSError("directory scan interrupted")

    @contextmanager
    def scandir(path):
        with real_scandir(path) as entries:
            yield interrupted(entries) if Path(path) == source else entries

    monkeypatch.setattr(os, "scandir", scandir)
    if use_async:
        update = await middleware.abefore_agent({}, None, None)
    else:
        update = middleware.before_agent({}, None, None)

    assert [(skill["name"], skill["description"]) for skill in update["skills_metadata"]] == (
        [("demo", "BUILTIN")] if "demo" in before_error else []
    )
    warning = f"Cannot load skills from '{source}': Listing of '{source}' aborted: directory scan interrupted"
    assert update["skills_load_errors"] == [warning]
    assert warning in caplog.text


@pytest.mark.parametrize("structured", [False, True])
def test_builtin_staging_backend_retains_listing_errors_and_operator_tmp(structured):
    entries = [
        {"path": "/.mimir_builtin_skills/stale.tmp/", "is_dir": True},
        {"path": "/.mimir_builtin_skills/demo/", "is_dir": True},
        {"path": "/skills/operator.tmp/", "is_dir": True},
    ]
    result = LsResult(entries=entries) if structured else entries
    filtered = _StagingFilteredSkillBackend._filter(result)
    assert (filtered.entries if structured else filtered) == entries[1:]
    error = LsResult(error="fixture denied")
    assert _StagingFilteredSkillBackend._filter(error) is error


async def test_builtin_staging_does_not_invalidate_fingerprint(skill_home):
    from mimir.agent import Agent

    agent = Agent.__new__(Agent)
    agent._skill_fingerprint_executor = None
    agent._skill_fingerprint_cache = None
    sources = [str(skill_home / ".mimir_builtin_skills"), str(skill_home / "skills")]
    try:
        before = await agent._skill_catalog_fingerprint(sources)
        (skill_home / ".mimir_builtin_skills/stale.tmp/SKILL.md").write_text("changed")
        assert await agent._skill_catalog_fingerprint(sources) == before
    finally:
        agent._skill_fingerprint_executor.shutdown(wait=True)


def test_builtin_staging_not_a_skill_memory_load(skill_home):
    from mimir.tools.skill_memory_inject import _skill_from_path

    sources = (skill_home / ".mimir_builtin_skills", skill_home / "skills")
    assert _skill_from_path(
        str(skill_home / ".mimir_builtin_skills/stale.tmp/SKILL.md"), sources,
    ) is None
    assert _skill_from_path(str(skill_home / "skills/demo/SKILL.md"), sources) == "demo"
