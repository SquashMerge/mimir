"""Cultivate owns the coding skills; core retains its Chainlink tracker."""

from __future__ import annotations

from dataclasses import asdict
import importlib.util
import json
from pathlib import Path
import re
import tomllib

import pytest

from mimir.chat_skills import ChatSkillError, ChatSkillInvocation, ChatSkillRegistry
from mimir.config import Config
from mimir.plugins.defaults import plugin_default_files, seed_plugin_defaults
from mimir.plugins.discovery import enabled_plugins
from mimir.plugins.skills import install_skill, selected_skills, skill_inventory, skills_for_candidates
from mimir.skill_catalog import load_skill


ROOT = Path(__file__).resolve().parents[3]
SKILLS = ROOT / "plugins/cultivate/mimir_cultivate/defaults/skills"
NAMES = {
    "github-poller", "github-ci-watch", "chainlink-orchestrator",
    "worklink-tool-pins", "github", "review", "tracker-poller",
}
DEFAULTS = {"chainlink-orchestrator", "worklink-tool-pins"}
GITHUB_POLLER_RELEASE = "2565-verified-ci-repair-notice-settlement"
CI_WATCH_RELEASE = "2466-worklink-trigger-priority"
TRACKER_POLLER_RELEASE = "2410-tracker-filing-refusals"
ORCHESTRATOR_RELEASE = "2521-pr-drain-ledger-contention"
REVIEW_RELEASE = "2389-auto-review-per-head"

# The identity cleanup from #2024 is integrated; no exceptions are allowed.
IDENTITY_EXCEPTIONS: dict[str, set[str]] = {}


@pytest.mark.parametrize("literal", ["--repo jasoncarreira/mimir", "--repo SquashMerge/mimir", "mimir-carreira"])
def test_shipped_repository_guard_rejects_mutation(tmp_path, monkeypatch, literal):
    skills = tmp_path / "skills"
    review = skills / "review" / "SKILL.md"
    review.parent.mkdir(parents=True)
    review.write_text((SKILLS / "review" / "SKILL.md").read_text())
    monkeypatch.setattr(__import__(__name__, fromlist=["SKILLS"]), "SKILLS", skills)
    test_shipped_skills_do_not_pin_repository_or_identity()
    with review.open("a") as stream:
        stream.write(f"\ngh pr review <num> {literal}\n")
    with pytest.raises(AssertionError, match="skills/review/SKILL.md"):
        test_shipped_skills_do_not_pin_repository_or_identity()


@pytest.mark.parametrize(
    "name", ["review", "github-poller", "github", "github-ci-watch", "tracker-poller"]
)
def test_current_repository_skill_release_hash(name):
    import hashlib

    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    version = {
        "github-poller": GITHUB_POLLER_RELEASE,
        "review": REVIEW_RELEASE,
        "tracker-poller": TRACKER_POLLER_RELEASE,
        "github-ci-watch": CI_WATCH_RELEASE,
    }.get(name, "0.9.10-2025")
    expected = releases[version][name]["SKILL.md"]
    actual = hashlib.sha256((SKILLS / name / "SKILL.md").read_bytes()).hexdigest()
    assert actual == expected, f"{name}/SKILL.md: actual sha256={actual}"


def test_review_skill_own_pr_findings_use_conversation_comment():
    text = (SKILLS / "review/SKILL.md").read_text()
    own_pr = text.split("### Operator-requested review of your own PR\n", 1)[1].split("\nWhen the trigger", 1)[0]
    assert "`pr_comment`" in own_pr
    assert "not `pr_submit_review` or `pr_inline_review_comment`" in own_pr
    assert "Do not escalate" in own_pr
    assert "`unsupported_operation`" in own_pr


@pytest.mark.parametrize("relative", [
    "scripts/poller.py", "tests/test_github_poller_auto_review.py",
    "tests/test_github_poller_pr_pushes.py",
    "tests/test_github_poller_withhold.py", "tests/test_github_poller_issue_notices.py",
    "tests/test_github_poller_ci_failures.py",
    "tests/test_github_poller_own_feedback.py", "tests/test_github_poller_remediation_scope.py",
    "tests/test_github_poller_mergeability.py",
])
def test_current_github_poller_release_hash(relative):
    import hashlib

    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    expected = releases[GITHUB_POLLER_RELEASE]["github-poller"][relative]
    actual = hashlib.sha256((SKILLS / "github-poller" / relative).read_bytes()).hexdigest()
    assert actual == expected, f"{relative}: actual sha256={actual}"


def test_current_github_poller_release_inventory_is_complete():
    # Historical inventories are upgrade evidence, not mutable current hashes.
    # Pin the current release explicitly and compare the whole packaged tree so
    # new files and changed tests cannot silently fall outside the hash guards.
    [candidate] = enabled_plugins(enable="cultivate")
    [skill] = [item for item in skills_for_candidates((candidate,))
               if item.name == "github-poller"]
    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    actual = skill_inventory(skill)
    expected = releases.get(GITHUB_POLLER_RELEASE, {}).get("github-poller")
    assert actual == expected, "Current github-poller inventory:\n" + json.dumps(actual, indent=2)
    assert next(key for key in reversed(releases) if "github-poller" in releases[key]) == GITHUB_POLLER_RELEASE


@pytest.mark.parametrize("name", ["github-poller", "github-ci-watch"])
def test_history_file_defaults_are_released_for_both_pollers(name):
    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    skills = skills_for_candidates(enabled_plugins(enable="cultivate"))
    for skill in skills:
        if skill.name != name:
            continue
        # Keep historical release evidence intact; each poller can advance
        # independently after the shared history-file release.
        release = {
            "github-poller": GITHUB_POLLER_RELEASE,
            "github-ci-watch": CI_WATCH_RELEASE,
        }[skill.name]
        actual = skill_inventory(skill)
        assert actual == releases[release][skill.name], (
            f"Current {skill.name} inventory:\n" + json.dumps(actual, indent=2)
        )
        capabilities = json.loads((SKILLS / skill.name / "pollers.json").read_text())["pollers"][0]["authority"]["capabilities"]
        assert {"repo_restore_file", "repo_file_at_revision"} <= set(capabilities)


def test_github_poller_delete_guidance_and_capability():
    text = (SKILLS / "github-poller/SKILL.md").read_text()
    assert "Do not delete files with `repo_delete_paths`" in text
    assert "Exact-head review checkouts are disposable" in text
    manifest = json.loads((SKILLS / "github-poller/pollers.json").read_text())
    assert "repo_delete_paths" in manifest["pollers"][0]["authority"]["capabilities"]


def test_github_poller_attach_only_requires_a_current_job():
    text = " ".join((SKILLS / "github-poller/SKILL.md").read_text().split())
    assert 'Use `decision: "attach_only"` only when a Worklink job is currently running for the PR' in text
    assert (
        'If it is deferred because no Worklink job owns the PR, settle the same candidate with '
        '`decision: "code_change"` and the `requested_changes`'
    ) in text


def test_ci_remediation_guidance_reports_unrelated_failures():
    from mimir_cultivate.repository import repo_checkout, repo_diff

    for text in (
        (SKILLS / "github-ci-watch/SKILL.md").read_text(),
        (SKILLS / "github-poller/SKILL.md").read_text(),
        repo_diff.description,
    ):
        text = " ".join(text.split())
        assert "failing test or an imported module is in the" in text
        assert "report the unrelated" in text
        assert "leave the PR unchanged" in text
    assert "report unrelated failures" in repo_checkout.description


@pytest.mark.parametrize("name", ["github-poller", "github-ci-watch"])
def test_rust_remediation_uses_focused_suite(name):
    text = " ".join((SKILLS / name / "SKILL.md").read_text().split())
    assert 'suite="focused"' in text
    assert "cargo nextest run --locked" in text
    assert "without the heavy lease" in text
    assert "./tools/verify" in text
    assert "shell `cargo test`" in text
    assert "src/lib.rs::<module::path::test_name>" in text
    assert "failing test names CI reports" in text
    assert "`#[path]`-mounted modules" in text


def test_current_tracker_poller_release_inventory_is_complete():
    [candidate] = enabled_plugins(enable="cultivate")
    [skill] = [item for item in skills_for_candidates((candidate,))
               if item.name == "tracker-poller"]
    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    assert skill_inventory(skill) == releases[TRACKER_POLLER_RELEASE]["tracker-poller"]


def test_tracker_poller_skill_publication_guidance() -> None:
    text = (SKILLS / "tracker-poller/SKILL.md").read_text(encoding="utf-8")
    assert "acceptance criteria for the change and its tests" in text
    assert "never for publication" in text
    assert "Worklink commits, pushes and opens the PR after its gate" in text
    assert "adds the tracker closing line" in text
    assert "Worklink notes" in text and "`.worklink-pr-body.md`" in text
    assert "do not make them checklist items" in text


def test_worklink_ready_queue_receives_configured_lock_claimant():
    manifest = json.loads((SKILLS / "chainlink-orchestrator/pollers.json").read_text())
    [queue] = [poller for poller in manifest["pollers"] if poller["name"] == "worklink-ready-queue"]
    assert "MIMIR_WORKLINK_AGENT_ID" in queue["pass_env"]


def test_current_chainlink_orchestrator_release_inventory_is_complete():
    [candidate] = enabled_plugins(enable="cultivate")
    [skill] = [item for item in skills_for_candidates((candidate,))
               if item.name == "chainlink-orchestrator"]
    releases = json.loads((SKILLS.parent / "skill_releases.json").read_text())
    assert skill_inventory(skill) == releases[ORCHESTRATOR_RELEASE]["chainlink-orchestrator"]
    assert next(key for key in reversed(releases) if "chainlink-orchestrator" in releases[key]) == ORCHESTRATOR_RELEASE
    # The historical 2236 aggregate release repeated this unchanged inventory.
    # Preserve that upgrade evidence while advancing the current release.
    assert releases["1.0.0rc8-2236"]["chainlink-orchestrator"] == releases["2216-empty-ready-queue"]["chainlink-orchestrator"]


# The guard scans the shipped defaults, not test fixtures or cache files.


def test_shipped_skills_do_not_pin_repository_or_identity() -> None:
    root = SKILLS.parent
    observed_exceptions: dict[str, set[str]] = {}
    for path in root.rglob("*"):
        if not path.is_file() or {"tests", "__pycache__", ".pytest_cache"}.intersection(path.relative_to(root).parts):
            continue
        relative = path.relative_to(root).as_posix()
        for line in path.read_text(encoding="utf-8").splitlines():
            for owner in ("jasoncarreira/", "SquashMerge/"):
                assert owner not in line, f"{relative}: {line}"
            if "mimir-carreira" in line:
                assert line in IDENTITY_EXCEPTIONS.get(relative, set()), f"{relative}: {line}"
                assert line not in observed_exceptions.setdefault(relative, set()), f"{relative}: duplicate {line}"
                observed_exceptions[relative].add(line)
    assert observed_exceptions == IDENTITY_EXCEPTIONS


def test_selected_provider_seeds_only_its_coding_skills() -> None:
    [candidate] = enabled_plugins(enable="cultivate")
    manifest = tomllib.loads((ROOT / "plugins/cultivate/mimir-plugin.toml").read_text())
    assert {Path(path).name for path in manifest["defaults"]["skills"]} == DEFAULTS
    assert {Path(entry["path"]).name for entry in manifest["optional"]["skills"]} == NAMES - DEFAULTS
    files = plugin_default_files(candidate)
    for name in DEFAULTS:
        assert files[Path("skills") / f"cultivate-{name}" / "SKILL.md"] == (
            SKILLS / name / "SKILL.md"
        ).read_text()
    assert Path("skills/cultivate-chainlink/SKILL.md") not in files
    assert (ROOT / "mimir/skills/chainlink/SKILL.md").is_file()
    for name in NAMES:
        assert not (ROOT / "mimir/optional-skills" / name / "SKILL.md").exists()
    for name in ("github", "review"):
        assert not (ROOT / "mimir/skills" / name / "SKILL.md").exists()


def test_unselected_provider_has_no_defaults() -> None:
    assert enabled_plugins(enable="") == ()


def test_moved_poller_resources_are_inventoried() -> None:
    [candidate] = enabled_plugins(enable="cultivate")
    files = plugin_default_files(candidate)
    for name in DEFAULTS:
        prefix = Path("skills") / f"cultivate-{name}"
        assert (SKILLS / name / "pollers.json").is_file()
        assert (SKILLS / name / "scripts/poller.py").is_file()
        assert prefix / "pollers.json" in files
        assert prefix / "scripts/poller.py" in files


def test_selected_home_catalog_commands_and_documented_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    [candidate] = enabled_plugins(enable="cultivate")
    home = tmp_path / "home"
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("MIMIR_CLAUDE_OAUTH_CREDENTIALS", "")
    monkeypatch.setenv("MIMIR_CHAT_SKILLS_ENABLED", "true")
    monkeypatch.setenv(
        "MIMIR_CHAT_SKILL_ALLOWLIST",
        ",".join(f"cultivate-{name}" for name in sorted(NAMES)),
    )

    created = seed_plugin_defaults(home, selected=(candidate,))
    assert not (home / "skills/cultivate-github-poller").exists()
    for skill in selected_skills():
        if not skill.default:
            install_skill(home, skill)
    registry = ChatSkillRegistry.from_config(Config.from_env())
    assert {skill.command for skill in registry.list_discoverable()} == {
        f"/cultivate-{name}" for name in NAMES
    }
    for name in NAMES:
        source = SKILLS / name
        installed = home / "skills" / f"cultivate-{name}"
        if name in DEFAULTS:
            assert created[f"skills/cultivate-{name}/SKILL.md"] == "created"
        assert installed.joinpath("SKILL.md").read_bytes() == source.joinpath("SKILL.md").read_bytes()
        assert load_skill(installed).name == f"cultivate-{name}"
        if name not in {"github", "review"}:
            text = source.joinpath("SKILL.md").read_text(encoding="utf-8")
            assert f"plugins/cultivate/mimir_cultivate/defaults/skills/{name}/" in text
            assert f"<home>/skills/cultivate-{name}/" in text
            assert installed.joinpath("pollers.json").is_file()
            assert installed.joinpath("scripts/poller.py").is_file()
            documented_tests = re.findall(r"pytest -q ([^\s`]+)", text)
            assert documented_tests, name
            assert all((ROOT / path).exists() for path in documented_tests)

    review = registry.resolve_post_content("/cultivate-review 42")
    assert isinstance(review, ChatSkillInvocation)
    assert review.name == "cultivate-review"
    block = registry.prompt_block_for_invocation(asdict(review))
    assert block is not None and "submit via" in block
    assert isinstance(registry.resolve_post_content("/review 42"), ChatSkillError)
    assert (ROOT / "mimir/skills/chainlink/SKILL.md").is_file()


def test_selected_home_github_poller_skills_load_on_demand(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    from mimir.access_control import _trigger_service_read_target_is_allowed
    from mimir.models import AgentEvent
    from mimir.pollers import discover_pollers
    from mimir.prompts import build_turn_prompt

    [candidate] = enabled_plugins(enable="cultivate")
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    home = tmp_path / "home"
    seed_plugin_defaults(home, selected=(candidate,))
    for skill in selected_skills():
        if not skill.default:
            install_skill(home, skill)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("GITHUB_REPOS", "owner/repo")
    policy = Config.from_env().plugin_manager.policy
    registered = next(
        config for config in discover_pollers(home / "skills", policy=policy)
        if config.name == "github-activity"
    )
    service = registered.resolved_authority()
    assert "read_file" in service.capabilities
    script = SKILLS / "github-poller/scripts/poller.py"
    spec = importlib.util.spec_from_file_location("cultivate_github_poller_defaults", script)
    assert spec is not None and spec.loader is not None
    poller = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(poller)

    poller._emit("Review this pull request", event_type="pr_opened")
    emitted = json.loads(capsys.readouterr().out)
    prompt = build_turn_prompt(AgentEvent(
        trigger="poller", channel_id="poller:github-activity", content=emitted["prompt"],
    ))
    for name in ("github-poller", "review"):
        path = f"/skills/cultivate-{name}/SKILL.md"
        assert f"`{path}`" in prompt
        assert _trigger_service_read_target_is_allowed(
            service, "read_file", {"file_path": path},
        )
        assert (home / path.lstrip("/")).read_bytes() == (SKILLS / name / "SKILL.md").read_bytes()
        assert (home / path.lstrip("/")).read_text() not in prompt


def test_service_review_skill_checks_out_before_every_pr_read():
    skill = (SKILLS / "review/SKILL.md").read_text(encoding="utf-8")
    assert "Full test suite passes" not in skill
    assert "CI is the" in skill and "full-suite evidence" in skill
    assert "diff-related selectors" in skill and "pr_checks" in skill
    steps = skill.split("### Service turns: checkout", 1)[1].split("### 1. Get PR context", 1)[0]
    assert steps.index("repo_checkout(repository, pull_request)") < steps.index("pr_metadata")
    assert steps.index("pr_metadata") < steps.index("pr_diff") < steps.index("pr_submit_review")
    assert steps.index("pr_submit_review") < steps.index("repo_cleanup(repository, pull_request)")
