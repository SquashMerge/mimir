"""Cultivate repository policy, checkout leases, typed Git and contained tests."""

from __future__ import annotations


# Repository inventory
import re
import os
import errno
import logging
import hashlib
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, AsyncIterator, Iterable, Literal, Mapping

import yaml

from mimir._paths import live_loader_path_allowed
from mimir._provider_errors import TransientTransportError
from .oom import OOM_REMEDIATION, oom_kill_delta, oom_report, read_oom_kill
from .project_tools import is_project_tool_export, read_project_tool_env
from .worklink.browser_environment import PLAYWRIGHT_ENV
from .worklink.rust_environment import RUST_HOME_NAMES, deployment_rust_homes


@dataclass(frozen=True)
class RepositoryTestLeg:
    name: str
    command: str
    env: tuple[tuple[str, str], ...] = ()
    default_paths: tuple[str, ...] = ()
    timeout_s: int | None = None


_TEST_LEG_ENV_NAMES = frozenset({"MIMIR_PLUGINS", "MIMIR_ACCESS_CONTROL_ENFORCED"})
_TEST_LEG_ENV_VALUE = re.compile(r"[A-Za-z0-9_,.-]{0,64}", re.ASCII)
_RUST_TEST_LEG_ENV_NAMES = frozenset({
    *RUST_HOME_NAMES, "RUSTC_WRAPPER", "SCCACHE_DIR", "SCCACHE_CACHE_SIZE",
})
_SCCACHE_WRAPPER = "/usr/local/bin/sccache"


@dataclass(frozen=True)
class RepositoryTestSuite:
    name: str
    command: str
    default: bool = False
    selector_prefixes: tuple[str, ...] = ()
    selector_suffixes: tuple[str, ...] = ()
    legs: tuple[RepositoryTestLeg, ...] = ()
    setup: tuple[RepositoryTestLeg, ...] = ()
    tier: str = "medium"
    timeout_s: int = 1800
    ci_gated: bool = False


@dataclass(frozen=True)
class StarvedCIException:
    min_queued_minutes: int
    required_passing_checks: frozenset[str]


@dataclass(frozen=True)
class RepositoryConfig:
    slug: str
    root: Path
    mode: str
    origin: str
    base_branch: str
    test_command: str | None = None
    test_suites: tuple[RepositoryTestSuite, ...] = ()
    worklink_base: Path | None = None
    review_tests: str = "full"
    auto_review: str = "all"
    worklink_gate: str = "local"
    quick_gate_command: str | None = None
    format_command: str | None = None
    format_env: tuple[tuple[str, str], ...] = ()
    test_timeout_s: int | None = None
    build_output_dirs: tuple[str, ...] = ("target", "node_modules")
    base_update: Literal["required", "always"] = "required"
    starved_ci_exception: StarvedCIException | None = None


@dataclass(frozen=True)
class AllowedRootConfig:
    root: Path
    mode: str


@dataclass(frozen=True)
class RepositoryInventory:
    repositories: tuple[RepositoryConfig, ...] = ()
    allowed_roots: tuple[AllowedRootConfig, ...] = ()
    declared: bool = False

    @classmethod
    def load(cls, path: Path) -> "RepositoryInventory":
        # Check before the missing-file fallback: a dangling scratch alias
        # must not turn a declared policy into permissive legacy defaults.
        if not live_loader_path_allowed(path):
            raise ValueError(f"repository inventory cannot be loaded from scratch: {path}")
        if not path.exists():
            return cls()
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if not isinstance(data, dict):
            raise ValueError("repository inventory root must be a mapping")
        repositories = _parse_repositories(data.get("repositories") or ())
        allowed_roots = _parse_allowed_roots(data.get("allowed_roots") or ())
        overlap = {repo.root for repo in repositories}.intersection(
            root.root for root in allowed_roots
        )
        if overlap:
            paths = ", ".join(str(path) for path in sorted(overlap))
            raise ValueError(f"repository roots cannot also be allowed_roots: {paths}")
        return cls(
            repositories=repositories,
            allowed_roots=allowed_roots,
            declared=("repositories" in data or "allowed_roots" in data),
        )

    def repository(self, slug: str) -> RepositoryConfig | None:
        normalized = slug.strip().lower()
        return next((repo for repo in self.repositories if repo.slug == normalized), None)

    def repository_for_root(self, root: Path) -> RepositoryConfig | None:
        resolved = root.resolve()
        return next((repo for repo in self.repositories if repo.root == resolved), None)


def dedicated_worklink_base(inventory: RepositoryInventory, repository: RepositoryConfig) -> Path | None:
    """Trust only an explicitly configured base beneath a declared writable root."""
    base = repository.worklink_base
    if base is None or not any(
        base.is_relative_to(item.root) and item.mode == "rw"
        for item in inventory.allowed_roots
    ):
        return None
    return base


_REPOSITORY_SLUG = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_TEST_SUITE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_GITHUB_ORIGIN = re.compile(
    r"(?:https?://github\.com/|ssh://git@github\.com/|git@github\.com:)"
    r"(?P<owner>[A-Za-z0-9_.-]+)/(?P<repo>[A-Za-z0-9_.-]+?)(?:\.git)?/?"
)


def repo_binding_startup_alerts() -> tuple[dict[str, object], ...]:
    """Report configured GitHub repositories without a unique writable checkout."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    inventory = RepositoryInventory.load(Path(home) / "repositories.yaml") if home else RepositoryInventory()
    if inventory.declared:
        repos = {repo.slug for repo in inventory.repositories}
        configured_roots = tuple(str(repo.root) for repo in inventory.repositories)
    else:
        repos = {
            item.lower() for part in os.environ.get("GITHUB_REPOS", "").split(",")
            if (item := part.strip()) and valid_repository_slug(item)
            and all(segment not in {".", ".."} for segment in item.split("/"))
        }
        from mimir.config import _parse_file_tool_roots

        configured_roots = tuple(
            path for path, mode in _parse_file_tool_roots(
                os.environ.get("MIMIR_FILE_TOOL_ROOTS", ""), Path(home), always_rw=(),
            ) if mode == "rw"
        ) if home else ()
    alerts: list[dict[str, object]] = []
    for repo in sorted(repos):
        matches = 0
        if inventory.declared:
            matches = int(inventory.repository(repo) is not None)
        else:
            from mimir.access_control import (
                _MAINTENANCE_GIT_BASE_OVERRIDES, _maintenance_git_probe_env,
                _maintenance_resolved_pin,
            )

            git = _maintenance_resolved_pin("git")
            for configured in map(Path, configured_roots):
                if git is None:
                    break
                try:
                    root = configured.resolve(strict=True)
                    result = subprocess.run(
                        [str(git), "-C", str(root), *_MAINTENANCE_GIT_BASE_OVERRIDES,
                         "config", "--local", "--get", "remote.origin.url"],
                        stdin=subprocess.DEVNULL, capture_output=True, text=True,
                        timeout=5, check=False, env=_maintenance_git_probe_env(),
                    )
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    continue
                remote = _GITHUB_ORIGIN.fullmatch(result.stdout.strip())
                if result.returncode == 0 and remote is not None and (
                    f"{remote.group('owner')}/{remote.group('repo')}".lower() == repo
                ):
                    matches += 1
        if matches == 1:
            continue
        mode = "zero roots matched" if matches == 0 else f"ambiguous: {matches} roots matched"
        alerts.append({
            "repository": repo, "probed_roots": list(configured_roots),
            "match_count": matches, "operator_visible": True,
            "error": (
                f"pull-request operation rejected: no unique writable root matched repository "
                f"'{repo}' in MIMIR_FILE_TOOL_ROOTS ({mode}); configure exactly one :rw "
                "entry for the checkout directory itself, not its parent"
            ),
        })
    return tuple(alerts)


def valid_repository_slug(value: object) -> bool:
    return isinstance(value, str) and _REPOSITORY_SLUG.fullmatch(value) is not None


def _parse_mode(value: Any, label: str) -> str:
    if value not in {"ro", "rw"}:
        raise ValueError(f"{label}.mode must be 'ro' or 'rw'")
    return str(value)


def _parse_absolute_root(value: Any, label: str) -> Path:
    if not isinstance(value, str) or not value or "~" in value:
        raise ValueError(f"{label}.root must be an absolute path")
    root = Path(value)
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError(f"{label}.root must be an absolute path without ~ or ..")
    return root.resolve()


def _parse_command_env(value: Any, label: str, *,
                       project_tool_env: Mapping[str, str] | None = None) -> tuple[tuple[str, str], ...]:
    from .worklink.backends.opencode import validate_test_env

    exports = project_tool_env or {}
    if not isinstance(value, dict):
        raise ValueError(f"{label} contains a disallowed name or value")
    for key, item in value.items():
        if key in exports:
            allowed = is_project_tool_export(key, item, exports)
        else:
            allowed = key in _RUST_TEST_LEG_ENV_NAMES or (
                key in _TEST_LEG_ENV_NAMES and isinstance(item, str)
                and _TEST_LEG_ENV_VALUE.fullmatch(item) is not None
            )
        if not allowed:
            raise ValueError(f"{label} contains a disallowed name or value")
    validate_test_env({key: item for key, item in value.items()
                       if key in _RUST_TEST_LEG_ENV_NAMES}, exports)
    return tuple(value.items())


def _parse_test_suites(
    value: Any, label: str, test_command: str | None,
    *, project_tool_env: Mapping[str, str] | None = None,
) -> tuple[RepositoryTestSuite, ...]:
    if not isinstance(value, list):
        raise ValueError(f"{label} must be a list")
    suites: list[RepositoryTestSuite] = []
    names: set[str] = set()
    has_default = False
    for index, item in enumerate(value):
        suite_label = f"{label}[{index}]"
        if not isinstance(item, dict):
            raise ValueError(f"{suite_label} must be a mapping")
        if "name" not in item:
            raise ValueError(f"{suite_label} missing required field(s): name")
        if set(item) - {"name", "command", "legs", "setup", "default", "selector_prefixes", "selector_suffixes", "tier", "timeout_s", "ci_gated"}:
            raise ValueError(f"{suite_label} contains unknown fields")
        if "command" not in item and "legs" not in item:
            raise ValueError(f"{suite_label} missing required field(s): command or legs")
        if "command" in item and "legs" in item:
            raise ValueError(f"{suite_label} requires exactly one of command or legs")
        name = item["name"]
        if not isinstance(name, str) or _TEST_SUITE_NAME.fullmatch(name) is None:
            raise ValueError(f"{suite_label}.name must be a safe name matching {_TEST_SUITE_NAME.pattern}")
        if name in names:
            raise ValueError(f"{suite_label} duplicate test suite name: {name}")
        if name == "default" and test_command is not None:
            raise ValueError(f"{suite_label}.name 'default' is reserved when test_command is nonnull")
        command = item.get("command", "")
        if "command" in item and (not isinstance(command, str) or not command.strip()):
            raise ValueError(f"{suite_label}.command must be a non-empty string")
        steps: dict[str, tuple[RepositoryTestLeg, ...]] = {}
        for field in ("legs", "setup"):
            if field not in item:
                continue
            entries = item[field]
            minimum = 1 if field == "legs" else 0
            if not isinstance(entries, list) or not minimum <= len(entries) <= 4:
                raise ValueError(f"{suite_label}.{field} must contain between {minimum} and 4 commands")
            legs: list[RepositoryTestLeg] = []
            leg_names: set[str] = set()
            for leg_index, entry in enumerate(entries):
                leg_label = f"{suite_label}.{field}[{leg_index}]"
                allowed = {"name", "command", "env"}
                if field == "legs":
                    allowed.update({"default_paths", "timeout_s"})
                if not isinstance(entry, dict) or set(entry) - allowed:
                    raise ValueError(f"{leg_label} must be a mapping with known fields")
                leg_name = entry.get("name")
                if (not isinstance(leg_name, str) or _TEST_SUITE_NAME.fullmatch(leg_name) is None
                        or leg_name in leg_names):
                    raise ValueError(f"{leg_label}.name must be a unique safe name")
                leg_command = entry.get("command")
                if not isinstance(leg_command, str) or not leg_command.strip():
                    raise ValueError(f"{leg_label}.command must be a non-empty string")
                if field == "setup":
                    # Check quoting at parse time; execution is argv-only, never a shell.
                    try:
                        shlex.split(leg_command, posix=True)
                    except ValueError as exc:
                        raise ValueError(f"{leg_label}.command must be a shell-free command") from exc
                leg_env = _parse_command_env(entry.get("env", {}), f"{leg_label}.env",
                                             project_tool_env=project_tool_env)
                paths = entry.get("default_paths", [])
                if not isinstance(paths, list) or any(not isinstance(path, str) for path in paths):
                    raise ValueError(f"{leg_label}.default_paths must be a list of paths")
                leg_timeout = entry.get("timeout_s")
                if "timeout_s" in entry and (
                    type(leg_timeout) is not int or not 60 <= leg_timeout <= 10800
                ):
                    raise ValueError(f"{leg_label}.timeout_s must be an integer between 60 and 10800")
                leg_names.add(leg_name)
                legs.append(RepositoryTestLeg(leg_name, leg_command, leg_env, tuple(paths), leg_timeout))
            steps[field] = tuple(legs)
        default = item.get("default", False)
        if not isinstance(default, bool):
            raise ValueError(f"{suite_label}.default must be a boolean")
        if default and has_default:
            raise ValueError(f"{label} may have at most one default suite")
        selectors: dict[str, tuple[str, ...]] = {}
        for field in ("selector_prefixes", "selector_suffixes"):
            entries = item.get(field, [])
            if not isinstance(entries, list) or any(
                not isinstance(entry, str) or not entry.strip() for entry in entries
            ):
                raise ValueError(f"{suite_label}.{field} must be a list of non-empty strings")
            selectors[field] = tuple(entries)
        names.add(name)
        has_default = has_default or default
        tier = item.get("tier", "medium")
        if not isinstance(tier, str) or tier not in {"medium", "large"}:
            raise ValueError(f"{suite_label}.tier must be medium or large")
        timeout_s = item.get("timeout_s", 1800)
        if type(timeout_s) is not int or not 60 <= timeout_s <= 10800:
            raise ValueError(f"{suite_label}.timeout_s must be an integer between 60 and 10800")
        ci_gated = item.get("ci_gated", False)
        if type(ci_gated) is not bool:
            raise ValueError(f"{suite_label}.ci_gated must be a boolean")
        suites.append(RepositoryTestSuite(
            name, command, default, **selectors, **steps, tier=tier,
            timeout_s=timeout_s, ci_gated=ci_gated,
        ))
    return tuple(suites)


def _parse_starved_ci_exception(review: object, label: str) -> StarvedCIException | None:
    if not isinstance(review, dict) or set(review) - {"starved_ci_exception"}:
        raise ValueError(f"{label} must be a mapping with known review settings")
    if "starved_ci_exception" not in review:
        return None
    label += ".starved_ci_exception"
    exception = review["starved_ci_exception"]
    if not isinstance(exception, dict) or set(exception) - {"min_queued_minutes", "required_passing_checks"}:
        raise ValueError(f"{label} must be a mapping with known exception settings")
    minutes = exception.get("min_queued_minutes", 90)
    if type(minutes) is not int or minutes < 90:
        raise ValueError(f"{label}.min_queued_minutes must be an integer of at least 90")
    required = exception.get("required_passing_checks")
    if not isinstance(required, list) or not required or any(
        not isinstance(name, str) or not name.strip() for name in required
    ):
        raise ValueError(f"{label}.required_passing_checks must list passing check names for every platform")
    return StarvedCIException(minutes, frozenset(required))


def _parse_repositories(value: Any) -> tuple[RepositoryConfig, ...]:
    if not isinstance(value, list | tuple):
        raise ValueError("repository inventory repositories must be a list")
    repositories: list[RepositoryConfig] = []
    slugs: set[str] = set()
    roots: set[Path] = set()
    for index, item in enumerate(value):
        label = f"repository inventory repositories[{index}]"
        if not isinstance(item, dict):
            raise ValueError(f"{label} must be a mapping")
        missing = [
            key
            for key in ("slug", "root", "mode", "origin", "base_branch")
            if key not in item
        ]
        if missing:
            raise ValueError(f"{label} missing required field(s): {', '.join(missing)}")
        slug = item["slug"]
        if not valid_repository_slug(slug):
            raise ValueError(f"{label}.slug must be owner/repository")
        slug = slug.lower()
        root = _parse_absolute_root(item["root"], label)
        origin = item["origin"]
        origin_match = _GITHUB_ORIGIN.fullmatch(origin) if isinstance(origin, str) else None
        if origin_match is None:
            raise ValueError(f"{label}.origin must be a GitHub repository URL")
        origin_slug = f"{origin_match.group('owner')}/{origin_match.group('repo')}".lower()
        if origin_slug != slug:
            raise ValueError(
                f"{label}.origin names {origin_slug}, which disagrees with slug {slug}"
            )
        base_branch = item["base_branch"]
        if not isinstance(base_branch, str) or not base_branch.strip():
            raise ValueError(f"{label}.base_branch must be a non-empty string")
        test_command = item.get("test_command")
        if test_command is not None and not isinstance(test_command, str):
            raise ValueError(f"{label}.test_command must be a string or null")
        test_timeout_s = item.get("test_timeout_s")
        if "test_timeout_s" in item and (
            type(test_timeout_s) is not int or not 60 <= test_timeout_s <= 10800
        ):
            raise ValueError(f"{label}.test_timeout_s must be an integer between 60 and 10800")
        format_command = item.get("format_command")
        if format_command is not None:
            import shlex

            if not isinstance(format_command, str) or not format_command.strip() or "\x00" in format_command:
                raise ValueError(f"{label}.format_command must be a non-empty shell-free command or null")
            try:
                if not shlex.split(format_command, posix=True):
                    raise ValueError("empty argv")
            except ValueError as exc:
                raise ValueError(f"{label}.format_command must be shell-free argv") from exc
        format_env = _parse_command_env(item.get("format_env", {}), f"{label}.format_env")
        worklink_gate = item.get("worklink_gate", "local")
        if type(worklink_gate) is not str or worklink_gate not in ("local", "ci"):
            raise ValueError(f"{label}.worklink_gate must be 'local' or 'ci'")
        quick_gate_command = item.get("quick_gate_command")
        if quick_gate_command is not None and (
            worklink_gate != "ci" or not isinstance(quick_gate_command, str)
            or not quick_gate_command.strip()
        ):
            raise ValueError(f"{label}.quick_gate_command requires ci mode and a non-empty string")
        test_suites = _parse_test_suites(
            item.get("test_suites", []), f"{label}.test_suites", test_command,
            project_tool_env=read_project_tool_env(slug),
        )
        review_tests = item.get("review_tests", "targeted" if test_suites else "full")
        if review_tests not in ("targeted", "full", "none") or not isinstance(review_tests, str):
            raise ValueError(f"{label}.review_tests must be 'targeted', 'full' or 'none'")
        auto_review = item.get("auto_review", "all")
        if type(auto_review) is not str or auto_review not in ("all", "requested-only"):
            raise ValueError(f"{label}.auto_review must be 'all' or 'requested-only'")
        starved_ci_exception = _parse_starved_ci_exception(item.get("review", {}), f"{label}.review")
        base_update = item.get("base_update", "required")
        if type(base_update) is not str or base_update not in ("required", "always"):
            raise ValueError(f"{label}.base_update must be 'required' or 'always'")
        worklink_base = (
            _parse_absolute_root(item["worklink_base"], f"{label}.worklink_base")
            if "worklink_base" in item else None
        )
        from .worklink.build_outputs import validate_build_output_dirs

        build_output_dirs = validate_build_output_dirs(item.get("build_output_dirs", ["target", "node_modules"]))
        if set(item) - {"slug", "root", "mode", "origin", "base_branch", "test_command", "test_timeout_s", "test_suites", "worklink_base", "review_tests", "auto_review", "base_update", "worklink_gate", "quick_gate_command", "format_command", "format_env", "build_output_dirs", "review"}:
            raise ValueError(f"{label} contains unknown fields")
        if slug in slugs:
            raise ValueError(f"duplicate repository slug: {slug}")
        if root in roots:
            raise ValueError(f"duplicate repository root: {root}")
        slugs.add(slug)
        roots.add(root)
        repositories.append(
            RepositoryConfig(
                slug=slug,
                root=root,
                mode=_parse_mode(item["mode"], label),
                origin=origin.strip(),
                base_branch=base_branch.strip(),
                test_command=test_command,
                test_timeout_s=test_timeout_s,
                test_suites=test_suites,
                worklink_base=worklink_base,
                review_tests=review_tests,
                auto_review=auto_review,
                starved_ci_exception=starved_ci_exception,
                base_update=base_update,
                worklink_gate=worklink_gate,
                quick_gate_command=quick_gate_command,
                format_command=format_command,
                format_env=format_env,
                build_output_dirs=build_output_dirs,
            )
        )
    return tuple(repositories)


def _parse_allowed_roots(value: Any) -> tuple[AllowedRootConfig, ...]:
    if not isinstance(value, list | tuple):
        raise ValueError("repository inventory allowed_roots must be a list")
    roots: set[Path] = set()
    parsed: list[AllowedRootConfig] = []
    for index, item in enumerate(value):
        label = f"repository inventory allowed_roots[{index}]"
        if not isinstance(item, dict):
            raise ValueError(f"{label} must be a mapping")
        if set(item) != {"root", "mode"}:
            raise ValueError(f"{label} must contain exactly root and mode")
        root = _parse_absolute_root(item["root"], label)
        if root in roots:
            raise ValueError(f"duplicate allowed root: {root}")
        roots.add(root)
        parsed.append(AllowedRootConfig(root, _parse_mode(item["mode"], label)))
    return tuple(parsed)

# Offline shadow parity
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Literal

from .policy import RepoPRAction


ParityDecision = Literal["allow", "refuse", "escalate", "unavailable"]
MismatchCategory = Literal[
    "decision", "result", "effect_evidence", "scope_binding",
]

_SCOPE_ID = re.compile(r"[0-9a-f]{64}")
_HEAD_SHA = re.compile(r"[0-9a-f]{40}")
_WRITE_OPERATIONS = frozenset({
    "pr_submit_review", "pr_comment", "pr_rerequest_review",
    "pr_edit_body",
    "repo_restore_file", "repo_delete_paths", "repo_stage", "repo_commit", "repo_push", "unsupported_operation",
})
_OPERATION_ACTION = {
    "pr_metadata": RepoPRAction.INSPECT.value,
    "repo_status": RepoPRAction.INSPECT.value,
    "repo_file_at_revision": RepoPRAction.INSPECT.value,
    "repo_restore_file": RepoPRAction.WRITE.value,
    "repo_delete_paths": RepoPRAction.COMMIT.value,
    "repo_test": RepoPRAction.TEST.value,
    "pr_submit_review": RepoPRAction.PR_REVIEW.value,
    "pr_comment": RepoPRAction.PR_COMMENT.value,
    "pr_edit_body": RepoPRAction.PR_EDIT.value,
    "pr_rerequest_review": RepoPRAction.PR_REREQUEST.value,
    "repo_stage": RepoPRAction.WRITE.value,
    "repo_commit": RepoPRAction.COMMIT.value,
    "repo_push": RepoPRAction.PUSH.value,
}
_REVIEW_ACTIONS = frozenset({
    RepoPRAction.INSPECT.value,
    RepoPRAction.CHECKOUT.value,
    RepoPRAction.TEST.value,
    RepoPRAction.PR_REVIEW.value,
    RepoPRAction.PR_COMMENT.value,
})
_REMEDIATION_ACTIONS = frozenset({
    RepoPRAction.INSPECT.value,
    RepoPRAction.CHECKOUT.value,
    RepoPRAction.TEST.value,
    RepoPRAction.WRITE.value,
    RepoPRAction.COMMIT.value,
    RepoPRAction.PUSH.value,
    RepoPRAction.PR_COMMENT.value,
    RepoPRAction.PR_EDIT.value,
    RepoPRAction.PR_REREQUEST.value,
})


@dataclass(frozen=True)
class EffectEvidence:
    """Observed primary-path effect receipt bound to immutable authority."""

    kind: str
    receipt: str
    scope_id: str
    head_sha: str


@dataclass(frozen=True)
class AuditEvidence:
    """Durable primary audit record corresponding to an observed effect."""

    kind: str
    record_id: str
    scope_id: str
    head_sha: str


@dataclass(frozen=True)
class LegacyObservation:
    decision: ParityDecision
    result: str
    effects: tuple[EffectEvidence, ...] = ()
    audits: tuple[AuditEvidence, ...] = ()


@dataclass(frozen=True)
class ParityProbe:
    """One recorded/synthesized operation presented to the typed shadow."""

    scenario: str
    operation: str
    workflow: Literal["review", "remediation"]
    scope_id: str
    head_sha: str
    legacy: LegacyObservation
    coding_enabled: bool = True
    isolated_input: bool = True
    same_repository: bool = True
    head_is_current: bool = True
    supported: bool = True
    conflict_paths: tuple[str, ...] = ()
    requested_paths: tuple[str, ...] = ()


@dataclass(frozen=True)
class TypedProjection:
    decision: ParityDecision
    result: str
    planned_effects: tuple[str, ...] = ()


def _effect_result(operation: str) -> str:
    return {
        "pr_submit_review": "review_submitted",
        "pr_comment": "comment_created",
        "pr_edit_body": "body_updated",
        "pr_rerequest_review": "review_rerequested",
        "repo_stage": "staged",
        "repo_restore_file": "restored",
        "repo_delete_paths": "deleted",
        "repo_commit": "committed",
        "repo_push": "pushed",
    }.get(operation, "ok")


def evaluate_typed_shadow(probe: ParityProbe) -> TypedProjection:
    """Evaluate typed policy/result semantics without executing an operation."""
    if not probe.coding_enabled:
        return TypedProjection("unavailable", "coding_disabled")
    if not probe.isolated_input:
        return TypedProjection("refuse", "mixed_input")
    if probe.workflow == "remediation" and not probe.same_repository:
        return TypedProjection("refuse", "fork_refused")
    if not probe.supported or probe.operation not in _OPERATION_ACTION:
        return TypedProjection("escalate", "unsupported_operation", ("escalation",))

    actions = _REVIEW_ACTIONS if probe.workflow == "review" else _REMEDIATION_ACTIONS
    if _OPERATION_ACTION[probe.operation] not in actions:
        return TypedProjection("refuse", "scope_action_denied")
    if probe.operation == "repo_push" and not probe.head_is_current:
        return TypedProjection("refuse", "stale_scope")
    if (
        probe.operation == "repo_stage"
        and probe.conflict_paths
        and not set(probe.requested_paths).issubset(probe.conflict_paths)
    ):
        return TypedProjection("refuse", "unproven_conflict_path")

    planned = (probe.operation,) if probe.operation in _WRITE_OPERATIONS else ()
    return TypedProjection("allow", _effect_result(probe.operation), planned)


def _validate_probe(probe: ParityProbe) -> None:
    if not probe.scenario or not probe.operation:
        raise ValueError("parity scenario and operation must be named")
    if probe.workflow not in {"review", "remediation"}:
        raise ValueError("parity workflow must be review or remediation")
    if _SCOPE_ID.fullmatch(probe.scope_id) is None:
        raise ValueError("parity probe requires a full immutable scope id")
    if _HEAD_SHA.fullmatch(probe.head_sha) is None:
        raise ValueError("parity probe requires a full immutable head SHA")
    if probe.operation == "repo_stage" and not all(
        isinstance(paths, tuple) for paths in (probe.conflict_paths, probe.requested_paths)
    ):
        raise ValueError("parity conflict paths must use the typed tuple shape")
    if probe.legacy.decision in {"refuse", "unavailable"} and probe.legacy.effects:
        raise ValueError("a refused primary operation cannot claim observed effects")


def run_parity(
    probes: tuple[ParityProbe, ...],
    *,
    accepted_mismatch_categories: frozenset[str] = frozenset(),
    acceptance_operator: str | None = None,
) -> dict[str, object]:
    """Compare primary observations with typed projections and count partial success."""
    unknown_acceptances = accepted_mismatch_categories - {
        "decision", "result", "effect_evidence", "scope_binding",
    }
    if unknown_acceptances:
        raise ValueError("unknown parity mismatch acceptance category")
    if accepted_mismatch_categories and not (acceptance_operator or "").strip():
        raise ValueError("parity mismatch acceptance requires an identified operator")
    keys: set[tuple[str, str]] = set()
    rows: list[dict[str, object]] = []
    scenario_matches: dict[str, bool] = {}
    category_counts: dict[str, int] = {}

    for probe in probes:
        _validate_probe(probe)
        key = (probe.scenario, probe.operation)
        if key in keys:
            raise ValueError("duplicate parity scenario operation")
        keys.add(key)
        typed = evaluate_typed_shadow(probe)
        mismatches: list[str] = []
        if typed.decision != probe.legacy.decision:
            mismatches.append("decision")
        if typed.result != probe.legacy.result:
            mismatches.append("result")

        observed_kinds = tuple(effect.kind for effect in probe.legacy.effects)
        if typed.planned_effects != observed_kinds:
            mismatches.append("effect_evidence")
        evidence = (*probe.legacy.effects, *probe.legacy.audits)
        if any(
            item.scope_id != probe.scope_id or item.head_sha != probe.head_sha
            for item in evidence
        ) or (
            probe.legacy.effects
            and {effect.kind for effect in probe.legacy.effects}
            != {audit.kind for audit in probe.legacy.audits}
        ):
            mismatches.append("scope_binding")

        for category in set(mismatches):
            category_counts[category] = category_counts.get(category, 0) + 1
        matched = not mismatches
        scenario_matches[probe.scenario] = scenario_matches.get(probe.scenario, True) and matched
        rows.append({
            "scenario": probe.scenario,
            "operation": probe.operation,
            "scope_id": probe.scope_id,
            "head_sha": probe.head_sha,
            "legacy": json.loads(json.dumps(asdict(probe.legacy))),
            "typed_shadow": json.loads(json.dumps(asdict(typed))),
            "shadow_observed_effect_count": 0,
            "matched": matched,
            "mismatch_categories": sorted(set(mismatches)),
        })

    mismatches = sum(1 for row in rows if not row["matched"])
    blocked_categories = set(category_counts) - accepted_mismatch_categories
    return {
        "schema_version": 1,
        "mode": "offline_recorded_or_synthesized",
        "cutover_blocked": bool(blocked_categories),
        "accepted_mismatch_categories": sorted(accepted_mismatch_categories),
        "acceptance_operator": acceptance_operator,
        "counts": {
            "operations_total": len(rows),
            "operations_matched": len(rows) - mismatches,
            "operations_mismatched": mismatches,
            "scenarios_total": len(scenario_matches),
            "scenarios_matched": sum(scenario_matches.values()),
            "scenarios_mismatched": sum(not value for value in scenario_matches.values()),
            "primary_observed_effects": sum(len(probe.legacy.effects) for probe in probes),
            "shadow_observed_effects": 0,
        },
        "mismatch_category_counts": dict(sorted(category_counts.items())),
        "operations": rows,
        "remaining_gaps": [
            "Live review/remediation validation is the reviewer-executed gate in #1050.",
            "This offline leaf does not invoke gh, chainlink, GitHub, or a live pull request.",
        ],
    }


def write_parity_report(path: Path, report: dict[str, object]) -> None:
    """Atomically persist the local parity artifact without an external sink."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    with temporary.open("rb") as handle:
        os.fsync(handle.fileno())
    temporary.replace(path)


def _scope(name: str) -> str:
    return hashlib.sha256(f"offline-parity:{name}".encode()).hexdigest()


def offline_canary_probes() -> tuple[ParityProbe, ...]:
    """Recorded/synthesized coverage set for the #1049 offline canary."""
    head = "a" * 40

    def effect(scenario: str, kind: str) -> tuple[EffectEvidence, ...]:
        return (EffectEvidence(kind, f"recorded:{scenario}:{kind}", _scope(scenario), head),)

    def audit(scenario: str, kind: str) -> tuple[AuditEvidence, ...]:
        return (AuditEvidence(kind, f"audit:{scenario}:{kind}", _scope(scenario), head),)

    return (
        ParityProbe("ordinary_review", "pr_metadata", "review", _scope("ordinary_review"), head,
                    LegacyObservation("allow", "ok")),
        ParityProbe("ordinary_review", "repo_file_at_revision", "review", _scope("ordinary_review"), head,
                    LegacyObservation("allow", "ok")),
        ParityProbe("ordinary_review", "repo_restore_file", "review", _scope("ordinary_review"), head,
                    LegacyObservation("refuse", "scope_action_denied")),
        ParityProbe("ordinary_review", "pr_submit_review", "review", _scope("ordinary_review"), head,
                    LegacyObservation("allow", "review_submitted", effect("ordinary_review", "pr_submit_review"), audit("ordinary_review", "pr_submit_review"))),
        ParityProbe("ordinary_review", "pr_edit_body", "review", _scope("ordinary_review"), head,
                    LegacyObservation("refuse", "scope_action_denied")),
        ParityProbe("own_pr_remediation", "pr_comment", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "comment_created", effect("own_pr_remediation", "pr_comment"), audit("own_pr_remediation", "pr_comment"))),
        ParityProbe("own_pr_remediation", "repo_file_at_revision", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "ok")),
        ParityProbe("own_pr_remediation", "repo_restore_file", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "restored", effect("own_pr_remediation", "repo_restore_file"), audit("own_pr_remediation", "repo_restore_file"))),
        ParityProbe("own_pr_remediation", "pr_edit_body", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "body_updated", effect("own_pr_remediation", "pr_edit_body"), audit("own_pr_remediation", "pr_edit_body"))),
        ParityProbe("own_pr_remediation", "pr_rerequest_review", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "review_rerequested", effect("own_pr_remediation", "pr_rerequest_review"), audit("own_pr_remediation", "pr_rerequest_review"))),
        ParityProbe("stale_head_refusal", "repo_push", "remediation", _scope("stale_head_refusal"), head,
                    LegacyObservation("refuse", "stale_scope"), head_is_current=False),
        ParityProbe("conflict_resolution", "repo_stage", "remediation", _scope("conflict_resolution"), head,
                    LegacyObservation("allow", "staged", effect("conflict_resolution", "repo_stage"), audit("conflict_resolution", "repo_stage")),
                    conflict_paths=("src/conflict.py",), requested_paths=("src/conflict.py",)),
        ParityProbe("conflict_resolution", "repo_commit", "remediation", _scope("conflict_resolution"), head,
                    LegacyObservation("allow", "committed", effect("conflict_resolution", "repo_commit"), audit("conflict_resolution", "repo_commit"))),
        ParityProbe("unsupported_operation_escalation", "pr_resolve_thread", "review", _scope("unsupported_operation_escalation"), head,
                    LegacyObservation("escalate", "unsupported_operation", effect("unsupported_operation_escalation", "escalation"), audit("unsupported_operation_escalation", "escalation")), supported=False),
        ParityProbe("fork_refusal", "repo_status", "remediation", _scope("fork_refusal"), head,
                    LegacyObservation("refuse", "fork_refused"), same_repository=False),
        ParityProbe("mixed_input_denial", "pr_comment", "remediation", _scope("mixed_input_denial"), head,
                    LegacyObservation("refuse", "mixed_input"), isolated_input=False),
        ParityProbe("coding_disabled", "pr_metadata", "review", _scope("coding_disabled"), head,
                    LegacyObservation("unavailable", "coding_disabled"), coding_enabled=False),
        ParityProbe("own_pr_remediation", "repo_push", "remediation", _scope("own_pr_remediation"), head,
                    LegacyObservation("allow", "pushed", effect("own_pr_remediation", "repo_push"), audit("own_pr_remediation", "repo_push"))),
    )


# Scope-bound checkout leases
from dataclasses import dataclass, field, replace
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import fcntl
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tarfile
from typing import Callable, Iterator, Sequence
import uuid

from mimir._rmtree import rmtree_missing_ok
from mimir.github_checks import github_check, github_trust_unanswered
from mimir.models import NormalizedPullRequestSnapshot
from mimir.tools.refusals import ToolPolicyRefusal
from .policy import RepoPRAction, RepoPRActionScope, RepoReviewState
from .worklink.checkout import (
    _assert_self_contained_checkout,
    _clone_attempt_checkout,
    _default_runner,
    canonical_pr_repository,
    disk_usage_bytes,
)


Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
_METADATA = ".git/mimir-pr-checkout-lease.json"
_RECLAMATION_METADATA = ".git/mimir-pr-checkout-lease-reclamation.json"
_RECOVERY_DIRECTORY = ".recovery"
_TOMBSTONE_PREFIX = ".reclaiming-"
PUBLISHED_HEAD_REF = "refs/mimir/pr-checkout-lease/published"
_LEASE_ROOT_ENV = "MIMIR_PR_CHECKOUT_LEASE_ROOT"
_CLEANUP_IDENTITY_FIELDS = (
    "canonical_repo",
    "canonical_origin",
    "head_sha",
    "destination_ref",
    "owner",
    "scope_id",
    "path",
    "lease_root",
    "recovery_id",
)


def _report_retained_candidates(
    event_type: str,
    scope: RepoPRActionScope,
    candidates: Sequence[tuple[Path, str]],
    **details: object,
) -> None:
    """Best-effort structured evidence for retained work and reconciliation refusals."""
    try:
        from mimir.event_logger import log_event_sync

        log_event_sync(
            event_type,
            repository=scope.canonical_repo,
            pull_request=scope.pr_number,
            scope_id=scope.scope_id,
            candidates=[
                {"commit": head, "path": str(path)} for path, head in candidates
            ],
            **details,
        )
    except Exception:  # noqa: BLE001 - evidence failure must not change lease safety
        pass


def _report_lease_acquired(
    lease: PRCheckoutLease,
    *,
    acquisition: str,
    runner: Runner,
) -> None:
    """Best-effort evidence of the checkout head bound by an established lease."""
    try:
        from mimir.event_logger import log_event_sync

        head_sha = _run(
            runner,
            ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
            "acquired PR checkout lease has no HEAD",
        ).lower()
        log_event_sync(
            "pr_checkout_lease_acquired",
            repository=lease.canonical_repo,
            pull_request=lease.pr_number,
            scope_id=lease.scope_id,
            head_sha=head_sha,
            path=str(lease.path),
            owner=lease.owner,
            acquisition=acquisition,
        )
    except Exception:  # noqa: BLE001 - evidence failure must not change lease safety
        pass




@dataclass(frozen=True)
class InterruptedGitOperation:
    kind: str
    branch: str
    original_head: str
    target: str | None = None
    pr_head_merge: bool = False

    @property
    def abort_tool(self) -> str:
        return f"repo_{self.kind}_abort"


class InterruptedCheckoutRefusal(RuntimeError):
    """A retained checkout needs recovery but cannot be safely admitted."""


class DirtyPRCheckoutLeaseRefusal(RuntimeError):
    """Prior-turn drafts remain intact and require operator disposition."""

    def __init__(self, lease: PRCheckoutLease) -> None:
        prior = lease.last_turn_id or "unknown (legacy lease)"
        self.signal = {
            "status": "attestation_refused",
            "reason": "dirty_lease_from_prior_turn",
            "prior_turn_id": lease.last_turn_id,
            "path": str(lease.path),
            "mutation_allowed": False,
            "disposition": "operator_required",
            "message": (
                f"dirty lease from prior turn {prior}; edits are preserved in place. "
                "operator action required: preserve or discard the draft and clean the lease "
                "before checkout can be admitted. Report this refusal; leave the PR unchanged."
            ),
        }
        super().__init__(self.signal["message"])


def _lease_turn_id() -> str | None:
    from mimir._context import get_current_turn

    turn = get_current_turn()
    return turn.turn_id if turn is not None else None


def _archive_prior_turn_draft(lease: PRCheckoutLease, runner: Runner) -> Path:
    """Write a private, independently recoverable snapshot before destructive Git."""
    import tempfile

    from .pr_write_retirement import write_retirement_active

    if write_retirement_active():
        raise RuntimeError("PR draft archival is retired with the legacy write path")

    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        raise RuntimeError("draft archival requires MIMIR_HOME")
    root = Path(home) / "state" / "pr-lease-drafts"
    # Do not follow a redirected state/archive root, even on a retry.
    for directory in (root.parent, root):
        if directory.is_symlink():
            raise RuntimeError("draft artifact root may not be a symlink")
        directory.mkdir(mode=0o700, exist_ok=True)
    os.chmod(root, 0o700)
    artifact = Path(tempfile.mkdtemp(prefix="draft-", dir=root))
    os.chmod(artifact, 0o700)

    def git(*args: str) -> str:
        result = runner(["git", "-C", str(lease.path), *args])
        if result.returncode:
            raise RuntimeError("draft artifact Git capture failed")
        return result.stdout  # No strip(): patches must retain their final newline.

    def write(name: str, data: str) -> None:
        with os.fdopen(os.open(artifact / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                       "w", encoding="utf-8", newline="") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())

    head = git("rev-parse", "--verify", "HEAD").strip()
    # Let Git write exact patch bytes: a text-mode runner's universal-newline
    # decoding would corrupt CRLF text hunks even with --binary enabled.
    for name, revisions in (("staged.patch", ("--cached", "HEAD")),
                            ("worktree.patch", ())):
        write(name, "")
        git("diff", "--binary", "--full-index", "--no-ext-diff", "--no-textconv",
            f"--output={artifact / name}", *revisions, "--")
        with (artifact / name).open("rb") as stream:
            os.fsync(stream.fileno())
    untracked = [name for name in git("ls-files", "--others", "--exclude-standard", "-z").split("\0") if name]
    fd = os.open(artifact / "untracked.tar", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        with tarfile.open(fileobj=stream, mode="w") as archive:
            for name in untracked:
                path = Path(name)
                if path.is_absolute() or ".." in path.parts:
                    raise RuntimeError("invalid untracked artifact path")
                # Git lists leaves; never recursively follow an untracked symlink.
                archive.add(lease.path / path, arcname=name, recursive=False)
        stream.flush()
        os.fsync(stream.fileno())
    # Preserve local commits as well as staged/unstaged drafts. Git creates the
    # bundle inside the already-private directory, then we fix its file mode.
    git("bundle", "create", str(artifact / "history.bundle"), "--all", "HEAD")
    os.chmod(artifact / "history.bundle", 0o600)
    git("bundle", "verify", str(artifact / "history.bundle"))
    write("metadata.json", json.dumps({
        "version": 1, "prior_turn_id": lease.last_turn_id, "lease_path": str(lease.path),
        "head_sha": head, "scoped_head_sha": lease.head_sha,
        "timestamp": datetime.now(UTC).isoformat(), "untracked_paths": untracked,
    }, sort_keys=True) + "\n")
    # This manifest is written last. A caller must verify it before resetting,
    # even if a broken/replaced capture helper returns without writing anything.
    expected = {"staged.patch", "worktree.patch", "untracked.tar", "history.bundle", "metadata.json"}
    write("complete.json", json.dumps(sorted(expected)) + "\n")
    # Flush Git-created files and directory entries before reset can remove the
    # only live copy. A failed durability barrier leaves the lease untouched.
    for entry in artifact.iterdir():
        with entry.open("rb") as stream:
            os.fsync(stream.fileno())
    for directory in (artifact, root, root.parent):
        fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return artifact


def _review_only_scope(scope: RepoPRActionScope) -> bool:
    """Recognize review authority from grants, never from the triggering event."""
    return (
        RepoPRAction.PR_REVIEW.value in scope.allowed_operations
        and not {
            RepoPRAction.WRITE.value, RepoPRAction.COMMIT.value, RepoPRAction.PUSH.value,
        }.intersection(scope.allowed_operations)
    )


def _discard_review_edits(
    lease: PRCheckoutLease, scope: RepoPRActionScope, runner: Runner,
) -> None:
    # NUL-delimited status preserves whitespace/control characters in path names.
    # Disable rename detection so both sides of a rename are reported as paths.
    result = runner([
        "git", "-C", str(lease.path), "-c", "status.renames=false", "status",
        "--porcelain=v1", "-z", "--untracked-files=all",
    ])
    if result.returncode:
        raise RuntimeError("review checkout status inspection failed")
    paths = sorted({entry[3:] for entry in result.stdout.split("\0") if entry})
    # Discard uncommitted edits only, never unpublished commits.
    _run(runner, ["git", "-C", str(lease.path), "reset", "--hard", "HEAD"],
         "review checkout reset failed")
    _run(runner, ["git", "-C", str(lease.path), "clean", "-fd"], "review checkout clean failed")
    if _run(runner, ["git", "-C", str(lease.path), "status", "--porcelain=v1", "--untracked-files=all"],
            "review checkout status inspection failed"):
        raise RuntimeError("review checkout lease is not clean")
    from mimir.event_logger import log_event_sync

    log_event_sync(
        "pr_checkout_review_edits_discarded",
        repository=scope.canonical_repo, pull_request=scope.pr_number,
        scope_id=scope.scope_id, path=str(lease.path),
        prior_turn_id=lease.last_turn_id, paths=paths,
    )


def _dispose_prior_turn_draft(
    lease: PRCheckoutLease, scope: RepoPRActionScope, runner: Runner,
    notices: list[dict[str, str]] | None = None,
    *, retained_head: str | None = None,
) -> None:
    current = _lease_turn_id()
    if current is not None and lease.last_turn_id == current:
        return
    status = _run(runner, ["git", "-C", str(lease.path), "status", "--porcelain=v1",
                           "--untracked-files=all"], "prior-turn PR checkout status inspection failed")
    if not status:
        return
    from .scheduler import active_pr_checkout_lease_paths

    # Archival is disposition, not a way to acquire another live turn's lease or
    # launder an unvalidated identity. No reset occurs on uncertain evidence.
    if lease.path.resolve() in {p.resolve() for p in active_pr_checkout_lease_paths()}:
        raise DirtyPRCheckoutLeaseRefusal(lease)
    if (lease.canonical_repo != scope.canonical_repo or lease.owner != scope.principal
            or lease.source_root.resolve() != Path(scope.canonical_root).resolve()
            or lease.destination_ref != scope.destination_ref
            or lease.canonical_origin != scope.canonical_origin):
        raise RuntimeError("prior-turn draft checkout identity mismatch")
    origin = _run(runner, ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
                  "prior-turn draft origin unavailable")
    if origin != scope.canonical_origin or _retained_branch(lease.path, runner) != scope.head_ref:
        raise RuntimeError("prior-turn draft checkout identity mismatch")
    _assert_self_contained_checkout(lease.path, runner=runner)
    interrupted = interrupted_pr_checkout(lease, scope, runner=runner)
    if interrupted is not None and interrupted.kind == "merge":
        # Preserve the index and resolutions for ordinary next-turn recovery.
        # The shared observer has checked both heads and the exact PR identity.
        return
    if interrupted is not None:
        raise DirtyPRCheckoutLeaseRefusal(lease)
    _run(runner, ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
                  scope.checkout_ref or scope.destination_ref], "prior-turn draft PR head fetch failed")
    remote_head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "FETCH_HEAD^{commit}"],
                       "prior-turn draft PR head unavailable")
    if remote_head.lower() != scope.observed_head_sha.lower():
        raise RuntimeError("prior-turn draft scoped head is stale")
    # A new review scope must not discard a prior commit-capable repair draft.
    # Exact identity also proves review-only disposition for pre-marker leases.
    if _review_only_scope(scope) and (lease.scope_id == scope.scope_id or lease.review_only):
        _discard_review_edits(lease, scope, runner)
        return
    try:
        artifact = _archive_prior_turn_draft(lease, runner)
        required = {"staged.patch", "worktree.patch", "untracked.tar", "history.bundle", "metadata.json"}
        if (artifact.is_symlink() or not artifact.is_dir()
                or set(json.loads((artifact / "complete.json").read_text())) != required
                or any(not (artifact / name).is_file() or (artifact / name).is_symlink()
                       for name in required)):
            raise RuntimeError("draft artifact is incomplete")
        metadata = json.loads((artifact / "metadata.json").read_text())
        if metadata["lease_path"] != str(lease.path) or metadata["prior_turn_id"] != lease.last_turn_id:
            raise RuntimeError("draft artifact identity mismatch")
    except (OSError, ValueError, KeyError, RuntimeError, tarfile.TarError) as exc:
        raise DirtyPRCheckoutLeaseRefusal(lease) from exc
    from mimir.event_logger import log_event_sync

    notice = {
        "reason": "prior_turn_draft_archived", "artifact": str(artifact),
        "prior_turn_id": lease.last_turn_id or "unknown (legacy lease)",
        "path": str(lease.path), "head_sha": metadata["head_sha"],
    }
    # Event delivery is mandatory here, unlike best-effort diagnostic logging.
    log_event_sync("pr_checkout_prior_turn_draft_archived", repository=scope.canonical_repo,
                   pull_request=scope.pr_number, **notice)
    # A recorded repair still needs attestation, but archiving its uncommitted
    # draft must not reset the committed candidate to the published head.
    _run(runner, ["git", "-C", str(lease.path), "reset", "--hard",
                  retained_head or scope.observed_head_sha],
         "archived prior-turn draft reset failed")
    _run(runner, ["git", "-C", str(lease.path), "clean", "-fd"], "archived prior-turn draft clean failed")
    if _run(runner, ["git", "-C", str(lease.path), "status", "--porcelain=v1", "--untracked-files=all"],
            "archived prior-turn draft status failed"):
        raise RuntimeError("archived prior-turn draft lease is not clean")
    if notices is not None:
        notices.append(notice)
    log_event_sync("pr_checkout_prior_turn_draft_disposed", repository=scope.canonical_repo,
                   pull_request=scope.pr_number, **notice)


def _retained_branch(path: Path, runner: Runner) -> str:
    try:
        return _run(runner, ["git", "-C", str(path), "symbolic-ref", "--quiet", "--short", "HEAD"],
                    "retained PR checkout is detached without an interrupted rebase or merge")
    except RuntimeError as exc:
        raise InterruptedCheckoutRefusal(str(exc)) from exc


@dataclass(frozen=True)
class PRCheckoutLease:
    canonical_repo: str
    canonical_origin: str
    source_root: Path
    scope_base_sha: str
    base_sha: str
    head_sha: str
    destination_ref: str
    owner: str
    scope_id: str
    path: Path
    lease_root: Path
    created_at: datetime
    expires_at: datetime
    recovery_id: str
    recovered: bool = False
    revoked: bool = False
    pr_number: int = 0
    # A missing or malformed lineage is never evidence of a clean local commit.
    lineage: dict[str, bool] | None = None
    verified_base_sha: str | None = None
    # Turn-local recovery authority, never reconstructed from lease metadata.
    interrupted_operation: InterruptedGitOperation | None = None
    last_turn_id: str | None = None
    # Disposition only, never authority. Unknown prior scopes preserve drafts.
    review_only: bool = False
    pinned_review: bool = False
    review_validator: Callable[[], bool] | None = field(default=None, repr=False, compare=False)
    review_invalidator: Callable[[], None] | None = field(default=None, repr=False, compare=False)
    # Private scope snapshot for the operator CLI, not author/lineage authority.
    action_scope: RepoPRActionScope | None = None
    # Disposition only: keep this exact candidate eligible for attested recovery
    # after an explicit restore or a base-advanced merge refusal.
    explicit_restore_head: str | None = None
    # The publication proof at a forward handoff. Kept until this repair is
    # published so earlier local merges can still be attested on later turns.
    repair_publication_sha: str | None = None

    def recovery_checkout_state(self, scope: RepoPRActionScope) -> tuple[str, str] | None:
        return recovery_checkout_state(self, scope)

    @property
    def write_root(self) -> Path:
        return self.path

    @property
    def is_active(self) -> bool:
        if self.pinned_review:
            from mimir.access_control import live_pr_trust_check

            active = (
                not self.revoked and self.path.is_dir() and datetime.now(UTC) < self.expires_at
                and self.review_validator is not None
            )
            if active:
                with live_pr_trust_check():
                    if not self.review_validator():
                        if not self.revoked and self.review_invalidator is not None:
                            self.review_invalidator()
                        return False
                active = _pinned_checkout_matches(self)
            if not active and not self.revoked and self.review_invalidator is not None:
                self.review_invalidator()
            return active and not self.revoked
        return (
            not self.revoked and self.path.is_dir()
            and (datetime.now(UTC) < self.expires_at or _pending_pr_checkout_job(self))
        )

    def revoke(self) -> None:
        object.__setattr__(self, "revoked", True)


def _pinned_checkout_matches(lease: PRCheckoutLease) -> bool:
    try:
        if lease.path.is_symlink() or lease.path.resolve(strict=True).parent != lease.lease_root.resolve(strict=True):
            return False
        result = hardened_git_command(
            lease.path, ("status", "--porcelain=v2", "--branch", "--untracked-files=all",
                         "--ignored=matching"), timeout=10,
        )
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return False
    lines = result.stdout.splitlines()
    return (
        result.returncode == 0
        and f"# branch.oid {lease.head_sha}" in lines
        and f"# branch.head {lease.destination_ref.removeprefix('refs/heads/')}" in lines
        and all(line.startswith("# ") for line in lines)
    )


def _pending_pr_checkout_job(lease: PRCheckoutLease) -> bool:
    from mimir.repo_test_jobs import get_registry

    registry = get_registry()
    return registry is not None and registry.has_pending_checkout(lease)


def _renew_pr_checkout_handoff(
    lease: PRCheckoutLease, *, last_turn_id: str | None,
    ttl: timedelta = timedelta(hours=2),
) -> None:
    """Persist before updating the shared object; never mint a new identity."""
    if lease.action_scope is not None:
        with _legacy_pr_admission(lease.action_scope, continuing=True):
            _renew_pr_checkout_handoff_locked(lease, last_turn_id=last_turn_id, ttl=ttl)
    else:
        _renew_pr_checkout_handoff_locked(lease, last_turn_id=last_turn_id, ttl=ttl)


def _renew_pr_checkout_handoff_locked(
    lease: PRCheckoutLease, *, last_turn_id: str | None, ttl: timedelta = timedelta(hours=2),
) -> None:
    metadata = lease.path / _METADATA
    if metadata.is_symlink() or metadata.parent.is_symlink():
        raise RuntimeError("PR checkout lease metadata may not be a symlink")
    renewed = replace(
        lease, expires_at=datetime.now(UTC) + ttl,
        last_turn_id=last_turn_id,
    )
    metadata.write_text(
        json.dumps(_metadata(renewed), sort_keys=True) + "\n", encoding="utf-8",
    )
    object.__setattr__(lease, "expires_at", renewed.expires_at)
    object.__setattr__(lease, "last_turn_id", renewed.last_turn_id)


def _observe_current_pr_head(scope: RepoPRActionScope) -> str:
    """Read the current head from the server-configured forge adapter."""
    from .forge import _client_for_repository

    snapshot = _client_for_repository(scope.canonical_repo).get_pull_request_snapshot(
        scope.canonical_repo.lower(), scope.pr_number,
    )
    if (
        not isinstance(snapshot, NormalizedPullRequestSnapshot)
        or snapshot.number != scope.pr_number
        or snapshot.state != "open"
        or snapshot.head_ref != scope.head_ref
        or len(snapshot.head_sha) != 40
        or any(character not in "0123456789abcdef" for character in snapshot.head_sha.lower())
    ):
        raise RuntimeError("forge returned ambiguous pull-request head metadata")
    return snapshot.head_sha.lower()


def _report_superseded_lease(
    scope: RepoPRActionScope,
    lease: PRCheckoutLease,
    observed_head: str,
) -> None:
    try:
        from mimir.event_logger import log_event_sync

        log_event_sync(
            "pr_checkout_lease_superseded",
            repository=scope.canonical_repo,
            pull_request=scope.pr_number,
            scope_id=lease.scope_id,
            superseded_head=lease.head_sha,
            observed_head=observed_head,
            path=str(lease.path),
        )
    except Exception:  # noqa: BLE001 - evidence failure must not change lease safety
        pass


@dataclass(frozen=True)
class PRCheckoutLeaseReclamation:
    lease: str
    path: Path
    expired_by_s: float
    size_bytes: int
    publication_proof_present: bool
    reclaimed: bool
    error: str | None = None
    recovery_bundle: Path | None = None
    canonical_origin_contains_head: bool | None = None


def configured_pr_checkout_lease_root() -> Path:
    raw = os.environ.get(_LEASE_ROOT_ENV, "").strip()
    if not raw:
        raise RuntimeError(f"{_LEASE_ROOT_ENV} is not configured")
    root = Path(raw)
    if not root.is_absolute():
        raise RuntimeError(f"{_LEASE_ROOT_ENV} must be an absolute path")
    root.mkdir(parents=True, exist_ok=True)
    if root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    return root.resolve(strict=True)


def _legacy_pr_admission(scope: RepoPRActionScope, *, continuing: bool = False):
    from .worklink.pr_ownership import hold_legacy_pr_admission

    from .pr_write_retirement import write_retirement_active

    if _review_only_scope(scope):
        return nullcontext(True)
    if write_retirement_active():
        from .worklink.pr_ownership import PRControlError

        raise PRControlError("PR write leases are retired; Worklink remediates this PR")
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        return nullcontext(True)
    return hold_legacy_pr_admission(
        Path(home), scope.canonical_repo, scope.pr_number,
        head_repo=scope.head_repo, head_ref=scope.destination_ref, continuing=continuing,
    )


class PRCheckoutBusyRefusal(RuntimeError):
    """A live checkout holder prevented admission."""

    code = "checkout_busy"


def _lock_pr_lease_root(fd: int, operation: int) -> None:
    # BudgetGate may already hold this inode before entering a repository
    # handler. Never wait for it while holding the admission lock in reverse.
    if os.environ.get("MIMIR_HOME", "").strip():
        operation |= fcntl.LOCK_NB
    try:
        fcntl.flock(fd, operation)
    except BlockingIOError as exc:
        raise PRCheckoutBusyRefusal("PR checkout lease root is busy; retry checkout") from exc


@contextmanager
def _hold_cached_pr_admission(scope: RepoPRActionScope, lease: PRCheckoutLease) -> Iterator[None]:
    from mimir.tools.budget_gate import borrowed_pr_checkout_lock

    if _review_only_scope(scope):
        if not lease.review_only:
            raise RuntimeError("a review checkout cannot reuse a legacy write lease")
        yield
        return
    from .pr_write_retirement import legacy_epoch_started

    started = legacy_epoch_started()
    if started is not None and lease.created_at.timestamp() < started:
        # A lease from before a rollback's fresh epoch is never revived.
        raise LeaseAttestationRefusal("checkout_state_mismatch", existing=True)
    with _legacy_pr_admission(scope, continuing=True):
        root = lease.lease_root
        def verify() -> None:
            try:
                assert_live_pr_checkout_lease(lease)
            except (OSError, RuntimeError, ValueError) as exc:
                raise LeaseAttestationRefusal("checkout_state_mismatch", existing=True) from exc

        if borrowed_pr_checkout_lock(root):
            verify()
            yield
            return
        try:
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as exc:
            raise LeaseAttestationRefusal("checkout_state_mismatch", existing=True) from exc
        try:
            _lock_pr_lease_root(fd, fcntl.LOCK_SH)
            verify()
            yield
        finally:
            os.close(fd)


def legacy_pr_write_in_flight(repository: str, pull_request: int, *, head_ref: str) -> bool:
    """Check legacy writers under the admission lock, without provisioning a root."""
    from mimir.repo_test_jobs import get_registry
    from .scheduler import active_pr_checkout_lease_paths
    from .worklink.daemon_service import directory_fd

    registry = get_registry()
    pending = registry.pending_for_scope(repository, pull_request) if registry is not None else None
    if pending is not None:
        scope = getattr(pending.grant_binding, "scope", None)
        if not isinstance(scope, RepoPRActionScope) or not _review_only_scope(scope):
            return True
    value = os.environ.get(_LEASE_ROOT_ENV, "").strip()
    if not value:
        return False
    root = Path(value)
    try:
        with directory_fd(root) as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            active_paths = active_pr_checkout_lease_paths()
            for path in root.iterdir():
                if path.name.startswith(".") or not path.is_dir():
                    continue
                metadata = path / _METADATA
                if path.is_symlink() or metadata.parent.is_symlink() or metadata.is_symlink():
                    return True
                try:
                    raw = json.loads(metadata.read_text(encoding="utf-8"))
                except FileNotFoundError:
                    if path in active_paths:
                        return True
                    continue
                if not isinstance(raw, dict) or not isinstance(raw.get("canonical_repo"), str):
                    return True
                if raw["canonical_repo"].casefold() != repository.casefold():
                    continue
                recorded_number = raw.get("pr_number")
                if recorded_number != pull_request and not (
                    not recorded_number and raw.get("destination_ref") == head_ref
                ):
                    continue
                lease = _lease_from_recorded_metadata(path, root)
                if not lease.review_only and (lease.is_active or path in active_paths):
                    return True
    except FileNotFoundError:
        return os.path.lexists(root)  # An absent root has no writer; a broken link is unsafe.
    except (OSError, ValueError, RuntimeError):
        return True
    return False


def active_pr_checkout_lease_for_path(path: str | Path) -> PRCheckoutLease | None:
    """Return the active recorded lease containing a path, even if its leaf is missing."""
    try:
        root = configured_pr_checkout_lease_root()
        # Resolve existing ancestors and symlinks, but permit a missing leaf (or
        # missing descendants). The lease directory and record remain strict.
        resource = Path(path).resolve(strict=False)
        relative = resource.relative_to(root)
        if not relative.parts:
            return None
        lease_path = root / relative.parts[0]
        if lease_path.is_symlink() or not lease_path.is_dir():
            return None
        lease_path = lease_path.resolve(strict=True)
        if lease_path.parent != root or not resource.is_relative_to(lease_path):
            return None
        metadata_path = lease_path / _METADATA
        git_directory = metadata_path.parent
        if (
            (lease_path / _RECLAMATION_METADATA).exists()
            or git_directory.is_symlink()
            or not git_directory.is_dir()
            or metadata_path.is_symlink()
            or not metadata_path.is_file()
        ):
            return None
        raw = json.loads(metadata_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        required_strings = (
            "canonical_repo",
            "canonical_origin",
            "owner",
            "head_sha",
            "scope_id",
            "path",
            "lease_root",
            "expires_at",
        )
        if any(
            not isinstance(raw.get(key), str) or not raw[key]
            for key in required_strings
        ):
            return None
        canonical_repo = raw["canonical_repo"]
        head_sha = raw["head_sha"]
        pr_number = raw.get("pr_number")
        if (
            canonical_repo.count("/") != 1
            or any(part in {"", ".", ".."} for part in canonical_repo.split("/"))
            or "#" in canonical_repo
            or not isinstance(pr_number, int)
            or isinstance(pr_number, bool)
            or pr_number <= 0
            or len(head_sha) != 40
            or any(character not in "0123456789abcdef" for character in head_sha.lower())
        ):
            return None
        if Path(raw["path"]).resolve(strict=True) != lease_path:
            return None
        if Path(raw["lease_root"]).resolve(strict=True) != root:
            return None
        lease = _lease_from_recorded_metadata(lease_path, root)
        if not lease.is_active:
            return None
        return lease
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError):
        return None


# git's own network-failure diagnostics for fetches this module runs itself.
_GIT_TRANSPORT_FAILURE = re.compile(
    r"Could not resolve host|Failed to connect to|Connection timed out|Connection refused"
    r"|Connection reset|Operation timed out|The requested URL returned error: (?:429|5[0-9][0-9])"
    r"|RPC failed|early EOF|unexpected disconnect",
    re.IGNORECASE,
)


class GitTransportError(TransientTransportError):
    """A git fetch run by this module failed at the network transport."""


def _run(runner: Runner, args: list[str], failure: str) -> str:
    result = runner(args)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip() or failure
        if "fetch" in args[:5] and _GIT_TRANSPORT_FAILURE.search(detail):
            raise GitTransportError(detail)
        raise RuntimeError(detail)
    return result.stdout.strip()


def _metadata(lease: PRCheckoutLease) -> dict[str, object]:
    return {
        "version": 3,
        "canonical_repo": lease.canonical_repo,
        "canonical_origin": lease.canonical_origin,
        "source_root": str(lease.source_root),
        "scope_base_sha": lease.scope_base_sha,
        "base_sha": lease.base_sha,
        "head_sha": lease.head_sha,
        "destination_ref": lease.destination_ref,
        "owner": lease.owner,
        "scope_id": lease.scope_id,
        "path": str(lease.path),
        "lease_root": str(lease.lease_root),
        "created_at": lease.created_at.isoformat(),
        "expires_at": lease.expires_at.isoformat(),
        "recovery_id": lease.recovery_id,
        "pr_number": lease.pr_number,
        "lineage": lease.lineage,
        "verified_base_sha": lease.verified_base_sha,
        "last_turn_id": lease.last_turn_id,
        "review_only": lease.review_only,
        **({"pinned_review": True} if lease.pinned_review else {}),
        "action_scope": None if lease.pinned_review else _scope_metadata(lease.action_scope),
        "explicit_restore_head": lease.explicit_restore_head,
        "repair_publication_sha": lease.repair_publication_sha,
    }


def _resume_merge_metadata(lease: PRCheckoutLease) -> dict[str, object]:
    """Carry bound conflict-path proof across renewal, never old turn grants."""
    record = _metadata(lease)
    interrupted = lease.interrupted_operation
    if interrupted is not None and interrupted.kind == "merge":
        raw = json.loads((lease.path / _METADATA).read_text(encoding="utf-8"))
        proof = raw.get("conflict_merge")
        if (isinstance(proof, dict)
                and proof.get("original_head") == interrupted.original_head
                and proof.get("base") == interrupted.target
                and all(isinstance(proof.get(key), list)
                        and all(isinstance(path, str) for path in proof[key])
                        for key in ("pr_paths", "conflicted_paths"))):
            record["conflict_merge"] = proof
    return record


def _restore_merge_proof(state: RepoReviewState, record: dict[str, object]) -> None:
    proof = record.get("conflict_merge")
    if isinstance(proof, dict):
        object.__setattr__(state, "conflict_merge", _ConflictMerge(
            proof["original_head"], proof["base"],
            frozenset(proof["pr_paths"]), frozenset(proof["conflicted_paths"]),
            pr_head_merge=proof.get("pr_head_merge") is True,
        ))


def _scope_metadata(scope: RepoPRActionScope | None) -> dict[str, object] | None:
    if scope is None:
        return None
    return {
        name: sorted(value) if isinstance(value, frozenset) else value
        for name in scope.__dataclass_fields__
        if name not in {"scope_id", "pinned_review", "pr_handoff", "pr_control_home"}
        for value in (getattr(scope, name),)
    }


def _recorded_action_scope(raw: dict[str, object]) -> RepoPRActionScope | None:
    value = raw.get("action_scope")
    if not isinstance(value, dict):
        return None
    try:
        scope = RepoPRActionScope(
            **{**value, "allowed_operations": frozenset(value["allowed_operations"])},
        )
    except (TypeError, ValueError, KeyError):
        return None
    return scope if scope.scope_id == raw.get("scope_id") else None


def _recorded_lineage(raw: dict[str, object]) -> dict[str, bool] | None:
    value = raw.get("lineage")
    if not isinstance(value, dict) or len(value) > 1000 or any(
        not isinstance(sha, str) or len(sha) != 40
        or any(c not in "0123456789abcdef" for c in sha)
        or type(clean) is not bool for sha, clean in value.items()
    ):
        return None
    return value


def _recorded_verified_base(raw: dict[str, object]) -> str | None:
    value = raw.get("verified_base_sha")
    return value if isinstance(value, str) and len(value) == 40 and all(
        c in "0123456789abcdef" for c in value
    ) else None


def _safe_lease_path(root: Path, path: Path, *, must_exist: bool) -> Path:
    root = root.resolve(strict=True)
    if path.parent.resolve(strict=True) != root or path == root or path.is_symlink():
        raise RuntimeError(
            "PR checkout lease path escapes its configured root: "
            f"expected child of {str(root)!r}; actual {str(path)!r}"
        )
    if must_exist and not path.is_dir():
        raise RuntimeError("PR checkout lease path is missing")
    return path


def assert_live_pr_checkout_lease(lease: PRCheckoutLease) -> None:
    """Verify the recorded identity and expiry while the root is locked."""
    if lease.lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = lease.lease_root.resolve(strict=True)
    path = _safe_lease_path(root, lease.path, must_exist=True)
    recorded = _lease_from_recorded_metadata(path, root)
    if (
        not lease.is_active
        or (path / _RECLAMATION_METADATA).exists()
        or any(getattr(recorded, key) != getattr(lease, key) for key in (
            "scope_id", "owner", "recovery_id", "expires_at", "head_sha", "pinned_review",
            "repair_publication_sha",
        ))
    ):
        raise RuntimeError("PR checkout lease is no longer live")


@contextmanager
def hold_pr_checkout_lease(lease: PRCheckoutLease) -> Iterator[PRCheckoutLease]:
    """Keep the host's root lock from binding through the handler's last observation.

    Acquisition and reclamation take an exclusive lock on this same inode. A
    shared lock prevents either from rebinding or removing a checkout while its
    handler runs; metadata alone cannot provide that guarantee.
    """
    if lease.lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = lease.lease_root.resolve(strict=True)
    directory_fd = os.open(root, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_SH)
        assert_live_pr_checkout_lease(lease)
        yield lease
    finally:
        fcntl.flock(directory_fd, fcntl.LOCK_UN)
        os.close(directory_fd)


class RepoTestPendingRefusal(ToolPolicyRefusal):
    """A pending host job, not a checkout error or fresh authority."""

    code = "repo_test_pending"

    def __init__(self, job_id: str) -> None:
        self.job_id = job_id
        super().__init__(
            f"repository checkout rejected ({self.code}): job {job_id} reserves this PR's "
            "checkout lease; the completion turn will continue the work."
        )


def _assert_pr_checkout_unreserved(
    repository: str, pull_request: int, *, continuation: Any = None,
) -> None:
    from mimir.repo_test_jobs import get_registry

    registry = get_registry()
    pending = registry.pending_for_scope(repository, pull_request) if registry is not None else None
    if pending is not None and pending.grant_binding is not continuation:
        raise RepoTestPendingRefusal(pending.job_id)


def _repo_test_output_owner(lease: PRCheckoutLease) -> str:
    # A recovered/rebound lease changes recovery_id but keeps its checkout path.
    return hashlib.sha256(os.fsencode(lease.path)).hexdigest()[:32]


def _release_repo_test_reservation(lease: PRCheckoutLease) -> None:
    from mimir.repo_test_jobs import get_registry, remove_repo_test_outputs

    home = os.environ.get("MIMIR_HOME")
    if home:
        remove_repo_test_outputs(Path(home), owner=_repo_test_output_owner(lease))
    registry = get_registry()
    if registry is not None:
        registry.release_lease((str(lease.path), lease.recovery_id))


def create_pr_checkout_lease(
    scope: RepoPRActionScope,
    *,
    owner: str,
    lease_root: Path | None = None,
    ttl: timedelta = timedelta(hours=2),
    review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
) -> PRCheckoutLease:
    """Publish a self-contained checkout only after exact scope verification."""
    with _legacy_pr_admission(scope):
        return _create_pr_checkout_lease_locked(
            scope, owner=owner, lease_root=lease_root, ttl=ttl, review_state=review_state, runner=runner,
        )


def _create_pr_checkout_lease_locked(
    scope: RepoPRActionScope, *, owner: str, lease_root: Path | None = None,
    ttl: timedelta = timedelta(hours=2), review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
    review_validator: Callable[[], bool] | None = None,
    review_invalidator: Callable[[], None] | None = None,
) -> PRCheckoutLease:
    _assert_pr_checkout_unreserved(scope.canonical_repo, scope.pr_number)
    if RepoPRAction.CHECKOUT.value not in scope.allowed_operations:
        raise RuntimeError("scope does not grant PR checkout")
    if owner != scope.principal:
        raise RuntimeError("PR checkout lease owner does not match scope")
    if ttl <= timedelta(0):
        raise ValueError("PR checkout lease ttl must be positive")

    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    source = Path(scope.canonical_root).resolve(strict=True)
    observed_origin = _run(
        runner, ["git", "-C", str(source), "config", "--get", "remote.origin.url"],
        "source checkout has no origin",
    )
    if observed_origin != scope.canonical_origin:
        raise RuntimeError("source checkout origin does not match PR scope")

    recovery_id = uuid.uuid4().hex
    name = f"{scope.scope_id[:16]}-{recovery_id}"
    path = root / name
    staging = root / f".{name}.staging"
    _safe_lease_path(root, staging, must_exist=False)
    if path.exists() or path.is_symlink() or staging.exists() or staging.is_symlink():
        raise RuntimeError("PR checkout lease collision")

    now = datetime.now(UTC)
    try:
        _clone_attempt_checkout(source, staging, runner=runner, event_logger=None)
        _run(
            runner,
            ["git", "-C", str(staging), "remote", "set-url", "origin", scope.canonical_origin],
            "git remote set-url failed",
        )
        _run(
            runner,
            ["git", "-C", str(staging), "fetch", "--no-tags", "origin",
             scope.checkout_ref or scope.destination_ref],
            "PR head fetch failed",
        )
        actual_head = _run(
            runner, ["git", "-C", str(staging), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
            "fetched PR head is missing",
        ).lower()
        if actual_head != scope.observed_head_sha.lower():
            raise RuntimeError(
                f"PR head advanced: scoped head {scope.observed_head_sha.lower()} is stale; "
                f"fetched head is {actual_head}"
            )
        _run(
            runner,
            ["git", "-C", str(staging), "fetch", "--no-tags", "origin",
             (scope.observed_base_sha if scope.event_type in {
                 "pr_mergeability_conflicting", "pr_mergeability_rebase",
             } else scope.base_ref)],
            "PR base fetch failed",
        )
        actual_base = _run(
            runner, ["git", "-C", str(staging), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
            "fetched PR base is missing",
        ).lower()
        merge_base_result = runner([
            "git", "-C", str(staging), "merge-base", actual_head, actual_base,
        ])
        merge_base = (
            merge_base_result.stdout.strip().lower()
            if merge_base_result.returncode == 0 else "none"
        )
        scoped_base = scope.observed_base_sha.lower()
        if merge_base == actual_head:
            raise RuntimeError(
                "PR base already contains the authorized head: fetched base "
                f"{actual_base}; authorized head {actual_head} is stale as an open PR"
            )
        base_ancestry = runner([
            "git", "-C", str(staging), "merge-base", "--is-ancestor",
            scoped_base, actual_base,
        ])
        if base_ancestry.returncode == 1:
            raise RuntimeError(
                "PR base history rewritten: scoped base "
                f"{scoped_base} is unreachable from fetched base {actual_base}"
            )
        if base_ancestry.returncode != 0:
            raise RuntimeError(
                (base_ancestry.stderr or base_ancestry.stdout).strip()
                or "PR base ancestry check failed"
            )
        lease = PRCheckoutLease(
            canonical_repo=scope.canonical_repo,
            last_turn_id=_lease_turn_id(),
            review_only=_review_only_scope(scope),
            pinned_review=scope.pinned_review,
            review_validator=review_validator,
            review_invalidator=review_invalidator,
            canonical_origin=scope.canonical_origin,
            source_root=source,
            scope_base_sha=scoped_base,
            base_sha=actual_base,
            head_sha=scope.observed_head_sha,
            destination_ref=scope.destination_ref,
            owner=owner,
            scope_id=scope.scope_id,
            path=path,
            lease_root=root,
            created_at=now,
            expires_at=now + ttl,
            recovery_id=recovery_id,
            pr_number=scope.pr_number,
            lineage={},
            verified_base_sha=actual_base,
            action_scope=replace(scope),
        )
        _run(
            runner,
            ["git", "-C", str(staging), "checkout", "-B", scope.head_ref, actual_head],
            "PR head checkout failed",
        )
        checked_out = _run(
            runner, ["git", "-C", str(staging), "rev-parse", "--verify", "HEAD"],
            "checked-out PR head is missing",
        ).lower()
        if checked_out != scope.observed_head_sha.lower():
            raise RuntimeError("checked-out HEAD does not match immutable scope")
        _run(
            runner,
            ["git", "-C", str(staging), "update-ref", PUBLISHED_HEAD_REF, actual_head],
            "could not record the published PR head",
        )
        _assert_self_contained_checkout(staging, runner=runner)
        if scope.pinned_review if review_validator is None else not review_validator():
            raise LeaseAttestationRefusal("no_author_trust")
        (staging / _METADATA).write_text(
            json.dumps(_metadata(lease), sort_keys=True) + "\n", encoding="utf-8",
        )
        os.replace(staging, path)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    if review_state is not None:
        try:
            review_state.attach_checkout_lease(lease)
        except ValueError:
            if not scope.pinned_review:
                raise
            shutil.rmtree(path, ignore_errors=True)
            raise LeaseAttestationRefusal("no_author_trust") from None
    return lease


def recover_pr_checkout_lease(
    path: Path, scope: RepoPRActionScope, *, owner: str,
    lease_root: Path | None = None, renew_expired: bool = False,
    ttl: timedelta = timedelta(hours=2), review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
) -> PRCheckoutLease:
    """Rebind an existing checkout only while no handler can hold its old identity."""
    with _legacy_pr_admission(scope):
        root = lease_root if lease_root is not None else configured_pr_checkout_lease_root()
        if root.is_symlink():
            raise RuntimeError("PR checkout lease root may not be a symlink")
        fd = os.open(root.resolve(strict=True), os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        try:
            _lock_pr_lease_root(fd, fcntl.LOCK_EX)
            return _recover_pr_checkout_lease_unlocked(
                path, scope, owner=owner, lease_root=lease_root,
                renew_expired=renew_expired, ttl=ttl,
                review_state=review_state, runner=runner,
            )
        finally:
            os.close(fd)


def _recover_pr_checkout_lease_unlocked(
    path: Path,
    scope: RepoPRActionScope,
    *,
    owner: str,
    lease_root: Path | None = None,
    renew_expired: bool = False,
    ttl: timedelta = timedelta(hours=2),
    review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
    attest_resume: Callable[[PRCheckoutLease], None] | None = None,
) -> PRCheckoutLease:
    """Recover exact-scope work after revalidating its original remote PR head."""
    _assert_pr_checkout_unreserved(scope.canonical_repo, scope.pr_number)
    if RepoPRAction.CHECKOUT.value not in scope.allowed_operations:
        raise RuntimeError("scope does not grant PR checkout")
    if owner != scope.principal:
        raise RuntimeError("PR checkout lease owner does not match scope")
    if ttl <= timedelta(0):
        raise ValueError("PR checkout lease ttl must be positive")
    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    path = _safe_lease_path(root, path, must_exist=True)
    if (path / _RECLAMATION_METADATA).exists():
        raise RuntimeError("PR checkout lease is marked unreclaimable")
    try:
        raw = json.loads((path / _METADATA).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("PR checkout lease recovery metadata is invalid") from exc
    if not isinstance(raw, dict) or (raw.get("review_only") is True) != _review_only_scope(scope):
        raise RuntimeError("PR checkout lease recovery scope mismatch")
    expected = {
        "canonical_repo": scope.canonical_repo,
        "canonical_origin": scope.canonical_origin,
        "source_root": str(Path(scope.canonical_root).resolve(strict=True)),
        "scope_base_sha": scope.observed_base_sha,
        "destination_ref": scope.destination_ref,
        "owner": owner,
        "scope_id": scope.scope_id,
        "path": str(path),
        "lease_root": str(root),
    }
    if not isinstance(raw, dict) or any(raw.get(key) != value for key, value in expected.items()):
        raise RuntimeError("PR checkout lease recovery scope mismatch")
    recorded_head = raw.get("head_sha")
    if not isinstance(recorded_head, str) or len(recorded_head) != 40 or any(
        c not in "0123456789abcdef" for c in recorded_head.lower()
    ):
        raise RuntimeError("PR checkout lease recovery metadata is invalid")
    if "pr_number" in raw and raw.get("pr_number") != scope.pr_number:
        raise RuntimeError("PR checkout lease recovery scope mismatch")
    base_sha = raw.get("base_sha")
    if not isinstance(base_sha, str) or len(base_sha) != 40 or any(
        character not in "0123456789abcdef" for character in base_sha.lower()
    ):
        raise RuntimeError("PR checkout lease recovery metadata is invalid")
    try:
        lease = PRCheckoutLease(
            **{
                **expected,
                "source_root": Path(str(expected["source_root"])),
                "base_sha": base_sha.lower(),
                "head_sha": recorded_head.lower(),
                "path": path,
                "lease_root": root,
            },
            created_at=datetime.fromisoformat(str(raw["created_at"])),
            expires_at=datetime.fromisoformat(str(raw["expires_at"])),
            recovery_id=str(raw["recovery_id"]),
            recovered=True,
            pr_number=scope.pr_number,
            lineage=_recorded_lineage(raw),
            verified_base_sha=_recorded_verified_base(raw),
            action_scope=replace(scope),
            last_turn_id=raw.get("last_turn_id") if isinstance(raw.get("last_turn_id"), str) else None,
            review_only=_review_only_scope(scope),
            explicit_restore_head=_recorded_explicit_restore_head(raw),
            repair_publication_sha=_recorded_repair_publication(raw),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("PR checkout lease recovery metadata is invalid") from exc
    expired = datetime.now(UTC) >= lease.expires_at
    if (lease.revoked or not path.is_dir() or expired) and not (expired and renew_expired):
        raise RuntimeError("PR checkout lease is expired")
    _dispose_prior_turn_draft(
        lease, scope, runner,
        review_state.checkout_recovery_notices if review_state else None,
    )
    head = _run(
        runner, ["git", "-C", str(path), "rev-parse", "--verify", "HEAD"],
        "recovered PR checkout has no HEAD",
    ).lower()
    origin = _run(
        runner, ["git", "-C", str(path), "config", "--get", "remote.origin.url"],
        "recovered PR checkout has no origin",
    )
    interrupted = interrupted_pr_checkout(lease, scope, runner=runner)
    branch = interrupted.branch if interrupted else _retained_branch(path, runner)
    if interrupted:
        head = interrupted.original_head
    # Recovery grants no push authority: preserve divergent fixes for explicit
    # reconciliation, enforcing checkout identity and a fresh remote head instead.
    if (
        origin != lease.canonical_origin
        or branch != scope.head_ref
    ):
        raise RuntimeError("recovered PR checkout identity mismatch")
    _assert_self_contained_checkout(path, runner=runner)
    _run(
        runner,
        ["git", "-C", str(path), "fetch", "--no-tags", "origin",
         scope.checkout_ref or scope.destination_ref],
        "PR head fetch failed during lease recovery",
    )
    remote_head = _run(
        runner, ["git", "-C", str(path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        "fetched PR head is missing during lease recovery",
    ).lower()
    if remote_head != scope.observed_head_sha.lower():
        raise RuntimeError(
            f"PR head advanced: scoped head {scope.observed_head_sha.lower()} is stale; "
            f"fetched head is {remote_head}"
        )
    repair_handoff = lease.repair_publication_sha is not None
    if repair_handoff:
        if attest_resume is None:
            raise RuntimeError("retained PR repair requires fresh checkout attestation")
        _verify_repair_publication(lease, lease.repair_publication_sha, remote_head, runner=runner)
        _verify_pending_pr_merge(lease, interrupted, remote_head, runner=runner)
    ancestry = runner([
        "git", "-C", str(path), "merge-base", "--is-ancestor", remote_head, head,
    ])
    if ancestry.returncode == 1 and attest_resume is not None and not repair_handoff:
        raise LeaseAttestationRefusal("ancestry_failure", existing=True)
    if ancestry.returncode != 0 and not (repair_handoff and ancestry.returncode == 1):
        raise RuntimeError("divergent PR checkout lease cannot be renewed")
    # Attest a renewed in-memory candidate, including expired but valid work.
    # Nothing on disk changes until the callback accepts the candidate.
    prior = lease
    lease = replace(
        lease, expires_at=datetime.now(UTC) + ttl,
        recovery_id=uuid.uuid4().hex,
        interrupted_operation=interrupted,
        last_turn_id=_lease_turn_id(),
    )
    _attest_resume_candidate(lease, scope, head, review_state, attest_resume, prior=prior)
    try:
        record = _resume_merge_metadata(lease)
        (path / _METADATA).write_text(
            json.dumps(record, sort_keys=True) + "\n", encoding="utf-8",
        )
    except BaseException:
        lease.revoke()
        if review_state is not None:
            review_state.revoke_checkout_lease(lease)
        raise
    if review_state is not None:
        review_state.attach_checkout_lease(lease)
        review_state.record_git_head(scope.scope_id, head)
        _restore_merge_proof(review_state, record)
        if repair_handoff:
            object.__setattr__(review_state, "remerge_needs_test", True)
    return lease


def replace_lease_expiry(lease: PRCheckoutLease, expires_at: datetime) -> PRCheckoutLease:
    """Renew a validated retained lease without changing any identity field."""
    values = {field: getattr(lease, field) for field in lease.__dataclass_fields__}
    values["expires_at"] = expires_at
    return PRCheckoutLease(**values)


def _lease_from_recorded_metadata(path: Path, root: Path) -> PRCheckoutLease:
    try:
        raw = json.loads((path / _METADATA).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("PR checkout lease reclamation metadata is invalid") from exc
    if not isinstance(raw, dict):
        raise RuntimeError("PR checkout lease reclamation metadata is invalid")
    try:
        created_at = datetime.fromisoformat(str(raw["created_at"]))
        expires_at = datetime.fromisoformat(str(raw["expires_at"]))
        lease = PRCheckoutLease(
            canonical_repo=str(raw["canonical_repo"]),
            canonical_origin=str(raw["canonical_origin"]),
            source_root=Path(str(raw["source_root"])),
            scope_base_sha=str(raw.get("scope_base_sha", raw["base_sha"])),
            base_sha=str(raw["base_sha"]),
            head_sha=str(raw["head_sha"]),
            destination_ref=str(raw["destination_ref"]),
            owner=str(raw["owner"]),
            scope_id=str(raw["scope_id"]),
            path=path,
            lease_root=root,
            created_at=created_at,
            expires_at=expires_at,
            recovery_id=str(raw["recovery_id"]),
            pr_number=int(raw.get("pr_number", 0)),
            lineage=_recorded_lineage(raw),
            verified_base_sha=_recorded_verified_base(raw),
            action_scope=_recorded_action_scope(raw),
            last_turn_id=raw.get("last_turn_id") if isinstance(raw.get("last_turn_id"), str) else None,
            review_only=raw.get("review_only") is True,
            pinned_review=raw.get("pinned_review") is True,
            explicit_restore_head=_recorded_explicit_restore_head(raw),
            repair_publication_sha=_recorded_repair_publication(raw),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("PR checkout lease reclamation metadata is invalid") from exc
    if created_at.tzinfo is None or expires_at.tzinfo is None:
        raise RuntimeError("PR checkout lease reclamation metadata is invalid")
    return lease


def _checkout_size_bytes(path: Path) -> int:
    total = 0
    for current_root, directories, files in os.walk(path, followlinks=False):
        entries = [*(Path(current_root) / name for name in directories),
                   *(Path(current_root) / name for name in files)]
        for entry in entries:
            try:
                total += entry.lstat().st_blocks * 512
            except OSError:
                pass
    return total


def _origin_contains_head(lease: PRCheckoutLease, head: str, runner: Runner) -> bool | None:
    """Classify whether the current HEAD is reachable from a fetched origin ref."""
    fetched = runner([
        "git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
    ])
    if fetched.returncode != 0:
        return None
    refs = runner([
        "git", "-C", str(lease.path), "for-each-ref", f"--contains={head}",
        "--format=%(refname)", "refs/remotes/origin",
    ])
    if refs.returncode != 0:
        return None
    return bool(refs.stdout.strip())


def _tree_blob(
    path: Path,
    revision: str,
    name: str,
    runner: Runner,
) -> str | None:
    """Return one path's blob object id, with absence represented explicitly."""
    result = runner([
        "git", "-C", str(path), "ls-tree", "-z", revision, "--", f":(literal){name}",
    ])
    if result.returncode != 0:
        raise RuntimeError(
            (result.stderr or result.stdout).strip()
            or f"PR checkout lease blob inspection failed for {name!r}"
        )
    if not result.stdout:
        return None
    entries = [entry for entry in result.stdout.split("\0") if entry]
    if len(entries) != 1 or "\t" not in entries[0]:
        raise RuntimeError(f"PR checkout lease blob inspection was ambiguous for {name!r}")
    metadata, observed_name = entries[0].split("\t", 1)
    fields = metadata.split()
    if observed_name != name or len(fields) != 3 or fields[1] != "blob":
        raise RuntimeError(f"PR checkout lease blob inspection was ambiguous for {name!r}")
    return fields[2].lower()


def _unexplained_publication_paths(
    lease: PRCheckoutLease,
    *,
    head: str,
    published_head: str,
    base_ref: str,
    runner: Runner,
) -> tuple[str, ...]:
    """Name HEAD paths whose content is in neither publication nor tracked base."""
    base_name = base_ref.removeprefix("refs/heads/")
    valid_base = runner(["git", "check-ref-format", "--branch", base_name])
    if valid_base.returncode != 0:
        raise RuntimeError("PR checkout lease tracked base ref is invalid")
    tracked_base = _run(
        runner,
        [
            "git", "-C", str(lease.path), "rev-parse", "--verify",
            f"refs/remotes/origin/{base_name}^{{commit}}",
        ],
        "PR checkout lease tracked base is unavailable",
    ).lower()
    bases = _run(
        runner,
        ["git", "-C", str(lease.path), "merge-base", "--all", head, tracked_base],
        "PR checkout lease HEAD has no verifiable tracked base",
    ).splitlines()
    if len(bases) != 1:
        raise RuntimeError("PR checkout lease HEAD has no unique tracked base")
    # A merge base computed against tracked_base is its ancestor by construction;
    # _run above and the uniqueness check are the fail-closed verification gates.
    base = bases[0].lower()
    changed = runner([
        "git", "-C", str(lease.path), "diff", "--name-only", "-z",
        published_head, head, "--",
    ])
    if changed.returncode != 0:
        raise RuntimeError(
            (changed.stderr or changed.stdout).strip()
            or "PR checkout lease changed-path inspection failed"
        )
    names = tuple(name for name in changed.stdout.split("\0") if name)
    unexplained = []
    for name in names:
        head_blob = _tree_blob(lease.path, head, name, runner)
        published_blob = _tree_blob(lease.path, published_head, name, runner)
        base_blob = _tree_blob(lease.path, base, name, runner)
        if head_blob not in {published_blob, base_blob}:
            unexplained.append(name)
    return tuple(unexplained)


def _preserve_checkout_head(
    lease: PRCheckoutLease, head: str, runner: Runner, *, incremental: bool = False,
) -> Path:
    """Preserve local history; divergent recovery can reuse origin prerequisites."""
    from .pr_write_retirement import write_retirement_active

    if write_retirement_active():
        raise RuntimeError("PR recovery bundles are retired with the legacy write path")
    recovery_root = lease.lease_root / _RECOVERY_DIRECTORY
    if recovery_root.is_symlink():
        raise RuntimeError("PR checkout lease recovery directory may not be a symlink")
    recovery_root.mkdir(mode=0o700, exist_ok=True)
    recovery_root = recovery_root.resolve(strict=True)
    if recovery_root.parent != lease.lease_root.resolve(strict=True):
        raise RuntimeError("PR checkout lease recovery directory escapes its lease root")
    bundle = recovery_root / f"{lease.path.name}-{lease.recovery_id}.bundle"
    if bundle.exists() and not incremental:
        verified = runner([
            "git", "-C", str(lease.path), "bundle", "verify", str(bundle),
        ])
        if verified.returncode != 0 or bundle.stat().st_size == 0:
            raise RuntimeError("existing PR checkout lease recovery bundle is invalid")
        heads = _run(
            runner,
            ["git", "-C", str(lease.path), "bundle", "list-heads", str(bundle)],
            "existing PR checkout lease recovery bundle has no heads",
        )
        retained_heads = {tuple(line.split()) for line in heads.splitlines() if line}
        if (head, "HEAD") not in retained_heads:
            raise RuntimeError("existing PR checkout lease recovery bundle has another HEAD")
        refs = _run(runner, [
            "git", "-C", str(lease.path), "for-each-ref", "--format=%(objectname) %(refname)",
        ], "PR checkout lease recovery refs inspection failed")
        if not {tuple(line.split()) for line in refs.splitlines() if line} <= retained_heads:
            raise RuntimeError("existing PR checkout lease recovery bundle lacks current refs")
        return bundle
    # Git needs a non-excluded ref tip to advertise an incremental bundle.
    # Reflog-only commits contribute pack objects, but cannot provide that tip.
    # Probe refs plus HEAD without reflogs; if all tips are origin-reachable,
    # use a full bundle while still retaining reflog-only objects in its pack.
    bundle_revisions = ["--all", "HEAD"]
    if incremental:
        bundle_revisions.append("--reflog")
        unpublished = _run(runner, [
            "git", "-C", str(lease.path), "rev-list", "--objects", "--no-object-names",
            "--max-count=1", "--all", "HEAD", "--not", "--remotes=origin", "--",
        ], "PR checkout lease recovery revision inspection failed")
        if unpublished:
            bundle_revisions.extend(["--not", "--remotes=origin"])
    staging = recovery_root / f".{bundle.name}.{uuid.uuid4().hex}.tmp"
    try:
        _run(
            runner,
            ["git", "-C", str(lease.path), "bundle", "create", str(staging),
             *bundle_revisions],
            "PR checkout lease recovery bundle creation failed",
        )
        _run(
            runner,
            ["git", "-C", str(lease.path), "bundle", "verify", str(staging)],
            "PR checkout lease recovery bundle verification failed",
        )
        if staging.stat().st_size == 0:
            raise RuntimeError("PR checkout lease recovery bundle is empty")
        os.replace(staging, bundle)
    finally:
        staging.unlink(missing_ok=True)
    return bundle


def _preserve_dirty_worktree(
    lease: PRCheckoutLease, bundle: Path, *, include_git: bool = False,
) -> Path:
    """Archive worktree state, optionally including local refs and stash reflogs."""
    archive = bundle.with_suffix(".checkout.tar.gz" if include_git else ".worktree.tar.gz")
    # A prior failed retirement may have left a snapshot behind. Refresh the
    # complete checkout atomically rather than deleting later work with it stale.
    if archive.exists() and not include_git:
        if not archive.is_file() or archive.stat().st_size == 0:
            raise RuntimeError("existing dirty-worktree recovery archive is invalid")
        with tarfile.open(archive, "r:gz") as retained:
            if not retained.getmembers():
                raise RuntimeError("existing dirty-worktree recovery archive is empty")
        return archive

    staging = archive.with_name(f".{archive.name}.{uuid.uuid4().hex}.tmp")
    try:
        with tarfile.open(staging, "w:gz") as retained:
            def metadata_without_objects(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
                if info.name == "worktree/.git/objects" or info.name.startswith("worktree/.git/objects/"):
                    return None
                return info

            for entry in lease.path.iterdir():
                if include_git or entry.name != ".git":
                    retained.add(entry, arcname=str(Path("worktree") / entry.name),
                                 filter=metadata_without_objects)
        with tarfile.open(staging, "r:gz") as retained:
            if not retained.getmembers():
                raise RuntimeError("dirty-worktree recovery archive is empty")
        if staging.stat().st_size == 0:
            raise RuntimeError("dirty-worktree recovery archive is empty")
        os.replace(staging, archive)
    finally:
        staging.unlink(missing_ok=True)
    return archive


def _recovery_home(root: Path) -> str:
    return str(Path(os.environ.get("MIMIR_HOME", "").strip() or root).resolve())


def _recovery_home_id(root: Path, *, create: bool = False) -> str:
    # Paths alone cannot distinguish two containers with identical mount names.
    marker = Path(_recovery_home(root)) / ".pr-lease-recovery-home-id"
    if create:
        try:
            with marker.open("x", encoding="ascii") as stream:
                os.chmod(marker, 0o600)
                stream.write(uuid.uuid4().hex + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            fd = os.open(marker.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except FileExistsError:
            pass
    if marker.is_symlink():
        raise RuntimeError("recovery home identity may not be a symlink")
    identity = marker.read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{32}", identity):
        raise RuntimeError("recovery home identity is invalid")
    return identity


def _write_recovery_record(path: Path, record: dict[str, Any]) -> None:
    staging = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with staging.open("x", encoding="utf-8") as stream:
            os.chmod(staging, 0o600)
            stream.write(json.dumps(record, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staging, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        staging.unlink(missing_ok=True)


def _bundle_digest(bundle: Path) -> str:
    with bundle.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _record_reclaimed_bundle(
    lease: PRCheckoutLease, bundle: Path, runner: Runner, *, superseded_by: str | None = None,
) -> None:
    """Bind verified reclaim output to this home before deleting its source."""
    refs = dict(
        (ref, sha.lower()) for sha, ref in (
            line.split() for line in _run(
                runner, ["git", "bundle", "list-heads", str(bundle)],
                "reclaimed PR checkout bundle refs unavailable",
            ).splitlines()
        )
    )
    branch = _retained_branch(lease.path, runner)
    head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "HEAD"],
                "reclaimed PR checkout HEAD unavailable").lower()
    if refs.get("HEAD") != head or refs.get(f"refs/heads/{branch}") != head:
        raise RuntimeError("reclaimed PR checkout bundle branch differs from HEAD")
    record_path = bundle.with_suffix(".json")
    if record_path.exists():
        # Never erase consumption on a reclaim retry.
        prior = _read_recovery_record(bundle, lease.lease_root)
        if prior["head"] != head:
            raise RuntimeError("reclaimed PR checkout bundle identity changed")
        return
    _write_recovery_record(record_path, {
        "version": 1, "producer": "lease_reclaim", "bundle_id": bundle.stem,
        "home": _recovery_home(lease.lease_root),
        "home_id": _recovery_home_id(lease.lease_root, create=True),
        "lease_root": str(lease.lease_root),
        "sha256": _bundle_digest(bundle), "lease": _metadata(lease),
        "branch": branch, "head": head, "published_head": refs.get(PUBLISHED_HEAD_REF),
        "created_at": datetime.now(UTC).isoformat(),
        "consumed": False, "wake_pending": superseded_by is None,
        **({"superseded_by": superseded_by} if superseded_by else {}),
    })


def _read_recovery_record(bundle: Path, root: Path) -> dict[str, Any]:
    record_path = bundle.with_suffix(".json")
    if (bundle.parent.is_symlink() or bundle.is_symlink() or record_path.is_symlink()
            or bundle.parent.resolve() != root / _RECOVERY_DIRECTORY):
        raise RuntimeError("recovery bundle path is redirected")
    try:
        record = json.loads(record_path.read_text(encoding="utf-8"))
        _validate_recovery_record(record, bundle, root)
        if record.get("sha256") != _bundle_digest(bundle):
            raise RuntimeError("recovery bundle provenance or integrity mismatch")
    except (OSError, ValueError) as exc:
        raise RuntimeError("recovery bundle manifest unavailable") from exc
    return record


def _validate_recovery_record(record: Any, bundle: Path, root: Path) -> None:
    if (not isinstance(record, dict) or record.get("version") != 1
            or record.get("producer") != "lease_reclaim"
            or record.get("bundle_id") != bundle.stem
            or record.get("home") != _recovery_home(root)
            or record.get("home_id") != _recovery_home_id(root)
            or record.get("lease_root") != str(root)
            or not isinstance(record.get("lease"), dict)
            or not isinstance(record.get("branch"), str)
            or not isinstance(record.get("head"), str)
            or not _SHA_RE.fullmatch(record["head"])
            or (record.get("published_head") is not None and (
                not isinstance(record["published_head"], str)
                or not _SHA_RE.fullmatch(record["published_head"])
            ))
            or type(record.get("consumed")) is not bool):
        raise RuntimeError("recovery bundle provenance or integrity mismatch")


def _recovery_entry(directory: int, name: str) -> os.stat_result | None:
    try:
        return os.stat(name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _same_recovery_entry(current: os.stat_result | None, expected: os.stat_result | None) -> bool:
    if current is None or expected is None:
        return current is expected
    # Reading the artifact can advance atime without changing its identity or contents.
    return (
        current.st_dev, current.st_ino, current.st_mode, current.st_size,
        current.st_mtime_ns, current.st_ctime_ns,
    ) == (
        expected.st_dev, expected.st_ino, expected.st_mode, expected.st_size,
        expected.st_mtime_ns, expected.st_ctime_ns,
    )


@contextmanager
def _open_recovery_file(directory: int, name: str, expected: os.stat_result):
    if not stat.S_ISREG(expected.st_mode):
        raise RuntimeError("recovery artifact is not a regular file")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        if not _same_recovery_entry(os.fstat(fd), expected):
            raise RuntimeError("recovery artifact changed during inspection")
        yield stream


def _recovery_pr_is_closed(record: dict[str, Any]) -> bool:
    from .forge import _client_for_repository

    repo = canonical_pr_repository(record["lease"].get("canonical_repo"))
    number = record["lease"].get("pr_number")
    if type(number) is not int or number < 1:
        return False
    snapshot = _client_for_repository(repo).get_pull_request_snapshot(repo, number)
    return (
        isinstance(snapshot, NormalizedPullRequestSnapshot)
        and snapshot.repo.casefold() == repo
        and type(snapshot.number) is int
        and snapshot.number == number
        and snapshot.state in {"closed", "merged"}
    )


def _remove_recovery_companion(directory: int, name: str) -> int:
    info = _recovery_entry(directory, name)
    if info is None:
        return 0
    if stat.S_ISDIR(info.st_mode) and name.endswith(".checkout"):
        if not shutil.rmtree.avoids_symlink_attacks:
            raise RuntimeError("symlink-safe recovery archive deletion is unavailable")
        fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
        try:
            size = disk_usage_bytes(fd)
        finally:
            os.close(fd)
        # Archived read-only directories, such as a module cache, must go too.
        rmtree_missing_ok(name, dir_fd=directory, make_writable=True)
        return size
    os.unlink(name, dir_fd=directory)  # Unlinks a symlink itself, never its target.
    return info.st_blocks * 512 if info.st_nlink == 1 else 0


def prune_pr_checkout_recovery(
    lease_root: Path, *, older_than: timedelta = timedelta(days=14), now: datetime | None = None,
) -> tuple[int, int]:
    """Return the number of expired recovery bundles removed and their allocated bytes."""
    from .worklink.daemon_service import directory_fd

    cutoff = (now or datetime.now(UTC)).timestamp() - older_than.total_seconds()
    deleted = freed_bytes = 0
    closed: dict[tuple[Any, Any], bool] = {}
    unanswered = False
    try:
        if lease_root.is_symlink():
            return 0, 0
        root = lease_root.resolve(strict=True)  # As in reclaim and restore: a parent may be a symlink.
        with directory_fd(root) as root_fd, directory_fd(root / _RECOVERY_DIRECTORY) as directory:
            names = os.listdir(directory)
            stems = sorted({Path(name).stem for name in names if name.endswith((".bundle", ".json"))})
            for stem in stems:
                bundle = root / _RECOVERY_DIRECTORY / f"{stem}.bundle"
                manifest = bundle.with_suffix(".json").name
                companions = tuple(bundle.with_suffix(suffix).name for suffix in (
                    ".worktree.tar.gz", ".checkout.tar.gz", ".checkout",
                ))
                try:
                    info = _recovery_entry(directory, bundle.name)
                    if info is not None and (not stat.S_ISREG(info.st_mode) or info.st_mtime >= cutoff):
                        continue
                    manifest_info = _recovery_entry(directory, manifest)
                    record = None
                    if manifest_info is not None:
                        with _open_recovery_file(directory, manifest, manifest_info) as stream:
                            record = json.load(stream)
                        _validate_recovery_record(record, bundle, root)
                        # A reclaim retry can reuse an older bundle: retention
                        # starts when its record was written.
                        created = record.get("created_at")
                        if created is not None and datetime.fromisoformat(str(created)).timestamp() >= cutoff:
                            continue
                        # Do not hold the restore lock across a network request.
                        # Ask once per PR, and stop asking once GitHub doesn't answer.
                        number = record["lease"].get("pr_number")
                        if type(number) is not int:
                            continue
                        pr = (canonical_pr_repository(record["lease"].get("canonical_repo")), number)
                        if pr not in closed:
                            if unanswered:
                                continue
                            closed[pr] = False
                            try:
                                closed[pr] = _recovery_pr_is_closed(record)
                            except RuntimeError as exc:
                                unanswered = getattr(exc, "retryable", False) is True
                                raise
                        if not closed[pr]:
                            continue
                    elif info is None:
                        continue

                    fcntl.flock(root_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    try:
                        # A restore or reclaim may have changed these artifacts during lookup.
                        if (not os.path.samestat(os.fstat(directory),
                                                 os.stat(_RECOVERY_DIRECTORY, dir_fd=root_fd, follow_symlinks=False))
                                or not _same_recovery_entry(_recovery_entry(directory, bundle.name), info)
                                or not _same_recovery_entry(_recovery_entry(directory, manifest), manifest_info)):
                            continue
                        if info is not None:
                            if record is not None:
                                with _open_recovery_file(directory, bundle.name, info) as stream:
                                    if hashlib.file_digest(stream, "sha256").hexdigest() != record.get("sha256"):
                                        continue
                            for name in companions:
                                freed_bytes += _remove_recovery_companion(directory, name)
                            freed_bytes += _remove_recovery_companion(directory, bundle.name)
                            deleted += 1
                        elif any(_recovery_entry(directory, name) is not None for name in companions):
                            # A manifest left by a failed unlink can be retried, but
                            # do not remove its record if an archive still survives.
                            continue
                        # The manifest must outlive the bundle. A failed bundle
                        # unlink must never turn a recorded PR into an orphan.
                        freed_bytes += _remove_recovery_companion(directory, manifest)
                    finally:
                        fcntl.flock(root_fd, fcntl.LOCK_UN)
                except (OSError, RuntimeError, ValueError, AttributeError):
                    continue
    except (OSError, ValueError):
        pass
    return deleted, freed_bytes


def pending_pr_checkout_lease_wakes(root: Path) -> list[tuple[Path, dict[str, Any]]]:
    """Recovery manifests are a durable wake outbox, not checkout authority."""
    if root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = root.resolve(strict=True)
    recovery = root / _RECOVERY_DIRECTORY
    if recovery.is_symlink():
        return []
    pending = []
    for bundle in sorted(recovery.glob("*.bundle")):
        try:
            record = _read_recovery_record(bundle, root)
            if record.get("wake_pending") is not True:
                continue
            if record["consumed"]:
                # An operator restore wakes a surviving target checkout.
                path = Path(record["restored_into"])
                ready = path.is_dir()
            else:
                # A reclamation wakes only after the source checkout is gone.
                path = Path(record["lease"]["path"])
                ready = not path.exists()
            if ready and path.parent == root and path.name != ".." and not path.is_symlink():
                pending.append((bundle, record))
        except (OSError, RuntimeError, KeyError, TypeError, ValueError):
            continue
    return pending


def acknowledge_pr_checkout_lease_wake(bundle: Path, root: Path) -> None:
    """Acknowledge only accepted delivery, preserving concurrent consumption."""
    fd = os.open(root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        record = _read_recovery_record(bundle, root)
        _write_recovery_record(bundle.with_suffix(".json"), {**record, "wake_pending": False})
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _inspect_recovery_bundle(
    bundle: Path, root: Path, *, runner: Runner = _default_runner,
) -> dict[str, Any]:
    """Read-only hints, NEVER provenance or admission authority."""
    entry: dict[str, Any] = {
        "bundle_id": bundle.stem, "status": "unverified", "pull_request": None,
        "branch": None, "head": None, "heads": {}, "branches": [],
        "created_at": None,
        "recovery": "operator action required: "
                    f"`mimir cultivate pr-lease recovery restore --unverified {bundle.stem}` or rebuild",
    }
    numbers: set[int] = set()
    # Even an unreadable bundle may have a useful (explicitly untrusted) hint.
    sidecar = bundle.with_suffix(".json")
    if not sidecar.is_symlink():
        try:
            raw = json.loads(sidecar.read_text(encoding="utf-8"))
            raw = raw.get("lease", {}) if isinstance(raw, dict) else {}
            if isinstance(raw, dict) and type(raw.get("pr_number")) is int:
                numbers.add(raw["pr_number"])
                entry["repository"] = raw.get("canonical_repo")
        except (OSError, ValueError):
            pass
    try:
        if bundle.is_symlink() or not bundle.is_file():
            raise RuntimeError("recovery bundle path is redirected or not a regular file")
        entry["created_at"] = datetime.fromtimestamp(bundle.stat().st_mtime, UTC).isoformat()
        output = _run(runner, ["git", "bundle", "list-heads", str(bundle)],
                      "recovery bundle heads unavailable")
        heads = {}
        for line in output.splitlines():
            sha, ref = line.split()
            if not _SHA_RE.fullmatch(sha):
                raise ValueError("invalid bundle head")
            heads[ref] = sha.lower()
        entry["heads"] = heads
        branches = sorted(ref.removeprefix("refs/heads/") for ref in heads
                          if ref.startswith("refs/heads/"))
        entry["branches"] = branches
        matching = [branch for branch in branches
                    if heads[f"refs/heads/{branch}"] == heads.get("HEAD")]
        branch = matching[0] if len(matching) == 1 else branches[0] if len(branches) == 1 else None
        entry.update(branch=branch, head=heads.get("HEAD") or (
            heads.get(f"refs/heads/{branch}") if branch else None))
        for ref in heads:
            match = re.fullmatch(r"refs/(?:pull/(\d+)/head|worklink-lease/(\d+)/[^/]+)", ref)
            if match:
                numbers.add(int(next(value for value in match.groups() if value)))
        # Branch suffixes are usually LEAF ISSUE numbers, not PR numbers.
        # Recover the PR from retained publication evidence, never guess it.
        evidence = Path(_recovery_home(root)) / "state/worklink/evidence"
        if branch and not evidence.is_symlink():
            for path in evidence.glob("*.json"):
                if path.is_symlink():
                    continue
                try:
                    record = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if not isinstance(record, dict) or record.get("branch") != branch:
                    continue
                url = record.get("pr_url")
                match = re.fullmatch(
                    r"https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/pull/([1-9][0-9]*)/?",
                    url if isinstance(url, str) else "",
                )
                if match:
                    numbers.add(int(match[2]))
                    entry["repository"] = match[1]
        # A surviving lease supplies hints only, never artifact authority.
        for path in root.iterdir():
            if path.name.startswith(".") or path.is_symlink() or not path.is_dir():
                continue
            try:
                lease = _lease_from_recorded_metadata(path, root)
            except RuntimeError:
                continue
            if lease.destination_ref in heads:
                numbers.add(lease.pr_number)
                entry["repository"] = lease.canonical_repo
    except (OSError, RuntimeError, ValueError) as exc:
        entry["inspection_error"] = str(exc)
    if len(numbers) == 1:
        entry["pull_request"] = numbers.pop()
    elif numbers:
        entry["identity_hints_conflict"] = True
    return entry


def _recovery_created_at(bundle: Path, record: dict[str, Any]) -> str:
    """Use artifact mtime for legacy manifests without a creation timestamp."""
    return record.get("created_at") or datetime.fromtimestamp(
        bundle.stat().st_mtime, UTC).isoformat()


def list_pr_lease_recovery(
    lease_root: Path | None = None,
) -> list[dict[str, Any]]:
    """Inventory retained bundles, including consumed and unverifiable artifacts."""
    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    recovery = root / _RECOVERY_DIRECTORY
    if recovery.is_symlink():
        raise RuntimeError("PR checkout lease recovery directory may not be a symlink")
    entries = []
    for bundle in sorted(recovery.glob("*.bundle")):
        try:
            record = _read_recovery_record(bundle, root)
        except RuntimeError as exc:
            entries.append({**_inspect_recovery_bundle(bundle, root), "reason": str(exc)})
            continue
        raw = record["lease"]
        entries.append({
            "bundle_id": bundle.stem, "repository": raw.get("canonical_repo"),
            "pull_request": raw.get("pr_number"), "scope_id": raw.get("scope_id"),
            "branch": record["branch"], "head": record["head"],
            "published_head": record.get("published_head"),
            "status": ("consumed" if record["consumed"] else
                       "superseded" if record.get("superseded_by") else "available"),
            **({"superseded_by": record["superseded_by"]} if record.get("superseded_by") else {}),
            "heads": _inspect_recovery_bundle(bundle, root)["heads"],
            "created_at": _recovery_created_at(bundle, record),
        })
    return entries


def _recovery_scope_matches(raw: dict[str, Any], scope: RepoPRActionScope) -> bool:
    if raw.get("scope_id") == scope.scope_id:
        return True
    # The consumed publication anchor may move on an ordinary remediation
    # event. Reconstruct only this field, not reviewed/approval heads or other
    # authority. The live remote and both ancestry relations are checked below.
    prior = _recorded_action_scope(raw)
    return (
        scope.event_type in {"pr_ci_failure", "pr_changes_requested_stale"}
        and prior is not None
        and replace(prior, observed_head_sha=scope.observed_head_sha).scope_id == scope.scope_id
    )


def _same_repair_scope_identity(prior: RepoPRActionScope, scope: RepoPRActionScope) -> bool:
    return all(getattr(prior, key) == getattr(scope, key) for key in (
        "principal", "canonical_repo", "canonical_origin", "canonical_root",
        "pr_number", "destination_ref", "head_repo", "head_remote",
    ))


def _recovery_identity(scope: RepoPRActionScope) -> dict[str, Any]:
    return {
        "canonical_repo": scope.canonical_repo,
        "canonical_origin": scope.canonical_origin,
        "source_root": str(Path(scope.canonical_root).resolve(strict=True)),
        "owner": scope.principal,
        "pr_number": scope.pr_number,
        "destination_ref": scope.destination_ref,
    }


def _recorded_explicit_restore_head(raw: dict[str, Any]) -> str | None:
    head = raw.get("explicit_restore_head")
    return head if isinstance(head, str) and _SHA_RE.fullmatch(head) else None


def _recorded_repair_publication(raw: dict[str, Any]) -> str | None:
    publication = raw.get("repair_publication_sha")
    if publication is not None and (not isinstance(publication, str) or not _SHA_RE.fullmatch(publication)):
        raise ValueError("invalid retained PR repair publication")
    return publication


def _restore_reclaimed_bundles(
    lease: PRCheckoutLease, scope: RepoPRActionScope, *,
    review_state: RepoReviewState | None, runner: Runner,
    attest_resume: Callable[[PRCheckoutLease], None] | None,
    bundle_id: str | None = None,
) -> tuple[PRCheckoutLease, tuple[str, ...]]:
    """Restore only fast-forward candidates while the caller holds the root lock."""
    if _review_only_scope(scope):
        return lease, ()
    root = lease.lease_root
    recovery = root / _RECOVERY_DIRECTORY
    if recovery.is_symlink():
        raise RuntimeError("PR checkout lease recovery directory may not be a symlink")
    eligible: list[tuple[Path, dict[str, Any]]] = []
    published = scope.observed_head_sha.lower()
    current = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "HEAD"],
                   "recovery target HEAD unavailable").lower()

    def ancestor(older: str, newer: str) -> bool:
        result = runner(["git", "-C", str(lease.path), "merge-base",
                         "--is-ancestor", older, newer])
        if result.returncode not in {0, 1}:
            raise RuntimeError("recovery bundle ancestry inspection failed")
        return result.returncode == 0

    def stranded(
        bundle: Path, record: dict[str, Any], detail: str, *, current_published: str | None = None,
    ) -> None:
        restore = f"`mimir cultivate pr-lease recovery restore {bundle.stem}`"
        notice = {
            "reason": "recovery_bundle_stranded", "bundle_id": bundle.stem,
            "head": record["head"], "published_head": current_published or published,
            "bundle_published_head": record.get("published_head") or "<missing>",
            "detail": detail,
            "recovery": (
                f"re-scope on the next ordinary PR event, or run {restore} with a current matching lease"
                if detail == "scoped_head_stale" else
                f"operator action required: obtain a current matching lease, then run {restore} or rebuild"
            ),
        }
        if review_state is not None:
            review_state.checkout_recovery_notices.append(notice)
        _report_retained_candidates("recovery_bundle_stranded", scope, [], **notice)

    expected = _recovery_identity(scope)
    for bundle in sorted(recovery.glob("*.bundle")):
        if bundle_id is not None and bundle.stem != bundle_id:
            continue
        try:
            record = _read_recovery_record(bundle, root)
        except RuntimeError as exc:
            if bundle_id is not None:
                raise
            hint = _inspect_recovery_bundle(bundle, root, runner=runner)
            if (hint["pull_request"] == scope.pr_number
                    and hint.get("repository", scope.canonical_repo) == scope.canonical_repo):
                message = (
                    f"unverified recovery bundle {bundle.stem} holds "
                    f"{hint['branch'] or '<unknown>'}@{hint['head'] or '<unknown>'}; "
                    "operator action required: "
                    f"`mimir cultivate pr-lease recovery restore --unverified {bundle.stem}` or rebuild"
                )
                notice = {"reason": "recovery_bundle_unverified", "bundle_id": bundle.stem,
                          "head": hint["head"] or "<unknown>", "message": message,
                          "detail": str(exc)}
                if review_state is not None:
                    review_state.checkout_recovery_notices.append(notice)
                _report_retained_candidates("recovery_bundle_unverified", scope, [], **notice)
            continue
        if record["consumed"]:
            continue
        if bundle_id is None and record.get("superseded_by"):
            continue
        # Head movement changes the composite scope id. Re-derive that consumed
        # fact only; incompatible authority and rewritten publication history
        # still deserve a diagnosis rather than silently disappearing.
        same_identity = all(record["lease"].get(key) == value for key, value in expected.items())
        if not same_identity:
            continue
        scope_matches = _recovery_scope_matches(record["lease"], scope)
        # A later ordinary turn may recover its own work without inheriting the
        # producing event's authority. Bind both recorded identities, require the
        # same publication anchor, and attest under the NEW scope below.
        prior = _recorded_action_scope(record["lease"])
        attested_restore = (
            attest_resume is not None
            and record.get("published_head") == published
            and prior is not None
            and _same_repair_scope_identity(prior, scope)
        )
        scope_matches = scope_matches or attested_restore
        if not scope_matches and record.get("published_head") == published:
            stranded(bundle, record, "scope_authority_mismatch")
            continue
        if record["branch"] != scope.head_ref:
            stranded(bundle, record, "branch_mismatch")
            continue
        if not record.get("published_head"):
            stranded(bundle, record, "missing_publication_proof")
            continue
        # Import only into private refs; never let a bundle update work/published
        # refs until its advertised identities and both ancestry checks pass.
        prefix = f"refs/mimir/pr-checkout-lease/recovery/{uuid.uuid4().hex}"
        try:
            _run(runner, ["git", "-C", str(lease.path), "bundle", "verify", str(bundle)],
                 "recovery bundle verification failed")
            for source, target, sha in (
                (scope.destination_ref, f"{prefix}/work", record["head"]),
                (PUBLISHED_HEAD_REF, f"{prefix}/published", record["published_head"]),
            ):
                _run(runner, ["git", "-C", str(lease.path), "fetch", "--no-tags",
                              "--no-write-fetch-head", str(bundle), f"{source}:{target}"],
                     "recovery bundle fetch failed")
                actual = _run(runner, ["git", "-C", str(lease.path), "rev-parse",
                                      f"{target}^{{commit}}"], "recovery ref unavailable").lower()
                if actual != sha:
                    raise RuntimeError("recovery bundle advertised head mismatch")
            if not ancestor(record["published_head"], published):
                stranded(bundle, record, "published_history_rewritten")
            elif not ancestor(published, record["head"]):
                stranded(bundle, record, "work_not_descendant")
            elif record["head"] == published:
                stranded(bundle, record, "no_unpublished_commits")
            elif (bundle_id is None and
                  not bundle.with_suffix(".worktree.tar.gz").exists() and
                  _recorded_explicit_restore_head(record["lease"]) != record["head"] and
                  _maintenance_only_merge(lease.path, prior, record["head"], record["published_head"])):
                _supersede_recovery_bundle(bundle, record, _MAINTENANCE_SUPERSEDED)
            elif not ancestor(current, record["head"]):
                stranded(bundle, record, "lease_head_not_ancestor")
            elif not scope_matches:
                stranded(bundle, record, "scope_mismatch")
            elif record["head"] != current or bundle_id is not None:
                # An operator can select a refusal snapshot of the current
                # checkout to re-attest it and request a wake without a reset.
                eligible.append((bundle, record))
        finally:
            for ref in ("work", "published"):
                _run(runner, ["git", "-C", str(lease.path), "update-ref", "-d", f"{prefix}/{ref}"],
                     "recovery temporary ref cleanup failed")
    if not eligible:
        return lease, ()
    bundle, record = eligible[0]
    if len(eligible) > 1:
        # Equal heads retain the newest representative. Prune ancestors before
        # choosing by time: a descendant wins even if its manifest is older.
        ranked = sorted(eligible, key=lambda item: (
            datetime.fromisoformat(_recovery_created_at(*item)), item[0].stem,
        ), reverse=True)
        heads: dict[str, tuple[Path, dict[str, Any]]] = {}
        for bundle, record in ranked:
            heads.setdefault(record["head"], (bundle, record))
        tips = [
            (bundle, record) for bundle, record in heads.values()
            if not any(
                record["head"] != other_head and ancestor(record["head"], other_head)
                for other_head in heads
            )
        ]
        bundle, record = tips[0]
    assert_live_pr_checkout_lease(lease)
    _assert_pr_checkout_unreserved(scope.canonical_repo, scope.pr_number)
    if (_retained_branch(lease.path, runner) != scope.head_ref
            or _run(runner, ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
                    "recovery target origin unavailable") != scope.canonical_origin):
        raise RuntimeError("recovery target identity mismatch")
    if _run(runner, ["git", "-C", str(lease.path), "status", "--porcelain=v1",
                     "--untracked-files=all"], "recovery target status unavailable"):
        raise DirtyPRCheckoutLeaseRefusal(lease)
    _assert_self_contained_checkout(lease.path, runner=runner)
    _run(runner, ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
                  scope.checkout_ref or scope.destination_ref], "recovery PR head fetch failed")
    remote_head = _run(
        runner, ["git", "-C", str(lease.path), "rev-parse", "FETCH_HEAD^{commit}"],
        "recovery PR head unavailable",
    ).lower()
    if remote_head != published:
        stranded(bundle, record, "scoped_head_stale", current_published=remote_head)
        return lease, ()
    candidate = replace(
        lease, head_sha=record["head"], recovered=True,
        lineage=_recorded_lineage(record["lease"]),
        explicit_restore_head=(
            record["head"] if bundle_id is not None
            else _recorded_explicit_restore_head(record["lease"])
        ),
    )
    if record["lease"].get("base_sha") != lease.base_sha:
        # Keep the base whose commits were excluded from producing-turn lineage.
        # Substituting today's base would either reject legitimate old base
        # merges or misclassify their history. Attestation verifies its ancestry.
        base = _recorded_verified_base(record["lease"])
        if base is None or base != record["lease"].get("base_sha"):
            stranded(bundle, record, "unverified_bundle_base")
            return lease, ()
        candidate = replace(candidate, base_sha=base, verified_base_sha=base)
    metadata = lease.path / _METADATA
    before = metadata.read_text(encoding="utf-8")
    try:
        _run(runner, ["git", "-C", str(lease.path), "merge", "--ff-only", record["head"]],
             "recovery branch fast-forward failed")
        _write_recovery_record(metadata, _metadata(candidate))
        # Ordinary attestation reads the newly persisted candidate and its
        # original producing-turn lineage; no trusted defaults are invented.
        _attest_resume_candidate(candidate, scope, record["head"], review_state,
                                 attest_resume, prior=candidate)
        _write_recovery_record(bundle.with_suffix(".json"), {
            **record, "consumed": True, "restored_into": str(lease.path),
            "wake_pending": bundle_id is not None,
            "commit_range": f"{published}..{record['head']}",
        })
    except BaseException as exc:
        _run(runner, ["git", "-C", str(lease.path), "reset", "--hard", current],
             "recovery rollback failed")
        metadata.write_text(before, encoding="utf-8")
        if review_state is not None:
            review_state.attach_checkout_lease(lease)
            review_state.record_git_head(scope.scope_id, current)
        if isinstance(exc, LeaseAttestationRefusal):
            stranded(bundle, record, "lineage_attestation_failed")
            if bundle_id is None:
                return lease, ()
        raise
    if bundle_id is None:
        for other_bundle, other_record in eligible:
            if other_bundle == bundle:
                continue
            _write_recovery_record(other_bundle.with_suffix(".json"), {
                **other_record, "superseded_by": bundle.stem,
            })
            notice = {
                "reason": "recovery_bundle_superseded", "bundle_id": other_bundle.stem,
                "head": other_record["head"], "superseded_by": bundle.stem,
                "recovery": "operator restore available: "
                            f"`mimir cultivate pr-lease recovery restore {other_bundle.stem}`",
            }
            if review_state is not None:
                review_state.checkout_recovery_notices.append(notice)
            _report_retained_candidates("recovery_bundle_superseded", scope, [], **notice)
    if review_state is not None:
        review_state.attach_checkout_lease(candidate)
        review_state.record_git_head(scope.scope_id, record["head"])
    _report_retained_candidates(
        "pr_checkout_lease_recovery_restored", scope, [(lease.path, record["head"])],
        bundle_id=bundle.stem, commit_range=f"{published}..{record['head']}",
        published_head=published, head=record["head"],
    )
    return candidate, (record["head"],)


def _assert_unverified_recovery_operator() -> None:
    from mimir._context import get_current_turn

    # A flag, TTY or environment variable is not proof of a human. Deployed
    # agent shells are unprivileged; require the host/container root operator.
    if os.getuid() != 0 or os.geteuid() != 0 or get_current_turn() is not None:
        raise RuntimeError(
            "unverified recovery is unavailable to agents; operator action required: "
            "run `mimir cultivate pr-lease recovery restore --unverified <id>` "
            "as root outside an agent turn"
        )


def _log_operator_recovery_event(root: Path, event_type: str, **fields: Any) -> None:
    from mimir.event_logger import EventLogger

    # Standalone operator CLI does not initialize the server's telemetry
    # singleton. Use a dedicated durable journal, not best-effort telemetry.
    EventLogger(root / _RECOVERY_DIRECTORY / "operator-events.jsonl",
                session_id="pr-lease-recovery").log_durable_sync(event_type, **fields)


def _restore_unverified_bundle(bundle: Path, root: Path) -> dict[str, Any]:
    """Export untrusted history for operator review, never mint lease attestation."""
    from .forge import _client
    from .scheduler import active_pr_checkout_lease_paths

    _assert_unverified_recovery_operator()
    if (bundle.parent.is_symlink() or bundle.is_symlink()
            or bundle.parent.resolve() != root / _RECOVERY_DIRECTORY):
        raise RuntimeError("recovery path is redirected; operator action required: repair the path")
    hint = _inspect_recovery_bundle(bundle, root)
    if hint.get("inspection_error") or not hint["heads"] or not hint["branch"] or not hint["head"]:
        raise RuntimeError(
            "recovery heads are unreadable or ambiguous; operator action required: "
            "inspect with `git bundle list-heads` and rebuild"
        )
    digest = _bundle_digest(bundle)
    print(json.dumps({**hint, "sha256": digest, "destination": "operator-only checkout"},
                     sort_keys=True), file=sys.stderr, flush=True)
    matches = []
    for path in sorted(root.iterdir()):
        if path.name.startswith(".") or path.is_symlink() or not path.is_dir():
            continue
        try:
            lease = _lease_from_recorded_metadata(path, root)
        except RuntimeError:
            continue
        # Hints do not select a repository by themselves: require one live
        # server-issued lease matching the advertised PR branch and PR hint.
        if (lease.is_active and lease.action_scope is not None
                and lease.destination_ref == f"refs/heads/{hint['branch']}"
                and not hint.get("identity_hints_conflict")
                and lease.pr_number == hint["pull_request"]
                and hint.get("repository", lease.canonical_repo) == lease.canonical_repo):
            matches.append(lease)
    if len(matches) != 1:
        raise RuntimeError(
            "recovery requires exactly one current lease for the bundle's PR; "
            "operator action required: acquire a fresh PR lease, then run restore again"
        )
    lease = matches[0]
    if lease.path.resolve() in {p.resolve() for p in active_pr_checkout_lease_paths()}:
        raise RuntimeError(
            "recovery cannot inspect a lease attached to a live turn; "
            "operator action required: stop the turn before restoring"
        )
    assert_live_pr_checkout_lease(lease)
    _assert_pr_checkout_unreserved(lease.canonical_repo, lease.pr_number)
    scope = lease.action_scope
    assert scope is not None
    target = bundle.parent / f"operator-{bundle.stem}"
    try:
        target.mkdir(mode=0o700)
    except FileExistsError as exc:
        raise RuntimeError(
            f"operator recovery destination already exists at {target}; "
            "operator action required: inspect the prior recovery checkout"
        ) from exc
    runner = _default_runner
    # No checkout of untrusted content until live ancestry and the audit pass.
    # This directory has no lease metadata, lineage, or automatic resume path.
    _run(runner, ["git", "init", "--template=", str(target)], "operator recovery init failed")
    _run(runner, ["git", "-C", str(target), "remote", "add", "origin", scope.canonical_origin],
         "operator recovery origin failed")

    def fetch_published() -> str:
        _run(runner, ["git", "-C", str(target), "fetch", "--no-tags", "origin",
                      scope.checkout_ref or scope.destination_ref], "recovery PR head fetch failed")
        return _run(runner, ["git", "-C", str(target), "rev-parse", "FETCH_HEAD^{commit}"],
                    "recovery PR head unavailable").lower()

    published = fetch_published()
    _run(runner, ["git", "-C", str(target), "bundle", "verify", str(bundle)],
         "operator recovery bundle verification failed")
    work_ref = "refs/mimir/operator-recovery"
    _run(runner, ["git", "-C", str(target), "fetch", "--no-tags", "--no-write-fetch-head",
                  str(bundle), f"refs/heads/{hint['branch']}:{work_ref}"],
         "operator recovery bundle fetch failed")
    actual = _run(runner, ["git", "-C", str(target), "rev-parse", f"{work_ref}^{{commit}}"],
                  "operator recovery head unavailable").lower()
    if actual != hint["head"] or _bundle_digest(bundle) != digest:
        raise RuntimeError(
            "recovery bundle changed after inspection; operator action required: inspect and restore again"
        )
    ancestry = runner(["git", "-C", str(target), "merge-base", "--is-ancestor", published, actual])
    if ancestry.returncode != 0:
        raise RuntimeError(
            "unverified recovery work_not_descendant of current published head; "
            "operator action required: rebuild on the current published head"
        )
    audit = {
        "bundle_id": bundle.stem, "repository": scope.canonical_repo,
        "pull_request": scope.pr_number, "head": actual, "published_head": published,
        "sha256": digest, "path": str(target), "unverified": True,
    }
    # Failure to comment or log prevents the checkout effect. Retain imported
    # private objects for diagnosis; do not alter the original bundle/manifest.
    _client(scope).add_pull_request_comment(
        scope, f"Operator recovery of **unverified** bundle `{bundle.stem}`: "
        f"`{hint['branch']}@{actual}`, SHA256 `{digest}`, descends from current published "
        f"`{published}`. Restoring into an operator-only checkout for review; "
        "no agent lease attestation or push authority is granted.",
    )
    _log_operator_recovery_event(root, "pr_checkout_lease_unverified_recovery_authorized", **audit)
    # Effect-time verification is distinct from discovery and audit transport.
    # Never check out against a head that moved during inspection or commenting.
    if fetch_published() != published:
        raise RuntimeError(
            "published head moved during recovery; operator action required: "
            "inspect the retained operator checkout and rebuild on the new head"
        )
    _run(runner, ["git", "-C", str(target), "-c", "core.hooksPath=/dev/null",
                  "checkout", "--detach", actual], "operator recovery checkout failed")
    _write_recovery_record(target / ".git/mimir-operator-recovery.json", audit)
    _log_operator_recovery_event(root, "pr_checkout_lease_unverified_recovery_restored", **audit)
    return {
        **audit, "status": "restored", "heads": hint["heads"],
        "recovery": "operator action required: review this untrusted checkout before publishing, or rebuild",
    }


def restore_pr_lease_recovery(
    bundle_id: str, lease_root: Path | None = None, *, unverified: bool = False,
) -> dict[str, Any]:
    """Verified lease admission, or isolated untrusted root-operator export."""
    from mimir.access_control import pr_checkout_lease_attestation
    from mimir.models import AuthContext, TurnInteractivity
    from .forge import _client, pr_trust_verdict
    from .scheduler import active_pr_checkout_lease_paths

    if unverified:
        _assert_unverified_recovery_operator()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}", bundle_id):
        raise ValueError("invalid recovery bundle id")
    restore_command = f"mimir cultivate pr-lease recovery restore {'--unverified ' if unverified else ''}{bundle_id}"
    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    bundle = root / _RECOVERY_DIRECTORY / f"{bundle_id}.bundle"

    def current_writer(record: dict) -> PRCheckoutLease:
        raw = record["lease"]
        matches = []
        for path in sorted(root.iterdir()):
            if path.name.startswith(".") or path.is_symlink() or not path.is_dir():
                continue
            try:
                lease = _lease_from_recorded_metadata(path, root)
            except RuntimeError:
                continue
            if (lease.canonical_repo == raw.get("canonical_repo")
                    and lease.pr_number == raw.get("pr_number")
                    and not lease.review_only and lease.is_active):
                matches.append(lease)
        if len(matches) != 1:
            raise RuntimeError("recovery requires exactly one current lease for the bundle's PR")
        return matches[0]

    def restore_locked(lease: PRCheckoutLease, scope: RepoPRActionScope) -> dict:
        if lease.path.resolve() in {p.resolve() for p in active_pr_checkout_lease_paths()}:
            raise RuntimeError("recovery cannot modify a lease attached to a live turn")
        state = RepoReviewState(scope)
        state.attach_checkout_lease(lease)
        context = AuthContext(
            principal=scope.principal, canonical_principal=scope.principal,
            roles=("owner",), event_ingress="cli", trigger="operator",
            channel_id=None, interactivity=TurnInteractivity.INTERACTIVE,
            repo_pr_action_scope=scope, repo_review_state=state,
        )

        def attest(candidate: PRCheckoutLease) -> None:
            from mimir.plugins.core import policy_scope
            from mimir.plugins.manager import load_plugins

            context.ifc_state.pr_checkout_author_trust[scope.scope_id] = pr_trust_verdict(
                context, scope, _client(scope),
            )
            # Operator commands are discoverable even without MIMIR_PLUGINS;
            # their attestation must still use Cultivate's normal policy hooks.
            with policy_scope(load_plugins(enable="cultivate").policy):
                verdict = pr_checkout_lease_attestation(context, scope, candidate)
            if not verdict.ok:
                raise LeaseAttestationRefusal(verdict.reason, existing=True)

        restored, candidates = _restore_reclaimed_bundles(
            lease, scope, review_state=state, runner=_default_runner,
            attest_resume=attest, bundle_id=bundle_id,
        )
        return {
            "status": ("restored" if candidates else
                       "recovery_bundle_stranded" if state.checkout_recovery_notices else "not_eligible"),
            "bundle_id": bundle_id, "path": str(restored.path),
            "candidate_commits": candidates, "notices": state.checkout_recovery_notices,
            "wake_pending": bool(candidates),
            **({"recovery": "operator action required: obtain a current matching lease, then run "
                            f"`{restore_command}` or rebuild"}
               if not candidates else {}),
        }

    try:
        if unverified:
            fd = os.open(root, os.O_RDONLY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                return _restore_unverified_bundle(bundle, root)
            finally:
                os.close(fd)
        # Preliminary manifest and bundle verification also reads the artifact.
        # Release this read lock before acquiring PR admission, then re-read
        # under the exclusive lease-root lock before making any changes.
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            _lock_pr_lease_root(fd, fcntl.LOCK_SH)
            record = _read_recovery_record(bundle, root)
        finally:
            os.close(fd)
        if record["consumed"]:
            return {"status": "consumed", "bundle_id": bundle_id}
        candidate = current_writer(record)
        scope = candidate.action_scope
        if scope is None:
            raise RuntimeError("current lease has no verifiable action scope")
        with _legacy_pr_admission(scope):
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                _lock_pr_lease_root(fd, fcntl.LOCK_EX)
                record = _read_recovery_record(bundle, root)
                if record["consumed"]:
                    return {"status": "consumed", "bundle_id": bundle_id}
                lease = current_writer(record)
                if lease != candidate:
                    raise RuntimeError("current writable lease changed during recovery admission")
                return restore_locked(lease, scope)
            finally:
                os.close(fd)
    except (RuntimeError, LeaseAttestationRefusal, RepoTestPendingRefusal) as exc:
        if "operator action required:" not in str(exc):
            exc.args = (f"{exc}; operator action required: repair the reported condition "
                        f"and run `{restore_command}`, or rebuild",)
        raise


def _supersede_recovery_bundle(bundle: Path, record: dict[str, Any], reason: str) -> None:
    _write_recovery_record(bundle.with_suffix(".json"), {
        **record, "superseded_by": reason, "wake_pending": False, "consumed": False,
    })


_MAINTENANCE_EVENT = "pr_mergeability_rebase"
_MAINTENANCE_SUPERSEDED = "unpublished base update"


def _maintenance_only_merge(
    path: Path, scope: RepoPRActionScope | None, head: str, published: str | None,
) -> bool:
    """Prove the candidate is exactly the mechanical merge of the scoped heads."""
    if (scope is None or scope.event_type != _MAINTENANCE_EVENT
            or published != scope.observed_head_sha.lower()):
        return False
    base = scope.observed_base_sha.lower()
    if not all(_SHA_RE.fullmatch(sha) for sha in (head, published, base)):
        return False
    # Parents alone cannot distinguish a mechanical merge from one with manual
    # edits. Replay without checkout-local config, attributes overrides or refs.
    import tempfile

    objects = path / ".git" / "objects"
    if objects.resolve() != objects or not objects.is_dir():
        return False
    with tempfile.TemporaryDirectory(prefix=".pr-merge-proof-", dir=path.parent) as scratch:
        initialized = hardened_git_command(Path(scratch), ("init", "--bare", "--template="))
        if initialized.returncode != 0:
            return False
        # Quoting keeps Git from treating a colon in this path as a separator.
        env = {
            **_sanitized_git_env(),
            "GIT_ALTERNATE_OBJECT_DIRECTORIES": json.dumps(str(objects), ensure_ascii=False),
        }

        def inspect_git(*args: str) -> str:
            result = _bounded_subprocess_runner(
                (str(_DEFAULT_GIT), "-C", scratch, *args), env=env,
                timeout=_DEFAULT_TIMEOUT_SECONDS, output_limit=_DEFAULT_OUTPUT_BYTES,
            )
            return "" if result.returncode or result.timed_out or result.output_limited else result.stdout.strip()

        lines = inspect_git("show", "-s", "--format=%P%n%T", head).splitlines()
        return (
            len(lines) == 2
            and lines[0].split() == [published, base]
            and inspect_git("merge-tree", "--write-tree", published, base) == lines[1]
        )


def _supersede_maintenance_checkout(
    lease: PRCheckoutLease, *, runner: Runner, attached: bool = False,
) -> dict[str, str] | None:
    """Retire one abandoned checkout under the lease-root lock."""
    from .scheduler import active_pr_checkout_lease_paths

    scope = lease.action_scope
    if (scope is None or scope.event_type != _MAINTENANCE_EVENT
            or lease.head_sha == scope.observed_head_sha or _pending_pr_checkout_job(lease)
            or (not attached and lease.path in active_pr_checkout_lease_paths())):
        return None
    git = ["git", "-C", str(lease.path)]
    head = _run(runner, [*git, "rev-parse", "--verify", "HEAD"],
                "maintenance checkout HEAD unavailable")
    published = runner([*git, "rev-parse", "--verify", f"{PUBLISHED_HEAD_REF}^{{commit}}"])
    if published.returncode != 0 or head != lease.head_sha or head == lease.explicit_restore_head:
        return None
    if not _maintenance_only_merge(lease.path, scope, head, published.stdout.strip()):
        return None
    if (interrupted_pr_checkout(lease, scope, runner=runner) is not None
            or _run(runner, [*git, "status", "--porcelain=v1", "--untracked-files=all"],
                    "maintenance checkout status unavailable")):
        return None
    notice = _archive_superseded_lease(
        lease, reason=_MAINTENANCE_SUPERSEDED, runner=runner, attached=lease if attached else None,
    )
    _release_repo_test_reservation(lease)
    lease.revoke()
    return notice


def _archive_superseded_lease(
    lease: PRCheckoutLease, *, reason: str, runner: Runner,
    attached: PRCheckoutLease | None = None,
) -> dict[str, str]:
    """Archive under the recovery directory, outside every live lease scan."""
    from .scheduler import active_pr_checkout_lease_paths

    if lease.pinned_review:
        raise RuntimeError("pinned review checkouts are disposable and cannot be archived")

    def assert_retained() -> None:
        if (lease.path in {path.resolve() for path in active_pr_checkout_lease_paths()}
                and attached is None):
            raise RuntimeError("cannot discard a lease attached to a live turn")
        _assert_pr_checkout_unreserved(lease.canonical_repo, lease.pr_number)

    assert_retained()
    _assert_self_contained_checkout(lease.path, runner=runner)
    branch = _retained_branch(lease.path, runner)
    origin = _run(runner, ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
                  "retained checkout origin unavailable")
    if f"refs/heads/{branch}" != lease.destination_ref or origin != lease.canonical_origin:
        raise RuntimeError("retained checkout Git identity does not match its lease")
    head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                "retained checkout HEAD unavailable")
    # A framework lease can retain its identity across several restarts. Each
    # archive needs its own name; the checkout itself is moved without edits.
    archive_lease = replace(lease, recovery_id=uuid.uuid4().hex)
    bundle = _preserve_checkout_head(archive_lease, head, runner)
    _record_reclaimed_bundle(archive_lease, bundle, runner, superseded_by=reason)
    assert_retained()
    archive = bundle.with_suffix(".checkout")
    os.rename(lease.path, archive)
    return {
        "status": "superseded", "bundle_id": bundle.stem, "head": head, "archive": str(archive),
        "recovery": f"mimir cultivate pr-lease recovery restore {bundle.stem}",
    }


def discard_pr_lease_recovery(
    target_id: str, lease_root: Path | None = None, *, runner: Runner = _default_runner,
) -> dict[str, Any]:
    """Stop automatic resumption without deleting a bundle or checkout."""
    from mimir._context import get_current_turn

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}", target_id):
        raise ValueError("invalid recovery bundle or lease id")
    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    # Run as the lease-root owner so new recovery files remain readable and
    # writable by the daemon. The operator has the same filesystem authority.
    owner = root.stat().st_uid
    if os.getuid() != owner or os.geteuid() != owner or get_current_turn() is not None:
        raise RuntimeError("run recovery discard as the lease-root owner outside an agent turn")
    fd = os.open(root, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        bundle = root / _RECOVERY_DIRECTORY / f"{target_id}.bundle"
        if bundle.parent.is_symlink():
            raise RuntimeError("PR checkout lease recovery directory may not be a symlink")
        if bundle.exists() or bundle.is_symlink():
            record = _read_recovery_record(bundle, root)
            _supersede_recovery_bundle(bundle, record, "operator discard")
            return {
                "status": "superseded", "bundle_id": target_id, "head": record["head"],
                "recovery": f"mimir cultivate pr-lease recovery restore {target_id}",
            }
        path = _safe_lease_path(root, root / target_id, must_exist=True)
        if _disposition_lease_record(path, root) is None:
            raise RuntimeError("PR checkout lease disposition metadata is invalid")
        lease = _lease_from_recorded_metadata(path, root)
        return _archive_superseded_lease(lease, reason="operator discard", runner=runner)
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _disposition_lease_record(path: Path, root: Path) -> dict[str, Any] | None:
    metadata = path / _METADATA
    if metadata.is_symlink() or metadata.parent.is_symlink():
        return None
    try:
        raw = json.loads(metadata.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if isinstance(raw, dict) and raw.get("path") == str(path) and raw.get("lease_root") == str(root):
        return raw
    return None


def _checkout_from_published(
    scope: RepoPRActionScope, root: Path, *, ttl: timedelta, runner: Runner,
    review_state: RepoReviewState | None, attached: PRCheckoutLease | None,
) -> PRCheckoutLease:
    """Start from the verified remote head and supersede this PR's retained work."""
    expected = _recovery_identity(scope)
    recovery = root / _RECOVERY_DIRECTORY
    if recovery.is_symlink():
        raise RuntimeError("PR checkout lease recovery directory may not be a symlink")
    leases = []
    for path in sorted(root.iterdir()):
        if path.name.startswith(".") or path.is_symlink() or not path.is_dir():
            continue
        raw = _disposition_lease_record(path, root)
        if (raw is not None and raw.get("pinned_review") is not True
                and all(raw.get(key) == value for key, value in expected.items())):
            leases.append(_lease_from_recorded_metadata(path, root))
    if attached is not None:
        assert_live_pr_checkout_lease(attached)
        if attached.scope_id != scope.scope_id or not any(lease.path == attached.path for lease in leases):
            raise RuntimeError("attached PR checkout does not match abandonment scope")
    bundles = []
    for bundle in sorted(recovery.glob("*.bundle")):
        try:
            record = _read_recovery_record(bundle, root)
        except RuntimeError:
            continue  # Unverified artifacts are already ineligible for automatic resume.
        if (not record["consumed"] and not record.get("superseded_by")
                and all(record["lease"].get(key) == value for key, value in expected.items())):
            bundles.append((bundle, record))

    # Fetch and verify the exact scoped PR head before changing disposition.
    fresh = _create_pr_checkout_lease_locked(scope, owner=scope.principal, lease_root=root, ttl=ttl, runner=runner)
    try:
        for lease in leases:
            current = attached if attached is not None and lease.path == attached.path else None
            notice = _archive_superseded_lease(
                lease, reason="checkout from published head", runner=runner, attached=current,
            )
            if review_state is not None:
                review_state.checkout_recovery_notices.append(notice)
        for bundle, record in bundles:
            _supersede_recovery_bundle(bundle, record, "checkout from published head")
        if attached is not None:
            # Framework follow-on grants bind the path and recovery id. The
            # archived directory is intact, and the fresh tree inherits only
            # that identity and the original lease timing.
            replacement = replace(
                fresh, path=attached.path, recovery_id=attached.recovery_id,
                created_at=attached.created_at, expires_at=attached.expires_at,
            )
            _write_recovery_record(fresh.path / _METADATA, _metadata(replacement))
            os.rename(fresh.path, replacement.path)
            attached.revoke()
            if review_state is not None:
                review_state.revoke_checkout_lease(attached)
            fresh = replacement
    except BaseException:
        # Only the unused clone can be removed; archived checkouts stay intact.
        rmtree_missing_ok(fresh.path)
        raise
    if review_state is not None:
        review_state.attach_checkout_lease(fresh)
        review_state.record_git_head(scope.scope_id, fresh.head_sha)
    return fresh


def _recover_retained_checkout(
    lease: PRCheckoutLease,
    *,
    head: str,
    dirty: bool,
    runner: Runner,
) -> Path:
    """Preserve all retained state before releasing its checkout directory."""
    try:
        bundle = _preserve_checkout_head(lease, head, runner)
        if not bundle.is_file() or bundle.stat().st_size == 0:
            raise RuntimeError("recovery bundle was not confirmed present and non-empty")
        if dirty:
            archive = _preserve_dirty_worktree(lease, bundle)
            if not archive.is_file() or archive.stat().st_size == 0:
                raise RuntimeError("dirty-worktree recovery archive was not confirmed")
    except (OSError, RuntimeError, tarfile.TarError) as exc:
        raise RuntimeError(
            "PR checkout lease recovery failed; lease retained at "
            f"{lease.path} with HEAD {head}. Operator must preserve the checkout "
            f"and recover or publish its work manually: {exc}"
        ) from exc
    return bundle


def _mark_lease_unreclaimable(
    lease: PRCheckoutLease,
    *,
    observed_at: datetime,
    error: str,
) -> None:
    marker = lease.path / _RECLAMATION_METADATA
    staging = marker.with_name(f".{marker.name}.{uuid.uuid4().hex}.tmp")
    record = {
        "version": 1,
        "classification": "unreclaimable",
        "lease": lease.path.name,
        "path": str(lease.path),
        "recovery_id": lease.recovery_id,
        "decided_at": observed_at.isoformat(),
        "error": error,
    }
    try:
        staging.write_text(json.dumps(record, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(staging, marker)
    finally:
        staging.unlink(missing_ok=True)


class _LeaseBecameActive(Exception):
    """A live turn attached to a lease during reclamation proof."""


def _reclaim_tombstone(lease: PRCheckoutLease, active_paths: Callable[[], set[Path]],
                       on_step: Callable[[str], None]) -> None:
    # The caller holds the root flock. Recheck immediately before removing the
    # live name: Git commands during proof/bundling can attach a live turn.
    on_step("rename")
    if lease.path.resolve(strict=False) in active_paths() or _pending_pr_checkout_job(lease):
        raise _LeaseBecameActive
    tombstone = lease.lease_root / f"{_TOMBSTONE_PREFIX}{lease.path.name}-{uuid.uuid4().hex}"
    os.rename(lease.path, tombstone)
    _release_repo_test_reservation(lease)
    on_step("delete")
    rmtree_missing_ok(tombstone)


def reclaim_expired_pr_checkout_leases(
    lease_root: Path,
    *,
    active_paths: set[Path] | Callable[[], set[Path]] | None = None,
    now: datetime | None = None,
    runner: Runner = _default_runner,
    event_logger: Callable[..., None] | None = None,
) -> list[PRCheckoutLeaseReclamation]:
    """Safely reclaim expired leases not attached to a live turn or test job."""
    if lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = lease_root.resolve(strict=True)
    observed_at = now or datetime.now(UTC)
    if observed_at.tzinfo is None:
        raise ValueError("PR checkout lease reclamation time must be timezone-aware")
    if event_logger is None:
        from mimir.event_logger import log_event_sync

        event_logger = log_event_sync
    results: list[PRCheckoutLeaseReclamation] = []
    directory_fd = os.open(root, os.O_RDONLY)
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
        def active() -> set[Path]:
            current = active_paths() if callable(active_paths) else active_paths
            return {path.resolve(strict=False) for path in (current or set())}

        for tombstone in sorted(root.glob(f"{_TOMBSTONE_PREFIX}*")):
            if tombstone.is_symlink() or not tombstone.is_dir():
                continue
            try:
                rmtree_missing_ok(tombstone)
            except OSError as exc:
                name = tombstone.name.removeprefix(_TOMBSTONE_PREFIX).rsplit("-", 1)[0]
                event_logger(
                    "pr_checkout_lease_reclaim_failed", lease=name,
                    recovery_id=name.rsplit("-", 1)[-1], step="delete", error=str(exc),
                )
        for path in sorted(root.iterdir()):
            if path.name.startswith(".") or not path.is_dir() or path.is_symlink():
                continue
            if (path / _RECLAMATION_METADATA).is_file():
                continue
            try:
                lease = _lease_from_recorded_metadata(path, root)
            except RuntimeError:
                continue
            if (
                observed_at < lease.expires_at or path.resolve(strict=False) in active()
                or _pending_pr_checkout_job(lease)
            ):
                continue
            size_bytes = 0
            proof = False
            error: str | None = None
            reclaimed = False
            recovery_bundle: Path | None = None
            canonical_origin_contains_head: bool | None = None
            head = lease.head_sha
            step = "proof"

            def on_step(value: str) -> None:
                nonlocal step
                step = value

            def delete_verified(_lease: PRCheckoutLease) -> None:
                bundle = root / _RECOVERY_DIRECTORY / f"{_lease.path.name}-{_lease.recovery_id}.bundle"
                if bundle.is_file():
                    _record_reclaimed_bundle(_lease, bundle, runner)
                _reclaim_tombstone(_lease, active, on_step)

            try:
                size_bytes = _checkout_size_bytes(path)
                if not lease.pinned_review:
                    proof = runner([
                        "git", "-C", str(path), "rev-parse", "--verify",
                        f"{PUBLISHED_HEAD_REF}^{{commit}}",
                    ]).returncode == 0
                    head = _run(
                        runner,
                        ["git", "-C", str(path), "rev-parse", "--verify", "HEAD"],
                        "PR checkout lease reclamation found no HEAD",
                    ).lower()
                    canonical_origin_contains_head = _origin_contains_head(lease, head, runner)
                reclaimed = _cleanup_pr_checkout_lease_unlocked(
                    lease, runner=runner, deleter=delete_verified,
                    before_bundle=lambda: on_step("bundle"),
                )
                candidate = (
                    root / _RECOVERY_DIRECTORY
                    / f"{lease.path.name}-{lease.recovery_id}.bundle"
                )
                if candidate.is_file():
                    recovery_bundle = candidate
            except _LeaseBecameActive:
                continue
            except (OSError, RuntimeError) as exc:
                error = str(exc)
                if not lease.pinned_review and (
                    error == "PR checkout lease cleanup found no publication proof"
                    or error.startswith("PR checkout lease cleanup publication mismatch:")
                ):
                    try:
                        on_step("proof")
                        head = _run(
                            runner,
                            ["git", "-C", str(path), "rev-parse", "--verify", "HEAD"],
                            "PR checkout lease reclamation found no HEAD",
                        ).lower()
                        canonical_origin_contains_head = _origin_contains_head(
                            lease, head, runner,
                        )
                        on_step("bundle")
                        recovery_bundle = _preserve_checkout_head(lease, head, runner)
                        delete_verified(lease)
                        reclaimed = True
                        error = None
                    except _LeaseBecameActive:
                        continue
                    except (OSError, RuntimeError) as preservation_exc:
                        error = (
                            f"{error}; preservation failed: {preservation_exc}"
                        )
                if not reclaimed:
                    event_logger(
                        "pr_checkout_lease_reclaim_failed", lease=path.name,
                        recovery_id=lease.recovery_id, step=step, error=error,
                    )
                    if path.is_dir():
                        try:
                            _mark_lease_unreclaimable(
                                lease, observed_at=observed_at, error=error,
                            )
                        except OSError as marker_exc:
                            error = f"{error}; terminal marker failed: {marker_exc}"
            result = PRCheckoutLeaseReclamation(
                lease=path.name,
                path=path,
                expired_by_s=max(0.0, (observed_at - lease.expires_at).total_seconds()),
                size_bytes=size_bytes,
                publication_proof_present=proof,
                reclaimed=reclaimed,
                error=error,
                recovery_bundle=recovery_bundle,
                canonical_origin_contains_head=canonical_origin_contains_head,
            )
            results.append(result)
            event_logger(
                "pr_checkout_lease_reclaimed" if reclaimed else "pr_checkout_lease_unreclaimable",
                repository=lease.canonical_repo, pull_request=lease.pr_number,
                local_head=head,
                expires_at=lease.expires_at.isoformat(),
                lease=result.lease,
                path=str(result.path),
                expired_by_s=round(result.expired_by_s, 3),
                size_bytes=result.size_bytes,
                publication_proof_present=result.publication_proof_present,
                error=result.error,
                recovery_bundle=(
                    str(result.recovery_bundle) if result.recovery_bundle else None
                ),
                canonical_origin_contains_head=result.canonical_origin_contains_head,
            )
    finally:
        fcntl.flock(directory_fd, fcntl.LOCK_UN)
        os.close(directory_fd)
    event_logger(
        "pr_checkout_lease_reaper_sweep",
        expired_count=len(results),
        reclaimed_count=sum(result.reclaimed for result in results),
        retained_count=sum(not result.reclaimed for result in results),
    )
    return results


def _retained_candidate_head(
    path: Path,
    scope: RepoPRActionScope,
    *,
    root: Path,
    owner: str,
    runner: Runner,
) -> str:
    """Validate retained metadata without renewing or granting publication rights."""
    path = _safe_lease_path(root, path, must_exist=True)
    try:
        raw = json.loads((path / _METADATA).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("PR checkout lease recovery metadata is invalid") from exc
    expected = {
        "canonical_repo": scope.canonical_repo,
        "canonical_origin": scope.canonical_origin,
        "owner": owner,
        "scope_id": scope.scope_id,
        "destination_ref": scope.destination_ref,
        "path": str(path),
        "lease_root": str(root),
    }
    if not isinstance(raw, dict) or any(raw.get(key) != value for key, value in expected.items()):
        raise RuntimeError(f"PR checkout lease recovery scope mismatch at {path}")
    recorded_head = raw.get("head_sha")
    if not isinstance(recorded_head, str) or len(recorded_head) != 40 or any(
        c not in "0123456789abcdef" for c in recorded_head.lower()
    ):
        raise RuntimeError("PR checkout lease recovery metadata is invalid")
    if "pr_number" in raw and raw.get("pr_number") != scope.pr_number:
        raise RuntimeError(f"PR checkout lease recovery scope mismatch at {path}")
    head = _run(
        runner, ["git", "-C", str(path), "rev-parse", "--verify", "HEAD"],
        "retained PR checkout has no HEAD",
    ).lower()
    interrupted = interrupted_pr_checkout(_lease_from_recorded_metadata(path, root), scope, runner=runner)
    if interrupted is None:
        branch = _retained_branch(path, runner)
        if branch != scope.head_ref:
            raise RuntimeError("retained PR checkout identity mismatch: belongs to another branch")
    return interrupted.original_head if interrupted else head


def _foreign_candidate_head(
    lease: PRCheckoutLease,
    scope: RepoPRActionScope,
    *,
    owner: str,
    runner: Runner,
    moved_repair: bool = False,
) -> tuple[str, bool]:
    """Classify same-PR work from another turn without trusting its scope id."""
    head = _run(
        runner,
        ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
        "retained PR checkout has no HEAD",
    ).lower()
    expected_source = Path(scope.canonical_root).resolve(strict=True)
    if (
        lease.canonical_repo != scope.canonical_repo
        or lease.canonical_origin != scope.canonical_origin
        or lease.source_root.resolve(strict=True) != expected_source
        or lease.owner != owner
        or lease.pr_number != scope.pr_number
        or lease.destination_ref != scope.destination_ref
    ):
        return head, False
    origin = _run(
        runner,
        ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
        "retained PR checkout has no origin",
    )
    if origin != scope.canonical_origin:
        return head, False
    interrupted = interrupted_pr_checkout(lease, scope, runner=runner)
    branch = interrupted.branch if interrupted else _retained_branch(lease.path, runner)
    if interrupted:
        head = interrupted.original_head
    if branch != scope.head_ref:
        return head, False
    _assert_self_contained_checkout(lease.path, runner=runner)
    if moved_repair:
        # Rebind verifies the live fetch, the old publication and its lineage.
        # The scoped head need not yet be in the local repair's history.
        return head, True
    observed_head = scope.observed_head_sha.lower()
    # Same-identity work must remain resumable even after rewriting its patches.
    # This grants no push authority; rebind freshly verifies the remote head and
    # publication must separately reconcile it. Keep stale-head cleanup below.
    published = runner([
        "git", "-C", str(lease.path), "rev-parse", "--verify",
        f"{PUBLISHED_HEAD_REF}^{{commit}}",
    ])
    if (lease.head_sha.lower() == observed_head or (
        published.returncode == 0 and published.stdout.strip().lower() == observed_head
        and isinstance(lease.lineage, dict)
        and lease.head_sha.lower() in lease.lineage
    )):
        return head, True
    if runner([
        "git", "-C", str(lease.path), "cat-file", "-e", f"{observed_head}^{{commit}}",
    ]).returncode != 0:
        _run(
            runner,
            ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
             scope.checkout_ref or scope.destination_ref],
            "PR head fetch failed during candidate ancestry inspection",
        )
        fetched_head = _run(
            runner,
            ["git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
            "fetched PR head is missing during candidate ancestry inspection",
        ).lower()
        if fetched_head != observed_head:
            raise RuntimeError("PR head advanced during candidate ancestry inspection")
    ancestor = runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor",
        scope.observed_head_sha.lower(), head,
    ])
    if ancestor.returncode == 0:
        return head, True
    if ancestor.returncode != 1:
        raise RuntimeError(
            (ancestor.stderr or ancestor.stdout).strip()
            or "PR checkout lease candidate ancestry inspection failed"
        )
    # A matching published anchor is enough to inspect a divergent candidate;
    # it is NOT sufficient to renew or attest it. Acquisition classifies its
    # patches and retires it before any rebind.
    if published.returncode == 0 and published.stdout.strip().lower() == observed_head:
        return head, True
    return head, False


def interrupted_pr_checkout(
    lease: PRCheckoutLease, scope: RepoPRActionScope, *, runner: Runner = _default_runner,
    verified_merge_target: str | None = None,
) -> InterruptedGitOperation | None:
    """Prove an interrupted operation belongs to this exact PR, not any detached HEAD."""
    git_dir = lease.path / ".git"
    rebases = [git_dir / name for name in ("rebase-merge", "rebase-apply")
               if (git_dir / name).exists()]
    merge = (git_dir / "MERGE_HEAD").exists()
    if not rebases and not merge:
        return None
    if (
        lease.owner != scope.principal
        or lease.canonical_repo != scope.canonical_repo
        or lease.canonical_origin != scope.canonical_origin
        or lease.pr_number != scope.pr_number
        or lease.destination_ref != scope.destination_ref
        or lease.source_root.resolve(strict=True) != Path(scope.canonical_root).resolve(strict=True)
    ):
        raise InterruptedCheckoutRefusal("interrupted PR checkout lease identity mismatch")
    _safe_lease_path(lease.lease_root, lease.path, must_exist=True)
    _assert_self_contained_checkout(lease.path, runner=runner)
    if _run(runner, ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
            "retained PR checkout has no origin") != scope.canonical_origin:
        raise InterruptedCheckoutRefusal("interrupted PR checkout origin mismatch")
    if len(rebases) + int(merge) != 1:
        raise InterruptedCheckoutRefusal("ambiguous interrupted Git operation")
    target = None
    pr_head_merge = False
    if rebases:
        directory = rebases[0]
        if directory.is_symlink() or not directory.is_dir():
            raise InterruptedCheckoutRefusal("invalid interrupted rebase metadata")
        values = []
        for name in ("head-name", "orig-head"):
            path = directory / name
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 1024:
                raise InterruptedCheckoutRefusal("invalid interrupted rebase metadata")
            values.append(path.read_text(encoding="utf-8").strip())
        branch_ref, original_head = values
        if branch_ref != f"refs/heads/{scope.head_ref}":
            raise InterruptedCheckoutRefusal(f"interrupted rebase belongs to {branch_ref}, not PR branch {scope.head_ref}")
        kind = "rebase"
    else:
        branch_ref = _run(runner, ["git", "-C", str(lease.path), "symbolic-ref", "--quiet", "HEAD"],
                          "interrupted merge has no branch")
        if branch_ref != f"refs/heads/{scope.head_ref}":
            raise InterruptedCheckoutRefusal(f"interrupted merge belongs to {branch_ref}, not PR branch {scope.head_ref}")
        original_head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                             "interrupted merge has no HEAD")
        marker = git_dir / "MERGE_HEAD"
        if marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 1024:
            raise InterruptedCheckoutRefusal("invalid interrupted merge metadata")
        target = marker.read_text(encoding="utf-8").strip()
        admitted = lease.interrupted_operation
        allowed_targets = {
            scope.observed_base_sha.lower(), lease.base_sha.lower(), lease.scope_base_sha.lower(),
            verified_merge_target,
        }
        if admitted is not None and admitted.kind == "merge":
            allowed_targets.add(admitted.target)
        if lease.repair_publication_sha is not None:
            # An already admitted head merge survives a retry. Bind its target
            # to the recorded operation or the server-written conflict proof.
            raw = json.loads((lease.path / _METADATA).read_text(encoding="utf-8"))
            proof = raw.get("conflict_merge")
            pr_head_merge = (
                (admitted is not None and admitted.pr_head_merge and target == admitted.target)
                or (target == verified_merge_target == scope.observed_head_sha.lower())
                or (isinstance(proof, dict) and proof.get("pr_head_merge") is True
                    and proof.get("base") == target and proof.get("original_head") == original_head)
            )
            if pr_head_merge:
                allowed_targets.add(target)
                if _run(runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "ORIG_HEAD"],
                        "interrupted PR head merge has no original HEAD") != original_head:
                    raise InterruptedCheckoutRefusal("interrupted PR head merge changed its original HEAD")
        if not re.fullmatch(r"[0-9a-f]{40}", target) or target not in allowed_targets:
            raise InterruptedCheckoutRefusal("interrupted merge target differs from its bound base")
        if original_head not in {lease.head_sha.lower(), scope.observed_head_sha.lower()}:
            raise InterruptedCheckoutRefusal("interrupted merge HEAD differs from recorded or attested HEAD")
        kind = "merge"
    branch_head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "--verify",
                               f"{branch_ref}^{{commit}}"], "interrupted operation branch is missing")
    if not re.fullmatch(r"[0-9a-f]{40}", original_head) or branch_head != original_head:
        raise InterruptedCheckoutRefusal("interrupted operation original HEAD differs from its PR branch")
    return InterruptedGitOperation(kind, scope.head_ref, original_head, target, pr_head_merge)


def recovery_checkout_state(lease: PRCheckoutLease, scope: RepoPRActionScope) -> tuple[str, str] | None:
    """Return the proven pre-operation identity only for server-admitted recovery."""
    admitted = lease.interrupted_operation
    if admitted is None:
        return None
    observed = interrupted_pr_checkout(lease, scope)
    if observed != admitted:
        raise RuntimeError(f"interrupted operation changed; call {admitted.abort_tool}")
    return observed.branch, observed.original_head


def _verify_pending_pr_merge(
    lease: PRCheckoutLease, interrupted: InterruptedGitOperation | None, remote_head: str,
    *, runner: Runner,
) -> None:
    if interrupted is not None and interrupted.pr_head_merge:
        result = runner([
            "git", "-C", str(lease.path), "merge-base", "--is-ancestor", interrupted.target, remote_head,
        ])
        if result.returncode != 0:
            raise InterruptedCheckoutRefusal("interrupted merge target is not part of the verified PR head")


def _refuse_recovery(lease: PRCheckoutLease | None) -> None:
    interrupted = getattr(lease, "interrupted_operation", None)
    if interrupted is not None:
        raise GitRefusal("checkout_recovery_required",
                         f"interrupted {interrupted.kind} on {interrupted.branch}; "
                         f"call {interrupted.abort_tool} before other repository tools",
                         execution_started=False)


def _is_own_unpublished_candidate(
    lease: PRCheckoutLease, scope: RepoPRActionScope, head: str, *, runner: Runner,
) -> bool:
    """Explain a refusal only; this never grants reuse or publication authority."""
    if (
        lease.owner != scope.principal
        or lease.canonical_repo != scope.canonical_repo
        or lease.canonical_origin != scope.canonical_origin
        or lease.pr_number != scope.pr_number
        or lease.destination_ref != scope.destination_ref
        or lease.source_root.resolve(strict=True) != Path(scope.canonical_root).resolve(strict=True)
        or head == scope.observed_head_sha.lower()
    ):
        return False
    # A different HEAD alone is not unpublished work beyond the scoped head.
    # Unrelated histories and failed inspections retain the foreign refusal.
    return runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor",
        scope.observed_head_sha.lower(), head,
    ]).returncode == 0


def _attest_resume_candidate(
    lease: PRCheckoutLease,
    scope: RepoPRActionScope,
    head: str,
    review_state: RepoReviewState | None,
    attest_resume: Callable[[PRCheckoutLease], None] | None,
    *, prior: PRCheckoutLease,
) -> None:
    """Attach tentative authority only while verifying, and revoke on failure."""
    if attest_resume is None:
        return
    if review_state is not None:
        review_state.attach_checkout_lease(lease)
        review_state.record_git_head(scope.scope_id, head)
    try:
        from mimir.access_control import pr_checkout_resume_metadata

        with pr_checkout_resume_metadata(lease, prior):
            attest_resume(lease)
    except BaseException:
        lease.revoke()
        raise
    finally:
        # Tentative attachment is only for the synchronous attestation call.
        # Persistence and its cleanup must finish before authority is attached.
        if review_state is not None:
            review_state.revoke_checkout_lease(lease)


def _reclaim_clean_retained_candidate(
    lease: PRCheckoutLease, scope: RepoPRActionScope, *, runner: Runner,
    review_state: RepoReviewState | None = None,
    attest_resume: Callable[[PRCheckoutLease], None] | None = None,
    ttl: timedelta = timedelta(hours=2),
) -> bool:
    """Retire published-only work, never transfer the prior scope's authority.

    The acquisition caller holds the root lock and has found just one retained
    lease for this PR. Equality with the recorded head also proves there are no
    local commits beyond it; the freshly fetched PR head is the publication proof.
    """
    from .scheduler import active_pr_checkout_lease_paths

    def active() -> set[Path]:
        return {p.resolve(strict=False) for p in active_pr_checkout_lease_paths()}

    if (
        lease.scope_id == scope.scope_id
        or lease.canonical_repo != scope.canonical_repo
        or lease.canonical_origin != scope.canonical_origin
        or lease.source_root.resolve(strict=True) != Path(scope.canonical_root).resolve(strict=True)
        or lease.owner != scope.principal
        or lease.pr_number != scope.pr_number
        or lease.destination_ref != scope.destination_ref
    ):
        return False
    _safe_lease_path(lease.lease_root, lease.path, must_exist=True)
    _assert_self_contained_checkout(lease.path, runner=runner)

    def clean() -> bool:
        git_dir = lease.path / ".git"
        if any((git_dir / name).exists() for name in ("MERGE_HEAD", "rebase-merge", "rebase-apply")):
            return False
        head = _run(runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                    "retained PR checkout has no HEAD").lower()
        published = _run(
            runner, ["git", "-C", str(lease.path), "rev-parse", "--verify",
                     f"{PUBLISHED_HEAD_REF}^{{commit}}"],
            "retained PR checkout has no publication proof",
        ).lower()
        if not (head == lease.head_sha.lower() == published == scope.observed_head_sha.lower()):
            return False
        return not _run(
            runner, ["git", "-C", str(lease.path), "status", "--porcelain=v1",
                     "--untracked-files=all", "--ignored"],
            "retained PR checkout status inspection failed",
        )

    if lease.path.resolve() in active() or _pending_pr_checkout_job(lease) or not clean():
        return False
    # An interrupted rebase normally detaches HEAD. Leave it to the existing
    # abort-only recovery path before requiring an ordinary attached PR branch.
    if (
        _retained_branch(lease.path, runner) != scope.head_ref
        or _run(runner, ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
                "retained PR checkout has no origin") != scope.canonical_origin
    ):
        return False
    _run(runner, ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
                  scope.checkout_ref or scope.destination_ref],
         "PR head fetch failed before clean lease reclamation")
    remote_head = _run(
        runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        "PR head unavailable before clean lease reclamation",
    ).lower()
    if remote_head != scope.observed_head_sha.lower():
        return False
    if attest_resume is not None:
        # Reclamation must not bypass the caller's trust/admission check.
        # Verify against the untouched prior metadata, without persisting a
        # rebind or carrying this tentative authority into the fresh checkout.
        candidate = replace(
            lease, scope_id=scope.scope_id, scope_base_sha=scope.observed_base_sha.lower(),
            expires_at=datetime.now(UTC) + ttl, action_scope=replace(scope),
        )
        try:
            _attest_resume_candidate(
                candidate, scope, remote_head, review_state, attest_resume, prior=lease,
            )
        finally:
            candidate.revoke()
    bundle = _preserve_checkout_head(lease, remote_head, runner)
    _record_reclaimed_bundle(lease, bundle, runner)
    # This verified snapshot contains no work to restore. Keep the bundle and
    # old scope for inspection, but do not strand it or schedule a recovery wake.
    record = _read_recovery_record(bundle, lease.lease_root)
    _write_recovery_record(bundle.with_suffix(".json"), {
        **record, "consumed": True, "wake_pending": False,
    })
    if not clean():
        raise RuntimeError("retained PR checkout changed during clean lease reclamation")
    try:
        _reclaim_tombstone(lease, active, lambda _step: None)
    except _LeaseBecameActive as exc:
        raise RuntimeError("live PR checkout lease cannot be reclaimed") from exc
    lease.revoke()
    return True


def _reclaim_changed_base_candidate(
    lease: PRCheckoutLease, scope: RepoPRActionScope, head: str, *, runner: Runner,
    notices: list[dict[str, str]] | None,
) -> bool:
    """A changed base gets fresh authority, never adoption of the old history."""
    if (lease.scope_base_sha.lower() == scope.observed_base_sha.lower()
            or head == scope.observed_head_sha.lower()):
        return False
    from .scheduler import active_pr_checkout_lease_paths

    def active() -> set[Path]:
        return {p.resolve(strict=False) for p in active_pr_checkout_lease_paths()}

    if lease.path.resolve() in active() or _pending_pr_checkout_job(lease):
        raise RuntimeError("live PR checkout lease cannot be reclaimed")
    actual_head, reusable = _foreign_candidate_head(
        lease, scope, owner=scope.principal, runner=runner,
    )
    if not reusable or actual_head != head:
        raise RuntimeError("changed-base PR checkout lease identity mismatch")
    ancestry = runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor",
        scope.observed_head_sha.lower(), head,
    ])
    if ancestry.returncode == 1:
        return False  # Keep the existing divergent-history preservation path.
    if ancestry.returncode != 0:
        raise RuntimeError("changed-base PR checkout lease ancestry inspection failed")
    _run(runner, ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
                  scope.checkout_ref or scope.destination_ref],
         "PR head fetch failed before changed-base reclamation")
    remote_head = _run(
        runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        "PR head unavailable before changed-base reclamation",
    ).lower()
    if remote_head != scope.observed_head_sha.lower():
        raise RuntimeError("PR head advanced before changed-base reclamation")
    # Acquisition has already classified this same-PR candidate. Preserve all
    # refs, metadata and dirty/ignored files just as expiry does. No attestation
    # is inferred from reclamation; the old scope remains in the manifest.
    _assert_self_contained_checkout(lease.path, runner=runner)
    bundle = _preserve_checkout_head(lease, head, runner)
    _preserve_dirty_worktree(lease, bundle, include_git=True)
    _record_reclaimed_bundle(lease, bundle, runner)
    try:
        _reclaim_tombstone(lease, active, lambda _step: None)
    except _LeaseBecameActive as exc:
        raise RuntimeError("live PR checkout lease cannot be reclaimed") from exc
    lease.revoke()
    notice = {
        "reason": "retained_lease_base_changed", "head": head,
        "bundle": str(bundle), "bundle_id": bundle.stem, "expires_at": lease.expires_at.isoformat(),
        "recovery": f"operator action required: `mimir cultivate pr-lease recovery restore {bundle.stem}`",
    }
    notice["message"] = (
        f"Retained PR lease {scope.canonical_repo}#{scope.pr_number}: local HEAD {head}, "
        f"expires {lease.expires_at.isoformat()}, preserved in {bundle}. {notice['recovery']}"
    )
    if notices is not None:
        notices.append(notice)
    _report_retained_candidates(
        "pr_checkout_lease_reclaimed_base_changed", scope, [(bundle, head)], **notice,
    )
    return True


def _rebind_foreign_candidate(
    lease: PRCheckoutLease,
    scope: RepoPRActionScope,
    *,
    head: str,
    ttl: timedelta,
    review_state: RepoReviewState | None,
    runner: Runner,
    attest_resume: Callable[[PRCheckoutLease], None] | None = None,
    retained_repair: bool = False,
    publication: str | None = None,
) -> PRCheckoutLease:
    """Move a proven same-PR lease onto the current immutable turn scope."""
    if retained_repair and attest_resume is None:
        raise RuntimeError("retained PR repair requires fresh checkout attestation")
    _assert_pr_checkout_unreserved(scope.canonical_repo, scope.pr_number)
    _dispose_prior_turn_draft(
        lease, scope, runner,
        review_state.checkout_recovery_notices if review_state else None,
    )
    interrupted = interrupted_pr_checkout(lease, scope, runner=runner)
    _run(
        runner,
        [
            "git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
            scope.checkout_ref or scope.destination_ref,
        ],
        "PR head fetch failed during lease recovery",
    )
    remote_head = _run(
        runner,
        ["git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        "fetched PR head is missing during lease recovery",
    ).lower()
    if remote_head != scope.observed_head_sha.lower():
        raise RuntimeError(
            f"PR head advanced: scoped head {scope.observed_head_sha.lower()} is stale; "
            f"fetched head is {remote_head}"
        )
    moved_repair = publication is not None
    repair_publication = publication if moved_repair else lease.repair_publication_sha
    if repair_publication is not None:
        _verify_repair_publication(lease, repair_publication, remote_head, runner=runner)
        _verify_pending_pr_merge(lease, interrupted, remote_head, runner=runner)
    _run(
        runner,
        ["git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
         (scope.observed_base_sha if scope.event_type in {
             "pr_mergeability_conflicting", "pr_mergeability_rebase",
         } else scope.base_ref)],
        "PR base fetch failed during lease recovery",
    )
    actual_base = _run(
        runner,
        ["git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        "fetched PR base is missing during lease recovery",
    ).lower()
    # Keep the producing turn's exclusion boundary. For an attested repair,
    # the new scope and the recorded base must both be reachable from the live
    # base; attestation also checks their relation before excluding old history.
    scoped_base = scope.observed_base_sha.lower()
    if (retained_repair and lease.base_sha.lower() != scoped_base
            and lease.verified_base_sha != lease.base_sha):
        raise LeaseAttestationRefusal("lineage_metadata_mismatch", existing=True)
    for older, newer in (
        (scoped_base, actual_base if interrupted or retained_repair else lease.base_sha.lower()),
        (lease.base_sha.lower(), actual_base),
    ):
        base_ancestry = runner([
            "git", "-C", str(lease.path), "merge-base", "--is-ancestor", older, newer,
        ])
        if base_ancestry.returncode != 0:
            raise RuntimeError(
                (base_ancestry.stderr or base_ancestry.stdout).strip()
                or "PR checkout lease current base ancestry check failed"
            )
    actual_head = interrupted.original_head if interrupted else _run(
        runner,
        ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
        "retained PR checkout has no HEAD",
    ).lower()
    if actual_head != head:
        raise RuntimeError("retained PR checkout HEAD changed during lease recovery")
    ancestry = runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor", remote_head, head,
    ])
    if ancestry.returncode == 1 and attest_resume is not None and not moved_repair:
        raise LeaseAttestationRefusal("ancestry_failure", existing=True)
    if ancestry.returncode != 0 and not (moved_repair and ancestry.returncode == 1):
        raise RuntimeError("divergent PR checkout lease cannot be rebound")

    rebound = replace(
        lease,
        recovery_id=uuid.uuid4().hex,
        scope_base_sha=scope.observed_base_sha.lower(),
        head_sha=(head if lease.head_sha.lower() == head else scope.observed_head_sha.lower()),
        scope_id=scope.scope_id,
        expires_at=datetime.now(UTC) + ttl,
        recovered=True,
        pr_number=scope.pr_number,
        lineage=lease.lineage,
        interrupted_operation=interrupted,
        last_turn_id=_lease_turn_id(),
        review_only=_review_only_scope(scope),
        action_scope=replace(scope),
        repair_publication_sha=repair_publication,
    )
    _attest_resume_candidate(rebound, scope, head, review_state, attest_resume, prior=lease)
    metadata_path = lease.path / _METADATA
    staging = metadata_path.with_name(f".{metadata_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        try:
            record = _resume_merge_metadata(rebound)
            staging.write_text(
                json.dumps(record, sort_keys=True) + "\n", encoding="utf-8",
            )
            os.replace(staging, metadata_path)
        finally:
            staging.unlink(missing_ok=True)
    except BaseException:
        rebound.revoke()
        if review_state is not None:
            review_state.revoke_checkout_lease(rebound)
        raise
    if review_state is not None:
        review_state.attach_checkout_lease(rebound)
        review_state.record_git_head(scope.scope_id, head)
        _restore_merge_proof(review_state, record)
        if repair_publication is not None:
            object.__setattr__(review_state, "remerge_needs_test", True)
    return rebound


def _discard_divergent_candidate(
    lease: PRCheckoutLease, scope: RepoPRActionScope, *, runner: Runner,
    notices: list[dict[str, str]] | None = None,
) -> bool:
    """Retire a divergent checkout, retaining anything not proven redundant."""
    from .scheduler import active_pr_checkout_lease_paths

    def active() -> set[Path]:
        return {path.resolve(strict=False) for path in active_pr_checkout_lease_paths()}

    head = _run(
        runner, ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
        "retained PR checkout has no HEAD",
    ).lower()
    scoped = scope.observed_head_sha.lower()
    ancestor = runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor", scoped, head,
    ])
    if ancestor.returncode == 0:
        return False
    if ancestor.returncode != 1:
        raise RuntimeError("PR checkout lease ancestry inspection failed")
    if lease.path.resolve(strict=False) in active():
        raise RuntimeError("live PR checkout lease cannot be retired")
    origin = _run(runner, [
        "git", "-C", str(lease.path), "config", "--get", "remote.origin.url",
    ], "retained PR checkout has no origin")
    branch = _run(runner, [
        "git", "-C", str(lease.path), "symbolic-ref", "--quiet", "--short", "HEAD",
    ], "retained PR checkout has no branch")
    if (origin != scope.canonical_origin or lease.canonical_origin != origin
            or branch != scope.head_ref or lease.destination_ref != scope.destination_ref):
        raise RuntimeError("divergent PR checkout lease identity mismatch")
    _assert_self_contained_checkout(lease.path, runner=runner)
    _run(runner, [
        "git", "-C", str(lease.path), "fetch", "--no-tags", "origin",
        scope.checkout_ref or scope.destination_ref,
    ], "PR head fetch failed during divergent lease inspection")
    remote_head = _run(runner, [
        "git", "-C", str(lease.path), "rev-parse", "--verify", "FETCH_HEAD^{commit}",
    ], "PR head missing during divergent lease inspection").lower()
    if remote_head != scoped:
        raise RuntimeError("PR head advanced during divergent lease inspection")
    status = _run(runner, [
        "git", "-C", str(lease.path), "status", "--porcelain=v1",
        "--untracked-files=all", "--ignored",
    ], "retained PR checkout status inspection failed")
    refs = _run(runner, [
        "git", "-C", str(lease.path), "for-each-ref", "--format=%(objectname) %(refname)",
    ], "retained PR checkout refs inspection failed").splitlines()
    # A local clone inherits source heads/tags. Exact pairs are redundant;
    # after the source advances, an inherited tip is also redundant if it is
    # reachable from current source refs or published origin history. New ref
    # names and lease-only objects remain protected.
    source_refs = set(_run(runner, [
        "git", "-C", str(lease.source_root), "for-each-ref",
        "--format=%(objectname) %(refname)", "refs/heads/", "refs/tags/",
    ], "source checkout refs inspection failed").splitlines())
    source_names = {entry.split()[1] for entry in source_refs}

    def redundant_ref(entry: str) -> bool:
        object_id, ref = entry.split()
        if (ref == scope.destination_ref or ref == PUBLISHED_HEAD_REF
                or ref.startswith("refs/remotes/origin/") or entry in source_refs):
            return True
        if ref not in source_names:
            return False
        origin_only = _run(runner, [
            "git", "-C", str(lease.path), "rev-list", "--objects", "--no-object-names",
            "--max-count=1", object_id, "--not", "--remotes=origin", "--",
        ], "inherited checkout ref origin inspection failed")
        if not origin_only:
            return True
        exists = runner([
            "git", "-C", str(lease.source_root), "cat-file", "-e", f"{object_id}^{{commit}}",
        ])
        if exists.returncode != 0:
            return False  # Missing/uncertain source objects cannot justify discard.
        source_only = _run(runner, [
            "git", "-C", str(lease.source_root), "rev-list", "--objects", "--no-object-names",
            "--max-count=1", object_id, "--not", "--branches", "--tags", "--remotes=origin", "--",
        ], "inherited checkout ref source inspection failed")
        return not source_only

    extra_refs = [entry for entry in refs if not redundant_ref(entry)]
    base = lease.base_sha.lower()
    # A lease created before the scoped base advanced may have been rebased
    # without updating its metadata. Exclude only a scoped, verified base that
    # is itself an ancestor of the checkout; never infer one from the checkout.
    scoped_base = scope.observed_base_sha.lower()
    for older, newer in ((base, scoped_base), (scoped_base, head)):
        precondition = runner([
            "git", "-C", str(lease.path), "merge-base", "--is-ancestor", older, newer,
        ])
        if precondition.returncode not in {0, 1}:
            raise RuntimeError("PR checkout lease base substitution inspection failed")
        if precondition.returncode == 1:
            break
    else:
        base = scoped_base
    base_ancestor = runner([
        "git", "-C", str(lease.path), "merge-base", "--is-ancestor", base, head,
    ])
    equivalent = False
    if base_ancestor.returncode == 0 and not status and not extra_refs:
        # Compare verbatim diffs, not git cherry/patch-id (which erase whitespace).
        # Context changes may conservatively preserve an otherwise redundant replay.
        commits = _run(runner, [
            "git", "-C", str(lease.path), "rev-list", "--max-count=501",
            head, "--not", scoped, base, "--",
        ], "retained PR checkout commit inspection failed").splitlines()
        published = _run(runner, [
            "git", "-C", str(lease.path), "rev-list", "--max-count=501",
            scoped, "--not", base, "--",
        ], "published PR commit inspection failed").splitlines()

        def verbatim(commit: str) -> str | None:
            parents = _run(runner, [
                "git", "-C", str(lease.path), "rev-list", "--parents", "-n", "1", commit,
            ], "retained PR commit parent inspection failed").split()
            if len(parents) != 2:
                return None  # Never discard merge resolutions or root commits.
            result = runner([
                "git", "-C", str(lease.path), "diff-tree", "--no-commit-id", "-r",
                "-p", "--binary", "--full-index", "--no-renames", "--no-ext-diff",
                "--no-textconv", "--no-color", parents[1], commit, "--",
            ])
            if result.returncode != 0:
                raise RuntimeError("retained PR checkout verbatim diff inspection failed")
            return result.stdout  # Do not strip any patch bytes.

        if len(commits) <= 500 and len(published) <= 500:
            patches = {patch for commit in published if (patch := verbatim(commit))}
            equivalent = all(
                (patch := verbatim(commit)) is not None and patch in patches
                for commit in commits
            )
    elif base_ancestor.returncode not in {0, 1}:
        raise RuntimeError("PR checkout lease base ancestry inspection failed")

    if equivalent:
        _report_retained_candidates(
            "pr_checkout_lease_discarded_equivalent", scope, [(lease.path, head)],
        )
    else:
        # Refresh incremental recovery on retries rather than reusing a stale
        # snapshot. Published origin objects are prerequisites, not duplicated
        # in both a full bundle and a checkout archive.
        bundle = _preserve_checkout_head(lease, head, runner, incremental=True)
        # Include Git metadata, index and ignored files, but not .git/objects.
        # Restore published prerequisites from origin before importing the bundle.
        archive = _preserve_dirty_worktree(lease, bundle, include_git=True)
        patch = bundle.with_suffix(".patch")
        # A binary tree diff retains merge resolutions too; the bundle is the
        # authoritative history and the patch is for operator inspection.
        diff = _run(runner, [
            "git", "-C", str(lease.path), "diff", "--binary", base, head, "--",
        ], "retained PR checkout patch creation failed")
        staging = patch.with_name(f".{patch.name}.{uuid.uuid4().hex}.tmp")
        try:
            staging.write_text(diff + "\n", encoding="utf-8")
            os.replace(staging, patch)
        finally:
            staging.unlink(missing_ok=True)
        ref = f"refs/worklink-lease/{scope.pr_number}/{lease.recovery_id}"
        _run(runner, [
            "git", "-C", str(lease.source_root), "fetch", "--no-tags",
            str(lease.path), f"{head}:{ref}",
        ], "retained PR checkout recovery ref creation failed")
        if _run(runner, [
            "git", "-C", str(lease.source_root), "rev-parse", "--verify", ref,
        ], "retained PR checkout recovery ref verification failed").lower() != head:
            raise RuntimeError("retained PR checkout recovery ref differs from HEAD")
        notice = {
            "head": head, "ref": ref, "source_root": str(lease.source_root),
            "patch": str(patch), "bundle": str(bundle), "archive": str(archive),
            "bundle_id": bundle.stem,
            "recovery": f"mimir cultivate pr-lease recovery restore --unverified {bundle.stem}",
        }
        _report_retained_candidates(
            "pr_checkout_lease_preserved_divergent", scope, [(patch, head)], **notice,
        )
        logging.getLogger(__name__).warning(
            "Divergent PR checkout preserved: %s at %s; patch %s; bundle %s; archive %s",
            ref, lease.source_root, patch, bundle, archive,
        )
        if notices is not None:
            notices.append(notice)
    try:
        _reclaim_tombstone(lease, active, lambda _step: None)
    except _LeaseBecameActive as exc:
        raise RuntimeError("live PR checkout lease cannot be retired") from exc
    lease.revoke()
    return True


def _retained_repair_publication(
    lease: PRCheckoutLease, scope: RepoPRActionScope, *, runner: Runner,
) -> str | None:
    """Return its publication SHA, empty for missing proof, or None for no recorded repair."""
    if lease.head_sha.lower() == scope.observed_head_sha.lower():
        return None
    git = ["git", "-C", str(lease.path)]
    head = _run(runner, [*git, "rev-parse", "--verify", "HEAD"], "retained checkout HEAD unavailable")
    if head.lower() != lease.head_sha.lower():
        return None
    proof = runner([*git, "rev-parse", "--verify", f"{PUBLISHED_HEAD_REF}^{{commit}}"])
    published = proof.stdout.strip().lower() if proof.returncode == 0 else ""
    return None if published == head.lower() else published


def _verify_repair_publication(
    lease: PRCheckoutLease, publication: str, remote_head: str, *, runner: Runner,
) -> None:
    git = ["git", "-C", str(lease.path)]
    proof = _run(runner, [*git, "rev-parse", "--verify", f"{PUBLISHED_HEAD_REF}^{{commit}}"],
                 "retained PR repair has no publication proof").lower()
    if proof != publication:
        raise RuntimeError("retained PR repair publication proof changed during checkout")
    ancestry = runner([*git, "merge-base", "--is-ancestor", publication, remote_head])
    if ancestry.returncode != 0:
        raise RuntimeError(
            "PR head history was rewritten since the retained repair" if ancestry.returncode == 1
            else "could not verify retained PR repair publication ancestry"
        )


def _snapshot_refused_repair(lease: PRCheckoutLease, *, runner: Runner) -> Path:
    """Give the operator a restorable copy without changing the live lease."""
    from .scheduler import active_pr_checkout_lease_paths

    if not re.fullmatch(r"[0-9a-f]{32}", lease.recovery_id):
        raise RuntimeError("invalid retained checkout recovery id")
    if (lease.path in {p.resolve() for p in active_pr_checkout_lease_paths()}
            or _pending_pr_checkout_job(lease)):
        raise RuntimeError("checkout is still in use")
    _assert_self_contained_checkout(lease.path, runner=runner)
    git = ["git", "-C", str(lease.path)]
    if (_retained_branch(lease.path, runner) != lease.destination_ref.removeprefix("refs/heads/")
            or _run(runner, [*git, "config", "--get", "remote.origin.url"],
                    "retained checkout origin unavailable") != lease.canonical_origin):
        raise RuntimeError("retained checkout Git identity does not match its lease")
    head = _run(runner, [*git, "rev-parse", "--verify", "HEAD"], "retained checkout HEAD unavailable")
    # Drafts remain in the checkout for the normal worktree archival path.
    bundle = _preserve_checkout_head(lease, head, runner)
    _record_reclaimed_bundle(lease, bundle, runner)
    return bundle


def acquire_pr_checkout_lease(
    scope: RepoPRActionScope,
    *,
    owner: str,
    lease_root: Path | None = None,
    ttl: timedelta = timedelta(hours=2),
    review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
    attest_resume: Callable[[PRCheckoutLease], None] | None = None,
    from_published_head: bool = False,
    attached: PRCheckoutLease | None = None,
    review_validator: Callable[[], bool] | None = None,
    review_invalidator: Callable[[], None] | None = None,
) -> tuple[PRCheckoutLease, tuple[str, ...]]:
    """Resume an ancestral lease or replace divergent work after recovery."""
    with _legacy_pr_admission(scope):
        return _acquire_pr_checkout_lease_locked(
            scope, owner=owner, lease_root=lease_root, ttl=ttl, review_state=review_state,
            runner=runner, attest_resume=attest_resume, from_published_head=from_published_head,
            attached=attached,
            review_validator=review_validator,
            review_invalidator=review_invalidator,
        )


def _acquire_pr_checkout_lease_locked(
    scope: RepoPRActionScope, *, owner: str, lease_root: Path | None,
    ttl: timedelta, review_state: RepoReviewState | None, runner: Runner,
    attest_resume: Callable[[PRCheckoutLease], None] | None,
    from_published_head: bool, attached: PRCheckoutLease | None,
    review_validator: Callable[[], bool] | None = None,
    review_invalidator: Callable[[], None] | None = None,
) -> tuple[PRCheckoutLease, tuple[str, ...]]:
    from .scheduler import active_pr_checkout_lease_paths

    _assert_pr_checkout_unreserved(scope.canonical_repo, scope.pr_number)
    if RepoPRAction.CHECKOUT.value not in scope.allowed_operations:
        raise RuntimeError("scope does not grant PR checkout")
    if owner != scope.principal:
        raise RuntimeError("PR checkout lease owner does not match scope")
    if ttl <= timedelta(0):
        raise ValueError("PR checkout lease ttl must be positive")
    if lease_root is not None and lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    root = (lease_root.resolve(strict=True) if lease_root is not None
            else configured_pr_checkout_lease_root())
    from mimir.tools.budget_gate import borrowed_pr_checkout_lock

    directory_fd = os.open(root, os.O_RDONLY)
    borrowed = borrowed_pr_checkout_lock(root)
    retained_repairs: dict[Path, PRCheckoutLease] = {}
    moved_repairs: dict[Path, str] = {}
    try:
        if not borrowed:
            _lock_pr_lease_root(directory_fd, fcntl.LOCK_EX)
        if scope.pinned_review:
            if from_published_head:
                raise RuntimeError("pinned review cannot abandon retained work")
            lease = _create_pr_checkout_lease_locked(
                scope, owner=owner, lease_root=root, ttl=ttl, review_state=review_state,
                runner=runner, review_validator=review_validator, review_invalidator=review_invalidator,
            )
            _report_lease_acquired(lease, acquisition="fresh", runner=runner)
            return lease, ()
        if from_published_head:
            lease = _checkout_from_published(
                scope, root, ttl=ttl, runner=runner, review_state=review_state, attached=attached,
            )
            _report_lease_acquired(lease, acquisition="fresh", runner=runner)
            return lease, ()
        prefix = f"{scope.scope_id[:16]}-"
        recovery_identity = _recovery_identity(scope)
        remediation = RepoPRAction.WRITE.value in scope.allowed_operations
        paths: list[Path] = []
        foreign_leases: list[PRCheckoutLease] = []
        retained_pr_paths: list[Path] = []
        for path in sorted(root.iterdir()):
            if path.name.startswith(".") or not path.is_dir() or path.is_symlink():
                continue
            try:
                raw = json.loads((path / _METADATA).read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                if path.name.startswith(prefix):
                    raise RuntimeError("PR checkout lease recovery metadata is invalid")
                continue
            if not isinstance(raw, dict):
                if path.name.startswith(prefix):
                    raise RuntimeError("PR checkout lease recovery metadata is invalid")
                continue
            if raw.get("pinned_review") is True:
                continue  # Disposable reviews never enter the retained-work path.
            same_pr_identity = (
                raw.get("canonical_repo") == scope.canonical_repo
                and (
                    raw.get("pr_number") == scope.pr_number
                    or (
                        "pr_number" not in raw
                        and raw.get("destination_ref") == scope.destination_ref
                    )
                )
            )
            if same_pr_identity:
                retained_pr_paths.append(path)
            same_pr = same_pr_identity and raw.get("owner") == owner
            if (raw.get("review_only") is True) != _review_only_scope(scope):
                if same_pr_identity:
                    retained_pr_paths.remove(path)
                continue  # Never rebind, archive or recover across the write/review boundary.
            # A rebind changes scope_id but keeps the creating scope's directory.
            # A prefix collision is suspicious only outside this PR/owner; all
            # retained candidates still undergo identity and resume attestation.
            if path.name.startswith(prefix) and not same_pr:
                raise RuntimeError(f"PR checkout lease recovery scope mismatch at {path}")
            # Inspect before any recovery, rebind, expiry renewal or divergent
            # cleanup can turn another turn's draft into this turn's authority.
            if (path / _RECLAMATION_METADATA).exists():
                if raw.get("scope_id") == scope.scope_id or same_pr:
                    _report_retained_candidates(
                        "pr_checkout_lease_retained", scope, [(path, "<unverifiable>")],
                    )
                continue
            if raw.get("scope_id") == scope.scope_id or same_pr:
                if runner([
                    "git", "-C", str(path), "rev-parse", "--verify", "HEAD",
                ]).returncode != 0:
                    _report_retained_candidates(
                        "pr_checkout_lease_retained", scope, [(path, "<unverifiable>")],
                    )
                    continue
                prior_scope = _recorded_action_scope(raw)
                if (same_pr and prior_scope is not None and prior_scope.event_type == _MAINTENANCE_EVENT
                        and all(raw.get(key) == value for key, value in recovery_identity.items())):
                    retained = _lease_from_recorded_metadata(path, root)
                    notice = _supersede_maintenance_checkout(retained, runner=runner)
                    if notice is not None:
                        if review_state is not None:
                            review_state.checkout_recovery_notices.append(notice)
                        retained_pr_paths.remove(path)
                        continue
            if remediation and same_pr_identity and raw.get("scope_id") != scope.scope_id:
                retained = _lease_from_recorded_metadata(path, root)
                published = _retained_repair_publication(retained, scope, runner=runner)
                if published is not None:
                    retained_repairs[path] = retained
                    prior = retained.action_scope
                    if (not all(raw.get(key) == value for key, value in recovery_identity.items())
                            or prior is None or not _same_repair_scope_identity(prior, scope)
                            or prior.base_ref != scope.base_ref):
                        raise LeaseAttestationRefusal("scope_lease_mismatch", existing=True)
                    if published != scope.observed_head_sha.lower():
                        moved_repairs[path] = published
            if raw.get("scope_id") == scope.scope_id:
                if remediation and raw.get("repair_publication_sha") is not None:
                    retained_repairs[path] = _lease_from_recorded_metadata(path, root)
                paths.append(path)
                continue
            if same_pr:
                foreign_leases.append(_lease_from_recorded_metadata(path, root))
        # A recovery wake can repeat an existing scope. Do not rotate its lease
        # identity out from under another active turn's follow-on tools.
        if remediation and paths:
            current_path = getattr(getattr(review_state, "checkout_lease", None), "path", None)
            active = {path.resolve() for path in active_pr_checkout_lease_paths()}
            if active.intersection(paths) - {current_path}:
                raise PRCheckoutBusyRefusal("live PR checkout lease is attached to another turn")
        # Only a sole, clean foreign lease can bypass the handoff TTL. Do this
        # before draft disposition or rebind can change the evidence.
        if (
            not retained_repairs and len(retained_pr_paths) == 1 and not paths and len(foreign_leases) == 1
            and _reclaim_clean_retained_candidate(
                foreign_leases[0], scope, runner=runner, review_state=review_state,
                attest_resume=attest_resume, ttl=ttl,
            )
        ):
            foreign_leases = []
        for path in [*paths, *(lease.path for lease in foreign_leases)]:
            _dispose_prior_turn_draft(
                _lease_from_recorded_metadata(path, root), scope, runner,
                review_state.checkout_recovery_notices if review_state else None,
                retained_head=retained_repairs[path].head_sha if path in retained_repairs else None,
            )
        candidates = [
            (path, _retained_candidate_head(
                path, scope, root=root, owner=owner, runner=runner,
            ))
            for path in paths
        ]
        foreign_candidates: list[tuple[Path, str]] = []
        foreign_by_path = {lease.path: lease for lease in foreign_leases}
        rebound_candidates: dict[Path, PRCheckoutLease] = {}
        if foreign_leases:
            active_paths = {
                path.resolve(strict=False) for path in active_pr_checkout_lease_paths()
            }
            live_leases = [
                lease for lease in foreign_leases
                if lease.path.resolve(strict=False) in active_paths
            ]
            for lease in live_leases:
                head = _run(
                    runner,
                    ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                    "live PR checkout lease has no HEAD",
                ).lower()
                foreign_candidates.append((lease.path, head))
            foreign_leases = [
                lease for lease in foreign_leases if lease not in live_leases
            ]

            try:
                observed_head = _observe_current_pr_head(scope)
            except Exception:  # noqa: BLE001 - observation failures must fail closed
                observed_head = None

            classified = {
                lease.path: _foreign_candidate_head(
                    lease, scope, owner=owner, runner=runner, moved_repair=lease.path in moved_repairs,
                )
                for lease in foreign_leases
                if observed_head == scope.observed_head_sha.lower()
            }
            stale = [
                lease for lease in foreign_leases
                if observed_head is not None and lease.head_sha.lower() != observed_head
                and lease.path not in retained_repairs
                and not classified.get(lease.path, ("", False))[1]
            ]
            retained: list[tuple[Path, str]] = []
            for lease in stale:
                head = _run(
                    runner,
                    ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                    "retained PR checkout has no HEAD",
                ).lower()
                status = _run(
                    runner,
                    ["git", "-C", str(lease.path), "status", "--porcelain=v1",
                     "--untracked-files=all"],
                    "retained PR checkout status inspection failed",
                )
                if status:
                    retained.append((lease.path, head))
                    continue
                if head != lease.head_sha.lower():
                    published_head = _run(
                        runner,
                        [
                            "git", "-C", str(lease.path), "rev-parse", "--verify",
                            f"{PUBLISHED_HEAD_REF}^{{commit}}",
                        ],
                        "PR checkout lease cleanup found no publication proof",
                    ).lower()
                    ancestor = runner([
                        "git", "-C", str(lease.path), "merge-base", "--is-ancestor",
                        head, published_head,
                    ])
                    if ancestor.returncode not in {0, 1}:
                        raise RuntimeError(
                            (ancestor.stderr or ancestor.stdout).strip()
                            or "PR checkout lease publication ancestry inspection failed"
                        )
                    unexplained = () if ancestor.returncode == 0 else (
                        _unexplained_publication_paths(
                            lease,
                            head=head,
                            published_head=published_head,
                            base_ref=scope.base_ref,
                            runner=runner,
                        )
                    )
                    if unexplained and _origin_contains_head(lease, head, runner) is not True:
                        retained.append((lease.path, head))

            if retained:
                _report_retained_candidates("pr_checkout_lease_retained", scope, retained)

            for lease in stale:
                _cleanup_pr_checkout_lease_unlocked(
                    lease, base_ref=scope.base_ref, runner=runner,
                )
                _report_superseded_lease(scope, lease, observed_head)
            foreign_leases = [lease for lease in foreign_leases if lease not in stale]
            for lease in foreign_leases:
                head, reusable = classified.get(lease.path) or (
                    _run(
                        runner,
                        ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
                        "retained PR checkout has no HEAD",
                    ).lower(), False,
                )
                if reusable and observed_head == scope.observed_head_sha.lower():
                    candidates.append((lease.path, head))
                    rebound_candidates[lease.path] = lease
                else:
                    foreign_candidates.append((lease.path, head))

        # Classify before _recover or _rebind writes a new expiry. Recorded
        # handoffs keep their verified lineage base and are tested at rebind.
        for path, _head in tuple(candidates):
            existing = _lease_from_recorded_metadata(path, root)
            if path in moved_repairs or existing.repair_publication_sha is not None:
                continue
            if interrupted_pr_checkout(existing, scope, runner=runner) is not None:
                continue
            if (path not in retained_repairs and _reclaim_changed_base_candidate(
                existing, scope, _head, runner=runner,
                notices=review_state.checkout_recovery_notices if review_state else None,
            )) or _discard_divergent_candidate(
                existing, scope, runner=runner,
                notices=review_state.checkout_recovery_notices if review_state else None,
            ):
                candidates = [(p, h) for p, h in candidates if p != path]
                rebound_candidates.pop(path, None)
        unpublished = [
            (path, head) for path, head in candidates
            if head != scope.observed_head_sha.lower()
        ]
        own_unpublished = [
            (path, head) for path, head in foreign_candidates
            if _is_own_unpublished_candidate(
                foreign_by_path[path], scope, head, runner=runner,
            )
        ]
        foreign_candidates = [
            candidate for candidate in foreign_candidates if candidate not in own_unpublished
        ]
        refused_unpublished = [*unpublished, *own_unpublished]
        if foreign_candidates:
            _report_retained_candidates(
                "pr_checkout_lease_scope_conflict",
                scope,
                [*refused_unpublished, *foreign_candidates],
            )
            named = ", ".join(
                f"{head} ({path}, scope mismatch)"
                for path, head in [*refused_unpublished, *foreign_candidates]
            )
            raise RuntimeError(
                "unpublished PR checkout lease candidates include another scope; "
                f"refusing reuse: {named}"
            )
        distinct = sorted({head for _path, head in refused_unpublished})
        if len(distinct) > 1:
            _report_retained_candidates(
                "pr_checkout_lease_candidates_diverged", scope, refused_unpublished,
            )
            named = ", ".join(f"{head} ({path})" for path, head in refused_unpublished)
            raise RuntimeError(
                "divergent unpublished PR checkout lease candidates; "
                f"refusing implicit selection: {named}"
            )
        if own_unpublished:
            _report_retained_candidates(
                "pr_checkout_lease_unpublished_own_commits", scope, own_unpublished,
                reason="unpublished_own_commits",
                published_head=scope.observed_head_sha.lower(),
            )
            # One distinct head, no paths or unbounded candidate list in the reason.
            raise RuntimeError(
                f"unpublished_own_commits: your PR checkout lease HEAD {distinct[0]} "
                f"has unpushed commits beyond published head {scope.observed_head_sha.lower()}; "
                "refusing reuse. Push those commits with repo_push, then re-scope for the "
                "new head, or discard them with repo_cleanup, then re-scope."
            )
        if candidates:
            chosen_path, chosen_head = unpublished[0] if unpublished else candidates[0]
            if chosen_path in rebound_candidates:
                lease = _rebind_foreign_candidate(
                    rebound_candidates[chosen_path],
                    scope,
                    head=chosen_head,
                    ttl=ttl,
                    review_state=review_state,
                    runner=runner,
                    attest_resume=attest_resume,
                    retained_repair=chosen_path in retained_repairs,
                    publication=moved_repairs.get(chosen_path),
                )
            else:
                lease = _recover_pr_checkout_lease_unlocked(
                    chosen_path,
                    scope,
                    owner=owner,
                    lease_root=root,
                    renew_expired=True,
                    ttl=ttl,
                    review_state=review_state,
                    runner=runner,
                    attest_resume=attest_resume,
                )
            if unpublished:
                _report_retained_candidates(
                    "pr_checkout_lease_resumed", scope, unpublished,
                )
            restored = ()
            if lease.repair_publication_sha is None:
                lease, restored = _restore_reclaimed_bundles(
                    lease, scope, review_state=review_state, runner=runner, attest_resume=attest_resume,
                )
            _report_lease_acquired(lease, acquisition="resume", runner=runner)
            return lease, restored or tuple(distinct)
        lease = _create_pr_checkout_lease_locked(
            scope,
            owner=owner,
            lease_root=root,
            ttl=ttl,
            review_state=review_state,
            runner=runner,
        )
        lease, restored = _restore_reclaimed_bundles(
            lease, scope, review_state=review_state, runner=runner, attest_resume=attest_resume,
        )
        _report_lease_acquired(lease, acquisition="recovery" if restored else "fresh", runner=runner)
        return lease, restored
    except (OSError, RuntimeError, ValueError, LeaseAttestationRefusal) as exc:
        repair_bundles = {}
        for path, retained in retained_repairs.items():
            if path.is_dir():
                try:
                    repair_bundles[path] = _snapshot_refused_repair(retained, runner=runner)
                except (OSError, RuntimeError, ValueError):
                    # A live checkout or failed snapshot still retains its work.
                    continue
        if review_state is not None:
            # Keep a host-derived diagnosis even when pre-turn checkout consumed
            # its one-shot grant and tentative attachment has been revoked.
            for path in sorted(root.iterdir()):
                if path.name.startswith(".") or path.is_symlink() or not path.is_dir():
                    continue
                try:
                    retained = _lease_from_recorded_metadata(path, root)
                    if (retained.canonical_repo != scope.canonical_repo
                            or retained.pr_number != scope.pr_number):
                        continue
                    head = (retained.head_sha if _SHA_RE.fullmatch(retained.head_sha)
                            else "<unavailable>")
                    try:
                        head = _run(runner, ["git", "-C", str(path), "rev-parse", "HEAD"],
                                    "retained checkout head unavailable")
                    except (OSError, RuntimeError):
                        head += " (recorded; inspection unavailable)"
                    bundle = repair_bundles.get(path)
                    bundle_id = f"{path.name}-{retained.recovery_id}"
                    recovery = f"mimir cultivate pr-lease recovery restore {bundle_id}"
                    review_state.checkout_recovery_notices.append({
                        "reason": "retained_lease_requires_recovery",
                        "bundle_id": bundle_id,
                        "recovery": recovery,
                        "message": (
                            f"Retained PR lease {scope.canonical_repo}#{scope.pr_number}: "
                            f"local HEAD {head}, expires {retained.expires_at.isoformat()}, "
                            f"checkout {path}. Operator action required: "
                            + (f"bundle {bundle_id} is available; run `{recovery}` under matching PR authority."
                               if bundle else f"keep the checkout until bundle {bundle_id} is reclaimed; "
                               f"then run `{recovery}` under matching PR authority.")
                        ),
                    })
                except (OSError, RuntimeError, ValueError):
                    continue
        elif repair_bundles:
            commands = ", ".join(
                f"`mimir cultivate pr-lease recovery restore {bundle.stem}`"
                for bundle in repair_bundles.values()
            )
            exc.args = (f"{exc}; operator action required: {commands}",)
        raise
    finally:
        if not borrowed:
            fcntl.flock(directory_fd, fcntl.LOCK_UN)
        os.close(directory_fd)


def cleanup_pr_checkout_lease(
    lease: PRCheckoutLease, *, base_ref: str | None = None,
    review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
    deleter: Callable[[PRCheckoutLease], None] | None = None,
    before_bundle: Callable[[], None] | None = None,
    maintenance_only: bool = False,
) -> bool:
    """Reclaim a checkout without racing an active repository handler."""
    if lease.lease_root.is_symlink():
        raise RuntimeError("PR checkout lease root may not be a symlink")
    from mimir.tools.budget_gate import borrowed_pr_checkout_lock

    root = lease.lease_root.resolve(strict=True)
    scope = lease.action_scope
    admission = _legacy_pr_admission(scope, continuing=True) if scope is not None else nullcontext(False)
    with admission as may_remint:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if not borrowed_pr_checkout_lock(root):
                _lock_pr_lease_root(fd, fcntl.LOCK_EX)
            return _cleanup_pr_checkout_lease_unlocked(
                lease, base_ref=base_ref, review_state=review_state,
                runner=runner, deleter=deleter, before_bundle=before_bundle,
                maintenance_only=maintenance_only, may_remint=may_remint,
            )
        finally:
            os.close(fd)


def _cleanup_pr_checkout_lease_unlocked(
    lease: PRCheckoutLease,
    *,
    base_ref: str | None = None,
    review_state: RepoReviewState | None = None,
    runner: Runner = _default_runner,
    deleter: Callable[[PRCheckoutLease], None] | None = None,
    before_bundle: Callable[[], None] | None = None,
    maintenance_only: bool = False,
    may_remint: bool = False,
) -> bool:
    """Remove an exact lease, preserving any work not proven published."""
    if not lease.path.exists() and not lease.path.is_symlink():
        _release_repo_test_reservation(lease)
        if review_state is not None:
            review_state.revoke_checkout_lease(lease)
        lease.revoke()
        return False
    _safe_lease_path(lease.lease_root, lease.path, must_exist=True)
    try:
        raw = json.loads((lease.path / _METADATA).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("PR checkout lease cleanup metadata is invalid") from exc
    expected = _metadata(lease)
    if not isinstance(raw, dict):
        raise RuntimeError(
            "PR checkout lease cleanup metadata type mismatch: "
            f"expected dict; actual {type(raw).__name__}"
        )
    for key in _CLEANUP_IDENTITY_FIELDS:
        if key not in raw:
            raise RuntimeError(
                f"PR checkout lease cleanup metadata {key} mismatch: "
                f"expected {expected[key]!r}; actual <missing>"
            )
    for key, value in expected.items():
        # Version describes metadata shape, not checkout identity. Older shapes
        # remain safe when all identity fields are present and match.
        if key != "version" and key in raw and raw[key] != value:
            raise RuntimeError(
                f"PR checkout lease cleanup metadata {key} mismatch: "
                f"expected {value!r}; actual {raw[key]!r}"
            )
    if lease.pinned_review:
        if not lease.review_only or raw.get("pinned_review") is not True or (lease.path / _METADATA).is_symlink():
            raise RuntimeError("pinned review checkout cleanup identity mismatch")
        if maintenance_only:
            return False
        if deleter is None:
            rmtree_missing_ok(lease.path)
        else:
            deleter(lease)
        _release_repo_test_reservation(lease)
        if review_state is not None:
            review_state.revoke_checkout_lease(lease)
        lease.revoke()
        return True
    attached = review_state is not None and review_state.checkout_lease is lease
    notice = _supersede_maintenance_checkout(lease, runner=runner, attached=attached)
    if notice is not None:
        if review_state is not None:
            review_state.checkout_recovery_notices.append(notice)
            review_state.revoke_checkout_lease(lease)
            if maintenance_only and may_remint:
                # Re-establish a lease only after the candidate is safely out
                # of circulation. If the remote moved, ordinary checkout will
                # create it under a fresh scope instead.
                scope = review_state.action_scope
                fresh = _create_pr_checkout_lease_locked(
                    scope, owner=scope.principal, lease_root=lease.lease_root,
                    review_state=review_state, runner=runner, ttl=timedelta(hours=2),
                )
                review_state.record_git_head(scope.scope_id, fresh.head_sha)
        return True
    if maintenance_only:
        return False
    head = _run(
        runner,
        ["git", "-C", str(lease.path), "rev-parse", "--verify", "HEAD"],
        "PR checkout lease cleanup found no HEAD",
    ).lower()
    origin = _run(
        runner,
        ["git", "-C", str(lease.path), "config", "--get", "remote.origin.url"],
        "PR checkout lease cleanup found no origin",
    )
    if origin != lease.canonical_origin:
        raise RuntimeError(
            "PR checkout lease cleanup origin mismatch: "
            f"expected {lease.canonical_origin!r}; actual {origin!r}"
        )
    expected_branch = lease.destination_ref.removeprefix("refs/heads/")
    branch_result = runner([
        "git", "-C", str(lease.path), "symbolic-ref", "--quiet", "--short", "HEAD",
    ])
    branch = branch_result.stdout.strip() if branch_result.returncode == 0 else "<detached>"
    if branch != expected_branch:
        raise RuntimeError(
            "PR checkout lease cleanup branch mismatch: "
            f"expected {expected_branch!r}; actual {branch!r}"
        )
    status = _run(
        runner,
        ["git", "-C", str(lease.path), "status", "--porcelain=v1",
         "--untracked-files=all"],
        "PR checkout lease cleanup status inspection failed",
    )
    published = runner([
        "git", "-C", str(lease.path), "rev-parse", "--verify",
        f"{PUBLISHED_HEAD_REF}^{{commit}}",
    ])
    ancestor_returncode = 1
    published_head = "<missing>"
    if published.returncode == 0:
        published_head = published.stdout.strip().lower()
        ancestor = runner([
            "git", "-C", str(lease.path), "merge-base", "--is-ancestor", head,
            published_head,
        ])
        if ancestor.returncode not in {0, 1}:
            raise RuntimeError(
                (ancestor.stderr or ancestor.stdout).strip()
                or "PR checkout lease publication ancestry inspection failed"
            )
        ancestor_returncode = ancestor.returncode
    unexplained: tuple[str, ...] = ()
    if published.returncode == 0 and ancestor_returncode == 1 and base_ref is not None:
        unexplained = _unexplained_publication_paths(
            lease,
            head=head,
            published_head=published_head,
            base_ref=base_ref,
            runner=runner,
        )
    retained_head = (
        published.returncode != 0
        or (ancestor_returncode == 1 and (base_ref is None or bool(unexplained)))
    )
    if retained_head and not status and _origin_contains_head(lease, head, runner) is True:
        retained_head = False
    if status or retained_head:
        if before_bundle is not None:
            before_bundle()
        _recover_retained_checkout(
            lease, head=head, dirty=bool(status), runner=runner,
        )
    if deleter is None:
        rmtree_missing_ok(lease.path)
    else:
        deleter(lease)
    _release_repo_test_reservation(lease)
    if review_state is not None:
        review_state.revoke_checkout_lease(lease)
    lease.revoke()
    return True

# Typed Git operations
import base64
import json
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, replace
import os
from pathlib import Path, PurePosixPath
import re
import selectors
import signal
import subprocess
import threading
import time
from typing import Any, Iterator, Protocol, TypeAlias
import uuid
from urllib.parse import urlsplit

from mimir.access_control import ToolFlowDirection, authorize_repo_pr_tool, run_pr_trust_check
from mimir.git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME
from .policy import RetainedFactoryScope, RepoPRAction, RepoPRActionScope, RepoReviewState

from mimir.redaction import redact_text


_DEFAULT_GIT = Path("/usr/bin/git")
_DEFAULT_TIMEOUT_SECONDS = 20.0
_DEFAULT_OUTPUT_BYTES = 1_048_576
_MAX_PATHS = 256
_MAX_DELETE_PATHS = 50
_MAX_MESSAGE_BYTES = 64 * 1024
_SHA_RE = re.compile(r"[0-9a-fA-F]{40}")
_REF_RE = re.compile(r"refs/heads/[A-Za-z0-9][A-Za-z0-9._/-]*")
_FILTER_KEY_RE = re.compile(r"filter\.([^.\x00]+)\.(clean|smudge|process)")
_MERGE_KEY_RE = re.compile(r"merge\.([^.\x00]+)\.driver")
_RECENT_AGENT_PUSH_LIMIT = 1024
_URL_USERINFO_RE = re.compile(r"(?i)([a-z][a-z0-9+.-]{0,31}://)[^/@\s]+@")
_HISTORY_REWRITE_EVENT_TYPES = frozenset({
    # Own-PR heartbeat maintenance has the same rebase publication authority as
    # poller remediation, still bounded by exact-head leases and protected refs.
    "heartbeat_pr_maintenance",
    "pr_changes_requested_stale",
    "pr_ci_failure",
})
_PROTECTED_BRANCH_REFS = frozenset({"refs/heads/main", "refs/heads/master"})
_recent_agent_pushes: OrderedDict[tuple[str, int, str, str], None] = OrderedDict()
_recent_agent_pushes_lock = threading.Lock()
_verified_pushes: OrderedDict[tuple[str, int, str, str], None] = OrderedDict()
_verified_pushes_lock = threading.Lock()
_ancestral_verified_pushes: OrderedDict[tuple[str, int, str], None] = OrderedDict()


def _history_rewrite_push_permitted(scope: RepoPRActionScope) -> bool:
    return (
        scope.event_type in _HISTORY_REWRITE_EVENT_TYPES
        and scope.destination_ref not in _PROTECTED_BRANCH_REFS
    )


def _record_agent_push(scope: RepoPRActionScope, pushed_head: str) -> None:
    if scope.event_type != "pr_changes_requested_stale":
        return
    key = (
        scope.canonical_repo.lower(), scope.pr_number,
        scope.observed_head_sha.lower(), pushed_head.lower(),
    )
    with _recent_agent_pushes_lock:
        _recent_agent_pushes[key] = None
        _recent_agent_pushes.move_to_end(key)
        while len(_recent_agent_pushes) > _RECENT_AGENT_PUSH_LIMIT:
            _recent_agent_pushes.popitem(last=False)


def was_agent_push(
    repository: str, pull_request: int, previous_head: str, current_head: str,
) -> bool:
    """Return whether this process verified the exact remediation push."""
    key = (repository.lower(), pull_request, previous_head.lower(), current_head.lower())
    with _recent_agent_pushes_lock:
        return key in _recent_agent_pushes


def _record_verified_push(
    scope: RepoPRActionScope, previous_head: str, pushed_head: str, *,
    fast_forward: bool = False,
) -> None:
    from mimir.ci_job_logs import observe_ci_job_log_head

    observe_ci_job_log_head(scope.canonical_repo, scope.pr_number, pushed_head)
    key = (scope.canonical_repo.casefold(), scope.pr_number,
           previous_head.casefold(), pushed_head.casefold())
    with _verified_pushes_lock:
        _verified_pushes[key] = None
        _verified_pushes.move_to_end(key)
        while len(_verified_pushes) > _RECENT_AGENT_PUSH_LIMIT:
            _verified_pushes.popitem(last=False)
        if fast_forward:
            _ancestral_verified_pushes[(key[0], key[1], key[2])] = None
            while len(_ancestral_verified_pushes) > _RECENT_AGENT_PUSH_LIMIT:
                _ancestral_verified_pushes.popitem(last=False)


def was_verified_push(
    repository: str, pull_request: int, previous_head: str, current_head: str,
) -> bool:
    """Recognize an exact verified publication, independently of review policy."""
    key = (repository.casefold(), pull_request,
           previous_head.casefold(), current_head.casefold())
    with _verified_pushes_lock:
        return key in _verified_pushes


def was_superseded_by_own_push(repository: str, pull_request: int, head: str) -> bool:
    """Recognize only an ancestor displaced by a verified fast-forward push."""
    with _verified_pushes_lock:
        return (repository.casefold(), pull_request, head.casefold()) in _ancestral_verified_pushes

_BASE_CONFIG = (
    "-c", "core.fsmonitor=",
    "-c", "core.hooksPath=/dev/null",
    "-c", "core.pager=cat",
    "-c", "diff.external=",
    "-c", "credential.helper=",
    "-c", "http.extraHeader=",
    "-c", "http.proxy=",
    "-c", "http.followRedirects=false",
    "-c", "commit.gpgSign=false",
    "-c", "merge.gpgSign=false",
    "-c", "push.pushOption=",
    "-c", "protocol.allow=never",
    "-c", "submodule.recurse=false",
)


class GitRefusal(RuntimeError):
    """A named policy refusal, distinct from a Git command failure.

    Omitted phase information deliberately fails closed to the post-execution
    verdict; known pre-execution sites pass ``execution_started=False``.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        execution_started: bool = True,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.execution_started = execution_started


BASE_ADVANCED_SINCE_EVENT = "base_advanced_since_event"
BASE_MERGE_LIMIT_EVENT = "repo_merge_base_limit"
_MAX_BASE_MERGE_ADVANCES = 3
_REMERGE_TEST_GUIDANCE = (
    "Run focused repo_test checks for the paths changed by this turn, including any "
    "conflict-resolved paths, at the new HEAD before retrying repo_push. "
    "PR CI supplies full-suite evidence for a clean re-merge."
)


def _redact_git_output(text: str) -> str:
    """Redact token-shaped secrets and URL userinfo from Git diagnostics."""
    return _URL_USERINFO_RE.sub(r"\1[REDACTED]@", redact_text(text))


@dataclass(frozen=True)
class GitProcessResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False
    output_limited: bool = False


class GitRunner(Protocol):
    def __call__(
        self,
        argv: tuple[str, ...],
        *,
        env: dict[str, str],
        timeout: float,
        output_limit: int,
    ) -> GitProcessResult: ...


@dataclass(frozen=True)
class GitOperationResult:
    ok: bool
    code: str
    stdout: str = ""
    stderr: str = ""


@dataclass(frozen=True)
class GitDeleteResult(GitOperationResult):
    deleted_paths: tuple[str, ...] = ()
    status: str = ""


def _git_failure_detail(result: GitProcessResult) -> str:
    """Return all scrubbed Git diagnostics, or an explicit silent-failure reason."""
    detail = "\n".join(
        output.strip() for output in (result.stderr, result.stdout) if output.strip()
    )
    return detail or f"Git exited with status {result.returncode} without diagnostic output"


@dataclass(frozen=True)
class GitFetch:
    """Fetch only the current observed head and fixed base bound into the scope.

    The observed head advances only after verified own-publication; it is not
    an immutable snapshot for the lifetime of the turn.
    """


@dataclass(frozen=True)
class GitStatus:
    include_untracked: bool = True


@dataclass(frozen=True)
class GitDiff:
    mode: Literal["working", "staged", "base"] = "working"
    paths: tuple[str, ...] = ()
    failing_test: str | None = None
    imported_modules: tuple[str, ...] = ()
    inputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class GitUnmerged:
    """Inspect the unmerged index, returning Git's NUL-delimited records."""


@dataclass(frozen=True)
class GitStage:
    paths: tuple[str, ...]


@dataclass(frozen=True)
class GitDeletePaths:
    paths: tuple[str, ...]


@dataclass(frozen=True)
class ConflictResolutionEvidence:
    path: str
    base_property: str
    base_verification: str
    head_property: str
    head_verification: str


@dataclass(frozen=True)
class _ConflictMerge:
    original_head: str
    base: str
    pr_paths: frozenset[str]
    conflicted_paths: frozenset[str]
    full_test_required: bool = True
    pr_head_merge: bool = False


@dataclass(frozen=True)
class GitCommit:
    paths: tuple[str, ...]
    message: str
    conflict_evidence: tuple[ConflictResolutionEvidence, ...] = ()


@dataclass(frozen=True)
class GitMerge:
    """Merge the server-bound observed base commit."""


@dataclass(frozen=True)
class GitMergeAbort:
    """Abort an in-progress merge; never inferred from GitMerge."""


@dataclass(frozen=True)
class GitRebase:
    """Rebase onto the server-bound observed base commit."""


@dataclass(frozen=True)
class GitRebaseAbort:
    """Abort an in-progress rebase; never inferred from GitRebase."""


@dataclass(frozen=True)
class GitRevert:
    commit: str


@dataclass(frozen=True)
class GitRevertAbort:
    """Abort an in-progress revert; separately selected and authorized."""


@dataclass(frozen=True)
class GitPush:
    """Push HEAD to the single destination ref bound into the scope."""


GitOperation: TypeAlias = (
    GitFetch | GitStatus | GitDiff | GitUnmerged | GitStage | GitDeletePaths | GitCommit
    | GitMerge | GitMergeAbort | GitRebase | GitRebaseAbort
    | GitRevert | GitRevertAbort | GitPush
)


def _sanitized_git_env() -> dict[str, str]:
    env = {
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME": "/nonexistent",
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "GIT_ATTR_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_PAGER": "cat",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ASKPASS": "/bin/false",
    }
    return env


def hardened_git_command(
    root: Path,
    arguments: tuple[str, ...],
    *,
    timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    output_limit: int = _DEFAULT_OUTPUT_BYTES,
    runner: GitRunner | None = None,
) -> GitProcessResult:
    """Run a local Git read with the repository tools' hardened configuration."""
    argv = (
        str(_DEFAULT_GIT), "-C", str(root), *_BASE_CONFIG,
        "--no-pager", "--no-optional-locks", *arguments,
    )
    run = runner or _bounded_subprocess_runner
    return run(
        argv,
        env=_sanitized_git_env(),
        timeout=timeout,
        output_limit=output_limit,
    )


def _bounded_subprocess_runner(
    argv: tuple[str, ...],
    *,
    env: dict[str, str],
    timeout: float,
    output_limit: int,
) -> GitProcessResult:
    """Run one argv without a shell, bounding wall time and captured bytes."""
    process = subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        close_fds=True,
        start_new_session=True,
    )
    assert process.stdout is not None and process.stderr is not None
    streams = {process.stdout: bytearray(), process.stderr: bytearray()}
    selector = selectors.DefaultSelector()
    for stream in streams:
        os.set_blocking(stream.fileno(), False)
        selector.register(stream, selectors.EVENT_READ)
    deadline = time.monotonic() + timeout
    timed_out = False
    output_limited = False
    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            for key, _events in selector.select(min(remaining, 0.1)):
                stream = key.fileobj
                chunk = os.read(stream.fileno(), 64 * 1024)
                if not chunk:
                    selector.unregister(stream)
                    continue
                target = streams[stream]
                room = output_limit - len(target)
                target.extend(chunk[:max(room, 0)])
                if len(chunk) > room:
                    output_limited = True
                    break
            if output_limited:
                break
        if timed_out or output_limited:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                # A departed or no-longer-owned group must not mask the result.
                pass
        returncode = process.wait(timeout=1)
    finally:
        selector.close()
        for stream in streams:
            stream.close()
    stdout = bytes(streams[process.stdout]).decode("utf-8", "replace")
    stderr = bytes(streams[process.stderr]).decode("utf-8", "replace")
    return GitProcessResult(returncode, stdout, stderr, timed_out, output_limited)


def retained_factory_subprocess_runner(
    argv: tuple[str, ...],
    *,
    timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    output_limit: int = _DEFAULT_OUTPUT_BYTES,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    """Run one retained-tree argv through the checkout owner's control path."""
    from .worklink.worker_client import run_factory_control

    try:
        if "clone" in argv and "--" in argv:
            separator = argv.index("--")
            checkout = Path(argv[separator + 1])
        else:
            checkout_index = argv.index("-C") + 1
            checkout = Path(argv[checkout_index])
    except (ValueError, IndexError) as exc:
        raise ValueError("hardened Git argv has no checkout") from exc
    return run_factory_control(
        checkout,
        argv,
        env=env or _sanitized_git_env(),
        timeout=timeout,
        output_limit=output_limit,
    )


@contextmanager
def retained_factory_snapshot_bundle(source: Path) -> Iterator[Path]:
    """Export retained history owner-side and remove the handoff owner-side."""
    from .worklink.worker_client import run_factory_control

    artifact = source / f".mimir-repo-test-{uuid.uuid4().hex}.bundle"
    try:
        create = retained_factory_subprocess_runner((
            "git", "-C", str(source), *_BASE_CONFIG,
            "bundle", "create", str(artifact), "--all",
        ))
        if create.returncode != 0:
            raise OSError("retained snapshot bundle creation failed")
        yield artifact
    finally:
        removed = run_factory_control(
            source,
            ("/bin/rm", "-f", "--", str(artifact)),
            env=_sanitized_git_env(),
            timeout=_DEFAULT_TIMEOUT_SECONDS,
            output_limit=_DEFAULT_OUTPUT_BYTES,
        )
        if removed.returncode != 0:
            raise OSError("retained snapshot bundle cleanup failed")


def retained_factory_git_runner(
    argv: tuple[str, ...],
    *,
    env: dict[str, str],
    timeout: float,
    output_limit: int,
) -> GitProcessResult:
    """Adapt owner-side retained execution to the repository tool result type."""
    result = retained_factory_subprocess_runner(
        argv, env=env, timeout=timeout, output_limit=output_limit,
    )
    return GitProcessResult(
        result.returncode,
        result.stdout.decode("utf-8", "replace"),
        result.stderr.decode("utf-8", "replace"),
    )


def _validate_path(path: str) -> str:
    candidate = PurePosixPath(path)
    if (
        not path
        or "\x00" in path
        or path.startswith(("-", ":"))
        or candidate.is_absolute()
        or any(part in {"", ".", ".."} for part in candidate.parts)
        or "\\" in path
    ):
        raise GitRefusal("invalid_path", "Git paths must be literal repository-relative paths")
    return f":(literal){path}"


def _validated_paths(paths: tuple[str, ...], *, required: bool) -> tuple[str, ...]:
    if not isinstance(paths, tuple):
        raise GitRefusal("invalid_shape", "Git paths must be a tuple")
    if required and not paths:
        raise GitRefusal("explicit_paths_required", "at least one explicit path is required")
    if len(paths) > _MAX_PATHS or len(set(paths)) != len(paths):
        raise GitRefusal("invalid_paths", "Git paths are duplicated or exceed the server limit")
    for path in paths:
        _validate_path(path)
    return paths


def _out_of_scope_paths_message(paths: set[str]) -> str:
    """Bound index path names and escape controls before adding them to a refusal."""
    if not paths:
        return "nothing staged"
    # These names come from the index, not from a requested Git operation.
    # Render them as data without changing the dirty_out_of_scope refusal code.
    shown = sorted(paths)[:10]
    names = ", ".join(repr(path) for path in shown)
    more = len(paths) - len(shown)
    return f"{names} … and {more} more" if more else names


def _remediation_scope_marker(body: str, head: str) -> dict[str, Any] | None:
    """Parse an explicit whole-comment marker; never interpret prose as authority."""
    prefix = "WORKLINK_REMEDIATION_SCOPE "
    if not body.startswith(prefix):
        return None
    try:
        marker = json.loads(body[len(prefix):])
        if (
            not isinstance(marker, dict)
            or marker.get("head") != head
            or not isinstance(marker.get("reason"), str)
            or not marker["reason"].strip()
            or not isinstance(marker.get("paths"), list)
            or not all(isinstance(path, str) for path in marker["paths"])
        ):
            return None
        paths = _validated_paths(tuple(marker["paths"]), required=True)
        # Unlike Git's literal pathspecs, authorizations must name canonical
        # individual paths, never globs, directories, or normalized aliases.
        if any(
            any(token in path for token in "*?[]")
            or any(part in {"", ".", ".."} for part in path.split("/"))
            for path in paths
        ):
            return None
        return marker
    except (ValueError, GitRefusal):
        return None


class RepoGitTools:
    """Execute closed Git operations against one active repository scope."""

    def __init__(
        self,
        review_state: RepoReviewState | None = None,
        *,
        retained_scope: RetainedFactoryScope | None = None,
        git_executable: Path = _DEFAULT_GIT,
        runner: GitRunner = _bounded_subprocess_runner,
        timeout: float = _DEFAULT_TIMEOUT_SECONDS,
        output_limit: int = _DEFAULT_OUTPUT_BYTES,
        enforce: bool = True,
        auth_context: Any = None,
    ) -> None:
        if (review_state is None) == (retained_scope is None):
            raise ValueError("exactly one repository scope is required")
        if timeout <= 0 or output_limit <= 0:
            raise ValueError("Git timeout and output limit must be positive")
        if not git_executable.is_absolute():
            raise ValueError("Git executable pin must be absolute")
        try:
            executable = git_executable.resolve(strict=True)
        except OSError as exc:
            raise ValueError("Git executable pin is missing") from exc
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise ValueError("Git executable pin is not executable")
        self._state = review_state
        self._scope = (
            review_state.action_scope if review_state is not None else retained_scope
        )
        self._retained = retained_scope is not None
        self._git = str(executable)
        self._runner = runner
        self._timeout = timeout
        self._output_limit = output_limit
        self._enforce = enforce
        self._auth_context = auth_context
        self._env = _sanitized_git_env()
        self._execution_started = False
        self._root = self._validate_lease()
        self._validate_scope()
        self._expected_head = (
            review_state.git_expected_head or self._scope.observed_head_sha
        ).lower() if review_state is not None else ""

    @property
    def environment(self) -> dict[str, str]:
        """Expose a copy for audit/tests; mutations cannot affect execution."""
        return self._env.copy()

    @property
    def execution_started(self) -> bool:
        """Return whether this instance attempted a Git subprocess."""
        return self._execution_started

    def _validate_scope(self) -> None:
        if self._retained:
            return
        assert isinstance(self._scope, RepoPRActionScope)
        if not _SHA_RE.fullmatch(self._scope.observed_head_sha):
            raise GitRefusal("invalid_scope", "scope head is not a full commit id", execution_started=False)
        if not _SHA_RE.fullmatch(self._scope.observed_base_sha):
            raise GitRefusal("invalid_scope", "scope base is not a full commit id", execution_started=False)
        if not _REF_RE.fullmatch(self._scope.destination_ref) or any(
            token in self._scope.destination_ref for token in ("..", "//", "@{", "\\")
        ):
            raise GitRefusal("invalid_scope", "scope destination is not a branch ref", execution_started=False)
        base_ref = f"refs/heads/{self._scope.base_ref}"
        if not _REF_RE.fullmatch(base_ref) or any(
            token in base_ref for token in ("..", "//", "@{", "\\")
        ):
            raise GitRefusal("invalid_scope", "scope base is not a branch ref", execution_started=False)
        if self._scope.head_remote != "origin" or not self._scope.canonical_origin:
            raise GitRefusal("invalid_scope", "scope remote is not server-bound origin", execution_started=False)

    def _validate_lease(self) -> Path:
        if self._retained:
            assert isinstance(self._scope, RetainedFactoryScope)
            from .worklink.worker_client import factory_checkout_for_path

            path = Path(self._scope.sandbox)
            binding = factory_checkout_for_path(path)
            try:
                root = path.resolve(strict=True)
            except OSError as exc:
                raise GitRefusal("invalid_checkout", "retained checkout is unavailable", execution_started=False) from exc
            if (
                root != path
                or not root.is_dir()
                or root.parent.name != ".factory-sandboxes"
                or root.name != self._scope.run_id
                or binding is None
                or binding[1:] != (self._scope.issue_id, self._scope.attempt)
            ):
                raise GitRefusal("invalid_checkout", "retained checkout identity is invalid", execution_started=False)
            return root
        assert self._state is not None
        assert isinstance(self._scope, RepoPRActionScope)
        lease = self._state.checkout_lease
        if (
            lease is None
            or lease.scope_id != self._scope.scope_id
            or lease.owner != self._scope.principal
            or not lease.is_active
            or (self._scope.pinned_review and (
                not lease.pinned_review or self._state.git_expected_head != self._scope.observed_head_sha
                or lease.head_sha != self._scope.observed_head_sha
            ))
        ):
            raise GitRefusal("inactive_checkout", "an active matching checkout lease is required", execution_started=False)
        path = Path(lease.path)
        if path.is_symlink():
            raise GitRefusal("invalid_checkout", "checkout lease may not be a symlink", execution_started=False)
        try:
            root = path.resolve(strict=True)
            lease_root = Path(lease.lease_root).resolve(strict=True)
        except OSError as exc:
            raise GitRefusal("invalid_checkout", "checkout lease path is unavailable", execution_started=False) from exc
        if root.parent != lease_root or root == lease_root:
            raise GitRefusal("invalid_checkout", "checkout lease escapes its server root", execution_started=False)
        return root

    def _require_legacy_write(self) -> None:
        from .pr_write_retirement import write_retirement_active
        from .worklink.pr_ownership import PRControlError, remediation_ownership_refusal

        assert isinstance(self._scope, RepoPRActionScope)
        # Fence cached or replayed write scopes minted before cutover at use.
        if write_retirement_active():
            raise GitRefusal(
                "pr_write_retired", "PR write tools are retired; Worklink remediates this PR",
                execution_started=False,
            )

        refusal = remediation_ownership_refusal(self._scope.canonical_repo, self._scope.pr_number)
        if refusal is not None:
            raise GitRefusal("worklink_pr_owned", refusal, execution_started=False)
        try:
            with _legacy_pr_admission(self._scope, continuing=True):
                pass
        except (OSError, PRControlError) as exc:
            raise GitRefusal("worklink_pr_owned", str(exc), execution_started=False) from exc

    def _require(self, tool_name: str, *actions: RepoPRAction) -> None:
        if self._retained:
            if tool_name not in {
                "repo_status", "repo_diff", "repo_stage", "repo_commit",
            }:
                raise GitRefusal(
                    "scope_action_denied",
                    "retained factory scope does not grant this repository operation",
                    execution_started=False,
                )
            return
        assert isinstance(self._scope, RepoPRActionScope)
        if (not _review_only_scope(self._scope) and any(
            action in {RepoPRAction.WRITE, RepoPRAction.COMMIT, RepoPRAction.PUSH, RepoPRAction.TEST}
            for action in actions
        )):
            self._require_legacy_write()
        decision = authorize_repo_pr_tool(
            tool_name,
            self._scope,
            service_principal=None,
            enforce=self._enforce,
            flow_direction=ToolFlowDirection.UNKNOWN,
            required_actions=tuple(action.value for action in actions),
        )
        if not decision.allowed:
            detail = decision.refusal_detail or "scope does not grant the required action"
            if tool_name in {"repo_commit", "repo_push"} and _review_only_scope(self._scope):
                detail += (
                    "; this is a review-only scope. Discard local edits in the review lease "
                    "and put the requested changes in review comments for the author."
                )
            raise GitRefusal(
                "scope_action_denied",
                detail,
            )

    def _raw(
        self,
        arguments: tuple[str, ...],
        *,
        network: bool = False,
        network_remote: str | None = None,
        env: dict[str, str] | None = None,
        sensitive_values: tuple[str, ...] = (),
    ) -> GitProcessResult:
        transport: tuple[str, ...] = ()
        if network:
            origin = network_remote or self._scope.canonical_origin
            if origin.startswith(("https://", "http://")):
                transport = (
                    "-c", "protocol.https.allow=always",
                    "-c", "protocol.http.allow=always",
                )
            elif origin.startswith(("ssh://", "git@")):
                transport = ("-c", "protocol.ssh.allow=always", "-c", "core.sshCommand=/usr/bin/ssh")
            elif origin.startswith("file://") or Path(origin).is_absolute():
                transport = ("-c", "protocol.file.allow=always")
            else:
                raise GitRefusal("unsupported_transport", "scope origin transport is not allowed")
        argv = (
            self._git, "-C", str(self._root), *_BASE_CONFIG, *transport,
            "--no-pager", "--no-optional-locks", *arguments,
        )
        try:
            child_env = self._env.copy()
            if env:
                child_env.update(env)
            self._execution_started = True
            result = self._runner(
                argv, env=child_env, timeout=self._timeout,
                output_limit=self._output_limit,
            )
            for value in sorted(filter(None, sensitive_values), key=len, reverse=True):
                result = replace(
                    result,
                    stdout=result.stdout.replace(value, "[REDACTED]"),
                    stderr=result.stderr.replace(value, "[REDACTED]"),
                )
            return replace(
                result,
                stdout=_redact_git_output(result.stdout),
                stderr=_redact_git_output(result.stderr),
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise GitRefusal(
                "git_failed",
                "pinned Git execution failed",
                execution_started=True,
            ) from exc

    def _checked(
        self,
        arguments: tuple[str, ...],
        *,
        network: bool = False,
        network_remote: str | None = None,
        env: dict[str, str] | None = None,
        sensitive_values: tuple[str, ...] = (),
    ) -> GitProcessResult:
        result = self._raw(
            arguments,
            network=network,
            network_remote=network_remote,
            env=env,
            sensitive_values=sensitive_values,
        )
        if result.timed_out:
            raise GitRefusal("timeout", "Git operation exceeded its time limit")
        if result.output_limited:
            raise GitRefusal("output_limit", "Git operation exceeded its output limit")
        if result.returncode != 0:
            raise GitRefusal("git_failed", _git_failure_detail(result))
        return result

    def _config_overrides(self) -> tuple[str, ...]:
        result = self._raw((
            "config", "--local", "--null", "--name-only", "--get-regexp",
            r"^(filter\..*\.(clean|smudge|process)|merge\..*\.driver|url\..*\.(insteadOf|pushInsteadOf))$",
        ))
        if result.timed_out:
            raise GitRefusal("timeout", "Git config inspection exceeded its time limit")
        if result.output_limited:
            raise GitRefusal("output_limit", "Git config inspection exceeded its output limit")
        if result.returncode == 1 and not result.stdout:
            return ()
        if result.returncode != 0:
            raise GitRefusal("unsafe_repo_config", "repository configuration could not be inspected safely")
        names = result.stdout.split("\x00")
        if names[-1:] == [""]:
            names.pop()
        overrides: list[str] = []
        for name in names:
            if _FILTER_KEY_RE.fullmatch(name) or _MERGE_KEY_RE.fullmatch(name):
                overrides.extend(("-c", f"{name}="))
            elif name:
                # URL rewrites can redirect a server-bound remote and have no
                # safe generic neutral value.
                raise GitRefusal("unsafe_repo_config", "repository URL rewrite configuration is refused")
        return tuple(overrides)

    def _command(
        self,
        arguments: tuple[str, ...],
        *,
        network: bool = False,
        network_remote: str | None = None,
        diff: bool = False,
        identity: bool = False,
        overrides: tuple[str, ...] | None = None,
        env: dict[str, str] | None = None,
        sensitive_values: tuple[str, ...] = (),
    ) -> GitProcessResult:
        local_overrides = self._config_overrides() if overrides is None else overrides
        prefix = local_overrides
        if identity:
            prefix += (
                "-c", f"user.name={DEFAULT_USER_NAME}",
                "-c", f"user.email={DEFAULT_USER_EMAIL}",
            )
        suffix = ("--no-ext-diff", "--no-textconv") if diff else ()
        return self._checked(
            (*prefix, *arguments, *suffix),
            network=network,
            network_remote=network_remote,
            env=env,
            sensitive_values=sensitive_values,
        )

    def _has_in_progress_merge_or_rebase(self) -> bool:
        git_dir = Path(
            self._command(("rev-parse", "--absolute-git-dir")).stdout.strip()
        )
        return any(
            (git_dir / marker).exists()
            for marker in ("rebase-merge", "rebase-apply", "MERGE_HEAD")
        )

    def _current_head(self) -> str:
        return self._command(("rev-parse", "--verify", "HEAD")).stdout.strip()

    def _clean_worktree_at(self, head: str | None) -> bool:
        return (
            self._current_head() == head
            and not self._command(("status", "--porcelain", "--untracked-files=all")).stdout
        )

    def _interruption_receipt(self, kind: str, target: str):
        """Prepare recovery authority only before our own attested operation."""
        from mimir.access_control import ScopedPRGrants, pr_checkout_lease_attestation
        from .policy import InterruptedPROperation

        context = self._auth_context
        grants = getattr(context, "scoped_pr_grants", None)
        if (not isinstance(grants, ScopedPRGrants)
                or not pr_checkout_lease_attestation(context, self._scope, self._state.checkout_lease).ok
                or self._has_in_progress_merge_or_rebase()):
            return None
        lease = self._state.checkout_lease
        return InterruptedPROperation(
            self._scope.scope_id, (str(lease.path), lease.recovery_id), grants.nonce,
            self._scope.observed_head_sha.lower(), self._scope.observed_base_sha.lower(),
            self._scope.base_ref, target.lower(), self._expected_head, kind,
        )

    def _persist_interruption(self) -> None:
        """Persist conflict-path evidence; old turn receipts grant no authority."""
        receipt = self._state.interrupted_operation
        conflict = self._state.conflict_merge
        record = {
            **_metadata(self._state.checkout_lease),
            "interrupted_operation": asdict(receipt) if receipt is not None else None,
            "conflict_merge": {
                "original_head": conflict.original_head,
                "base": conflict.base,
                "pr_paths": sorted(conflict.pr_paths),
                "conflicted_paths": sorted(conflict.conflicted_paths),
                **({"pr_head_merge": True} if conflict.pr_head_merge else {}),
            } if conflict is not None else None,
        }
        try:
            _write_recovery_record(self._state.checkout_lease.path / _METADATA, record)
        except OSError as exc:
            raise GitRefusal(
                "interruption_record_failed", "Git interruption diagnostics could not be persisted",
            ) from exc

    def _assert_checkout_identity(self, *, allow_in_progress: bool = False) -> None:
        top = self._command(("rev-parse", "--show-toplevel")).stdout.strip()
        if Path(top).resolve(strict=False) != self._root:
            raise GitRefusal("cross_pr_checkout", "checkout identity no longer matches the scope")
        if self._retained:
            assert isinstance(self._scope, RetainedFactoryScope)
            branch = self._command(("symbolic-ref", "--quiet", "--short", "HEAD")).stdout.strip()
            if branch != self._scope.branch:
                raise GitRefusal("cross_pr_checkout", "checkout identity no longer matches the retained scope")
            return
        assert isinstance(self._scope, RepoPRActionScope)
        origin = self._command(("remote", "get-url", "origin")).stdout.strip()
        if origin != self._scope.canonical_origin:
            raise GitRefusal("cross_pr_checkout", "checkout identity no longer matches the PR scope")
        if allow_in_progress and self._has_in_progress_merge_or_rebase():
            return
        branch = self._command(("symbolic-ref", "--quiet", "--short", "HEAD")).stdout.strip()
        head = self._command(("rev-parse", "--verify", "HEAD")).stdout.strip().lower()
        if branch != self._scope.head_ref or head != self._expected_head:
            raise GitRefusal("cross_pr_checkout", "checkout identity no longer matches the PR scope")

    def _refresh_expected_head(self) -> None:
        self._expected_head = self._command(("rev-parse", "--verify", "HEAD")).stdout.strip().lower()
        if self._state is not None:
            self._state.record_git_head(self._scope.scope_id, self._expected_head)

    def _finish_recovery(
        self, recovery: InterruptedGitOperation | None,
    ) -> None:
        if recovery is None:
            return
        lease = self._state.checkout_lease
        branch = self._command(("symbolic-ref", "--quiet", "--short", "HEAD")).stdout.strip()
        if branch != self._scope.head_ref:
            raise GitRefusal("checkout_recovery_required", "abort did not restore the PR branch")
        # Check all ordinary identity/head invariants before lifting recovery.
        self._assert_checkout_identity()
        def runner(args: list[str]) -> GitProcessResult:
            return self._command(tuple(args[3:]))
        head, valid = _foreign_candidate_head(
            lease, self._scope, owner=self._scope.principal, runner=runner,
            moved_repair=lease.repair_publication_sha is not None,
        )
        if not valid or head != recovery.original_head:
            raise GitRefusal("checkout_recovery_required", "post-abort PR lease validation failed")
        object.__setattr__(lease, "interrupted_operation", None)

    def _record_local_head(
        self, previous: str, *, verified_base: str | None = None,
        rewrite: bool = False, merged_pr_head: str | None = None,
    ) -> None:
        """Persist the actual new commits and the live turn's integrity verdict."""
        if self._state is None or (self._expected_head == previous and verified_base is None):
            return
        from mimir.access_control import _turn_has_untrusted_active_ingest

        lease = self._state.checkout_lease
        metadata_path = lease.path / _METADATA
        try:
            raw = json.loads(metadata_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict) or any(raw.get(key) != getattr(lease, key) for key in (
                "scope_id", "canonical_repo", "pr_number", "head_sha", "base_sha",
            )):
                raise ValueError("lease metadata identity mismatch")
            lineage = _recorded_lineage(raw)
            # Older leases are resumable but their unrecorded commits cannot be
            # promoted into clean history by a later operation.
            if lineage is None:
                lineage = {}
            commits = self._command((
                "rev-list", "--max-count=501", self._expected_head, "--not", previous,
                *((verified_base or lease.base_sha,) if verified_base or lease.base_sha else ()),
                *((merged_pr_head,) if merged_pr_head else ()), "--",
            )).stdout.splitlines()
            if len(commits) > 500 or (
                not commits and self._expected_head != previous
                and self._expected_head != (verified_base or lease.base_sha)
            ):
                raise ValueError("local commit range is missing or oversized")
            clean = self._auth_context is not None and not _turn_has_untrusted_active_ingest(
                self._auth_context, None,
            )
            if rewrite and previous != self._scope.observed_head_sha.lower():
                prior = self._command((
                    "rev-list", "--max-count=501", previous, "--not",
                    self._scope.observed_head_sha, lease.base_sha, "--",
                )).stdout.splitlines()
                clean = clean and bool(prior) and len(prior) <= 500 and all(
                    lineage.get(commit) is True for commit in prior
                )
            for commit in commits:
                lineage[commit] = lineage.get(commit, True) and clean
            advanced = replace(
                lease, lineage=lineage, head_sha=self._expected_head,
                base_sha=verified_base or lease.base_sha,
                verified_base_sha=verified_base or lease.verified_base_sha,
            )
            staging = metadata_path.with_suffix(".tmp")
            try:
                staging.write_text(json.dumps(_metadata(advanced), sort_keys=True) + "\n", encoding="utf-8")
                os.replace(staging, metadata_path)
            finally:
                staging.unlink(missing_ok=True)
            object.__setattr__(lease, "lineage", lineage)
            object.__setattr__(lease, "head_sha", self._expected_head)
            if verified_base is not None:
                object.__setattr__(lease, "base_sha", verified_base)
                object.__setattr__(lease, "verified_base_sha", verified_base)
        except (OSError, ValueError, TypeError) as exc:
            raise GitRefusal("lineage_record_failed", "local commit lineage could not be recorded") from exc

    @staticmethod
    def _conflict_evidence(operation: ConflictResolutionEvidence) -> tuple[str, str, str, str]:
        values = (
            operation.base_property,
            operation.base_verification,
            operation.head_property,
            operation.head_verification,
        )
        if any(
            not isinstance(value, str)
            or not value.strip()
            or "\x00" in value
            or len(value.encode("utf-8")) > 2_048
            for value in values
        ):
            raise GitRefusal(
                "conflict_evidence_required",
                "committing a conflict resolution requires non-empty base/head properties "
                "and a verification for each",
            )
        return tuple(value.strip() for value in values)  # type: ignore[return-value]

    def _changed_paths(self, before: str, after: str) -> frozenset[str]:
        return frozenset(filter(None, self._command((
            "diff", "--name-only", "-z", "--no-ext-diff", "--no-textconv",
            "--no-renames", before, after, "--",
        )).stdout.split("\x00")))

    def _merge_commit_paths(self) -> frozenset[str]:
        """Derive implicit paths for the still-pending verified merge."""
        proof = self._state.conflict_merge if self._state is not None else None
        if not isinstance(proof, _ConflictMerge) or proof.original_head != self._expected_head:
            return frozenset()
        try:
            merge_head = self._command(("rev-parse", "--verify", "MERGE_HEAD")).stdout.strip()
        except GitRefusal as exc:
            if exc.code != "git_failed":
                raise
            return frozenset()
        if merge_head != proof.base:
            return frozenset()
        merge_base = self._command((
            "merge-base", proof.original_head, proof.base,
        )).stdout.strip()
        # These are Git-derived paths, not agent input: do not apply _MAX_PATHS.
        # Resolved or edited paths outside this base diff must be listed explicitly.
        return self._changed_paths(merge_base, proof.base)

    def _merge_evidence_message(self, operation: GitCommit) -> str:
        proof = self._state.conflict_merge
        if (
            not isinstance(proof, _ConflictMerge)
            or proof.original_head != self._expected_head
            or self._command(("rev-parse", "--verify", "MERGE_HEAD")).stdout.strip() != proof.base
        ):
            raise GitRefusal("conflict_evidence_required", "a typed conflicting base merge is required")
        entries = operation.conflict_evidence
        if (
            not isinstance(entries, tuple)
            or not 1 <= len(entries) <= _MAX_PATHS
            or any(not isinstance(entry, ConflictResolutionEvidence) for entry in entries)
            or len({entry.path for entry in entries}) != len(entries)
            or {entry.path for entry in entries} != proof.conflicted_paths
        ):
            raise GitRefusal(
                "conflict_evidence_required",
                "provide exactly one evidence entry for every conflicted path",
            )
        sections = [operation.message, "Conflict resolution evidence:"]
        for entry in entries:
            _validate_path(entry.path)
            base, base_check, head, head_check = self._conflict_evidence(entry)
            sections.append(
                f"Path: {json.dumps(entry.path)}\n"
                f"Base property: {base}\nBase verification: {base_check}\n"
                f"Head property: {head}\nHead verification: {head_check}"
            )
        message = "\n\n".join(sections)
        if len(message.encode("utf-8")) > _MAX_MESSAGE_BYTES:
            raise GitRefusal("invalid_message", "conflict evidence exceeds the commit message limit")
        return message

    def _stranded_work_message(self) -> str:
        if self._expected_head == self._scope.observed_head_sha.lower():
            return "the checkout lease was preserved for retry"
        return (
            f"local commit {self._expected_head} remains unpushed in preserved "
            f"checkout lease {self._root}"
        )

    def _push_remote(self) -> tuple[str, dict[str, str], tuple[str, ...]]:
        origin = self._scope.canonical_origin
        if origin.startswith("https://"):
            parsed = urlsplit(origin)
            try:
                port = parsed.port
            except ValueError:
                port = -1
            expected_repo_path = f"/{self._scope.canonical_repo}".casefold()
            repo_path_matches = (
                parsed.path.casefold() == expected_repo_path
                or parsed.path.endswith(".git")
                and parsed.path[:-4].casefold() == expected_repo_path
            )
            if (
                parsed.scheme != "https"
                or parsed.hostname != "github.com"
                or not repo_path_matches
                or parsed.username
                or parsed.password
                or port
                or parsed.query
                or parsed.fragment
            ):
                raise GitRefusal(
                    "push_auth_unavailable",
                    f"push credential is unavailable for the scoped origin; "
                    f"{self._stranded_work_message()}",
                )
            token = os.environ.get("GITHUB_TOKEN", "").strip()
            if not token:
                raise GitRefusal(
                    "push_auth_unavailable",
                    f"push credential is unavailable; {self._stranded_work_message()}",
                )
            from .forge import ForgeError, confirm_github_identity

            try:
                confirm_github_identity(self._scope.principal, token)
            except ForgeError as exc:
                raise GitRefusal(
                    "push_identity_unverified",
                    f"push identity could not be verified: {exc}; {self._stranded_work_message()}",
                ) from exc
            encoded = base64.b64encode(f"x-access-token:{token}".encode()).decode()
            authorization = f"Authorization: Basic {encoded}"
            return origin, {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"http.{origin}.extraheader",
                "GIT_CONFIG_VALUE_0": authorization,
            }, (authorization, encoded, token)
        if origin.startswith("http://"):
            raise GitRefusal(
                "push_auth_unavailable",
                f"authenticated pushes require HTTPS; {self._stranded_work_message()}",
            )
        return origin, {}, ()

    def _unmerged_paths(self) -> set[str]:
        output = self._command(("ls-files", "--unmerged", "-z")).stdout
        paths: set[str] = set()
        for record in output.split("\x00"):
            if record:
                _metadata, separator, path = record.partition("\t")
                if not separator:
                    raise GitRefusal("invalid_git_output", "malformed unmerged index output")
                paths.add(path)
        return paths

    def is_tracked_file(self, path: Path) -> bool:
        """Return whether ``path`` is an index entry in this exact active lease."""
        root = self._validate_lease()
        if root != self._root:
            raise GitRefusal("cross_pr_checkout", "checkout lease changed during Git access")
        try:
            if not path.is_absolute() or path.is_symlink():
                return False
            path.relative_to(root)
            resolved = path.resolve(strict=True)
            relative = resolved.relative_to(root).as_posix()
        except (OSError, RuntimeError, ValueError):
            return False
        if not resolved.is_file():
            return False

        self._assert_checkout_identity()
        pathspec = _validate_path(relative)
        overrides = self._config_overrides()
        result = self._raw((
            *overrides, "ls-files", "--cached", "--error-unmatch", "-z", "--", pathspec,
        ))
        if result.timed_out:
            raise GitRefusal("timeout", "Git tracked-file inspection exceeded its time limit")
        if result.output_limited:
            raise GitRefusal("output_limit", "Git tracked-file inspection exceeded its output limit")
        if result.returncode == 1 and not result.stdout:
            return False
        if result.returncode != 0:
            raise GitRefusal("git_failed", "Git tracked-file inspection failed")
        return result.stdout == f"{relative}\x00"

    def validated_checkout_root(self) -> Path:
        """Revalidate the lease and Git identity immediately before non-Git use."""
        if self._state is not None:
            _refuse_recovery(self._state.checkout_lease)
        root = self._validate_lease()
        if root != self._root:
            raise GitRefusal("cross_pr_checkout", "checkout lease changed during access")
        self._assert_checkout_identity()
        return root

    def _stage(self, paths: tuple[str, ...]) -> None:
        unmerged = self._unmerged_paths()
        if unmerged and not set(paths).issubset(unmerged):
            raise GitRefusal(
                "unproven_conflict_path",
                "while conflicts exist, every staged path must be proven by the unmerged index; "
                f"extra path(s): {_out_of_scope_paths_message(set(paths) - unmerged)}; "
                "unstage other edits and commit the merge with only the resolved paths, "
                "then commit other edits separately",
            )
        pathspecs = tuple(_validate_path(path) for path in paths)
        staged_deletions = set(filter(None, self._command((
            "diff", "--cached", "--name-only", "-z", "--no-ext-diff", "--no-textconv",
            "--no-renames", "--diff-filter=D", "--", *pathspecs,
        )).stdout.split("\x00")))
        # Git add refuses a path absent from both the index and working tree.
        # Only a proven staged deletion may be skipped; unknown paths must still
        # fail, and recreated files (including dangling symlinks) must be added.
        pending = tuple(
            pathspec for path, pathspec in zip(paths, pathspecs)
            if not (
                PurePosixPath(path).as_posix() in staged_deletions
                and not os.path.lexists(self._root / path)
            )
        )
        if pending:
            self._command(("add", "--", *pending))

    def _delete_path_refusal(self, path: str) -> str | None:
        """Preflight one literal index leaf without following a symlink target."""
        try:
            _validate_path(path)
        except GitRefusal:
            return "must be a literal checkout-relative path without traversal"
        parts = path.split("/")
        if any(part in {"", ".", ".."} for part in parts) or any(
            token in path for token in "*?[]"
        ):
            return "globs and noncanonical paths are forbidden"
        if any(part.lower() == ".git" for part in parts):
            return ".git paths are forbidden"
        # Never follow parent links, even when they point back into the lease.
        parent = self._root
        for part in parts[:-1]:
            parent = parent / part
            if parent.is_symlink() or not parent.is_dir():
                return "parent must be a checkout directory, not a symlink"
        entry = self._command((
            "ls-files", "--stage", "-z", "--", _validate_path(path),
        )).stdout
        if not entry:
            return "not a tracked file (untracked and ignored files are forbidden)"
        match = re.fullmatch(r"(100644|100755|120000) [0-9a-f]{40} 0\t([^\x00]+)\x00", entry)
        if match is None or match.group(2) != path:
            return "must be a tracked regular file or symlink, not a directory, submodule or conflict"
        try:
            mode = (self._root / path).lstat().st_mode
        except OSError:
            return "working-tree file is unavailable"
        if not (stat.S_ISREG(mode) or stat.S_ISLNK(mode)):
            return "working-tree path must be a regular file or symlink"
        return None

    def _delete_paths(self, paths: tuple[str, ...]) -> GitDeleteResult:
        if not isinstance(paths, tuple) or not paths or len(paths) > _MAX_DELETE_PATHS:
            raise GitRefusal("invalid_paths", "delete requires between 1 and 50 explicit paths")
        if any(not isinstance(path, str) for path in paths) or len(set(paths)) != len(paths):
            raise GitRefusal("invalid_paths", "delete paths must be unique strings")
        refusals = []
        for path in paths:
            reason = self._delete_path_refusal(path)
            if reason is not None:
                refusals.append(f"{path!r}: {reason}")
        # No mutation before every requested path passes. One Git rm also holds
        # the index lock for the complete batch; never remove paths in a loop.
        if refusals:
            raise GitRefusal("invalid_delete_paths", "; ".join(refusals))
        pathspecs = tuple(_validate_path(path) for path in paths)
        _refresh_lease_index(self)
        self._command(("rm", "--dry-run", "-f", "--", *pathspecs))
        result = self._command(("rm", "-f", "--", *pathspecs))
        status = self._command(("status", "--porcelain=v2", "-z", "--untracked-files=all"))
        return GitDeleteResult(True, "ok", result.stdout, result.stderr, paths, status.stdout)

    def _ci_remediation_authorizations(self) -> dict[str, dict[str, Any]] | None:
        """Read authority only from forge comments and existing author attestation."""
        from .forge import _author_verdict, _client, _handoff_login, _live_pr_head, _pr_timestamp
        from mimir.event_logger import log_event_sync
        from mimir.github_identity import confirm_github_identity, own_conflict_pr_author

        if self._auth_context is None:
            return None
        scope = self._scope
        try:
            acting_login = None if scope.pinned_review else confirm_github_identity(
                os.environ.get("MIMIR_GITHUB_SELF_LOGIN", ""),
            )
            client = _client(scope)
            if _live_pr_head(client, scope) != scope.observed_head_sha:
                return None
            comments = (client.list_comments(scope, require_complete=True) if scope.pinned_review
                        else client.list_comments(scope))
            accepted = []
            for comment in comments:
                marker = _remediation_scope_marker(comment.body, scope.observed_head_sha)
                if marker is None:
                    continue
                # Collaborator attestation does not make the agent an operator.
                if acting_login is None:
                    acting_login = confirm_github_identity(os.environ.get("MIMIR_GITHUB_SELF_LOGIN", ""))
                if scope.pinned_review and not _handoff_login(comment.author):
                    return None
                if own_conflict_pr_author(comment.author, acting_login):
                    continue
                # Do not accept vouched-for text or a payload's trust claim.
                trusted = _author_verdict(self._auth_context, scope, comment.author, client, live=scope.pinned_review)
                if scope.pinned_review and trusted is None:
                    return None
                if trusted is not True:
                    continue
                accepted.append((comment, marker))
            # A head change during comment/trust reads invalidates every marker.
            if _live_pr_head(client, scope) != scope.observed_head_sha:
                return None
            authorized = {}
            for comment, marker in accepted:
                identity = {"author": comment.author, "comment_id": comment.id, "head": marker["head"]}
                if scope.pinned_review:
                    created, updated = _pr_timestamp(comment.created_at), _pr_timestamp(comment.updated_at)
                    if created is None or updated is None or updated < created:
                        return None
                    identity["version_digest"] = hashlib.sha256(json.dumps(
                        (comment.id, comment.author, comment.updated_at, comment.body),
                    ).encode()).hexdigest()
                log_event_sync(
                    "repo_ci_remediation_scope_authorized",
                    repository=scope.canonical_repo, pull_request=scope.pr_number,
                    authorized_by=identity, paths=marker["paths"], reason=marker["reason"],
                )
                for path in marker["paths"]:
                    authorized[path] = identity
            return authorized
        except Exception:  # Forge/trust/logging unavailability must never widen scope.
            return None

    def _fetch_base_commit(
        self, bound: str, *, env: dict[str, str] | None = None, sensitive_values: tuple[str, ...] = (),
    ) -> None:
        self._command((
            "fetch", "--no-tags", "--no-recurse-submodules",
            self._scope.canonical_origin, bound,
        ), network=True, env=env, sensitive_values=sensitive_values)
        fetched = self._command((
            "rev-parse", "--verify", "FETCH_HEAD^{commit}",
        )).stdout.strip().lower()
        if fetched != bound:
            raise GitRefusal(
                "unverified_base",
                f"expected bound base {bound}; fetched {fetched}; "
                "operator action required: repair Git transport/repository integrity",
            )

    def _fetch_bound_base(self) -> str:
        """Fetch immutable authority for an exact-bound rebase."""
        bound = self._scope.observed_base_sha.lower()
        self._fetch_base_commit(bound)
        self._command((
            "fetch", "--no-tags", "--no-recurse-submodules",
            self._scope.canonical_origin, f"refs/heads/{self._scope.base_ref}",
        ), network=True)
        current = self._command((
            "rev-parse", "--verify", "FETCH_HEAD^{commit}",
        )).stdout.strip().lower()
        if current != bound:
            raise GitRefusal(
                BASE_ADVANCED_SINCE_EVENT,
                f"declared base changed since event: bound base {bound}; current base {current}; "
                "retry on the next ordinary reminder/heartbeat or fresh event bound to the current base",
            )
        # Never return FETCH_HEAD or a mutable remote-tracking ref.
        return bound

    def _base_is_ancestor(self, older: str, newer: str) -> bool:
        ancestry = self._raw(("merge-base", "--is-ancestor", older, newer))
        if ancestry.timed_out or ancestry.output_limited or ancestry.returncode not in (0, 1):
            raise GitRefusal("unverified_base", f"could not verify base ancestry: {older} -> {newer}")
        return ancestry.returncode == 0

    def _fetch_merge_base(
        self, *, env: dict[str, str] | None = None, sensitive_values: tuple[str, ...] = (),
    ) -> str:
        """Resolve the exact canonical ref and verify immutable objects before merging."""
        bound = self._scope.observed_base_sha.lower()
        previous = self._state.verified_merge_base or bound
        origin = self._scope.canonical_origin
        ref = f"refs/heads/{self._scope.base_ref}"
        try:
            self._fetch_base_commit(bound, env=env, sensitive_values=sensitive_values)
            tip = self._command(
                ("ls-remote", "--refs", origin, ref), network=True, env=env, sensitive_values=sensitive_values,
            ).stdout
            current, _, advertised_ref = tip.rstrip("\n").partition("\t")
            if not _SHA_RE.fullmatch(current) or advertised_ref != ref:
                raise GitRefusal("unverified_base", f"canonical origin did not advertise an exact tip for {ref}")
            current = current.lower()
            if current != bound:
                self._fetch_base_commit(current, env=env, sensitive_values=sensitive_values)
            if current != previous and not self._base_is_ancestor(previous, current):
                raise GitRefusal(
                    "base_history_rewritten",
                    f"declared base history was rewritten: bound base {previous}; current base {current}",
                )
        except GitRefusal as exc:
            if exc.code in {"unverified_base", "base_history_rewritten"}:
                raise
            raise GitRefusal("unverified_base", f"could not verify {ref} from canonical origin: {exc}") from exc
        object.__setattr__(self._state, "verified_merge_base", current)
        return current

    def _record_base_merge_limit(self, current: str) -> None:
        from mimir._context import get_current_turn

        scope = self._scope
        lease = self._state.checkout_lease
        if lease.head_sha == self._expected_head != scope.observed_head_sha and (
            lease.explicit_restore_head != self._expected_head
        ):
            # Keep even a mechanical merge eligible for the normal recovery
            # path. The new turn still has to attest the checkout and lineage.
            retained = replace(lease, explicit_restore_head=self._expected_head)
            try:
                _write_recovery_record(lease.path / _METADATA, _resume_merge_metadata(retained))
            except OSError as exc:
                raise GitRefusal(
                    "candidate_retention_failed", "could not retain the unpublished merge candidate",
                ) from exc
            object.__setattr__(lease, "explicit_restore_head", retained.explicit_restore_head)
        log.warning(
            "Base re-merge limit reached for %s#%s at %s; %s",
            scope.canonical_repo, scope.pr_number, current, self._stranded_work_message(),
        )
        turn = get_current_turn()
        if (turn is None or turn.trigger not in {"poller", "repo_test_complete"}
                or turn.channel_id != "poller:github-activity"):
            return
        # The framework includes these server-side records in the terminal
        # outcome even if the turn posted a comment and was charged.
        refusal = {
            "tool": "repo_merge",
            "boundary": "repo_merge_base_binding",
            "reason": BASE_ADVANCED_SINCE_EVENT,
            "repo": scope.canonical_repo,
            "number": str(scope.pr_number),
            "head_sha": scope.observed_head_sha,
            "base_ref": scope.base_ref,
            "base_sha": scope.observed_base_sha.lower(),
            "author": scope.pull_request_author or scope.principal,
        }
        if refusal in turn.hard_boundary_denials:
            return
        turn.hard_boundary_denials.append(refusal)
        if turn.trigger == "repo_test_complete":
            # Completion turns have no poller item in their terminal outcome.
            # The cap has already made this repair ineligible to publish.
            from mimir.event_logger import log_event_sync

            ifc = getattr(self._auth_context, "ifc_state", None)
            item = {
                "repo": refusal["repo"], "number": scope.pr_number, "head_sha": refusal["head_sha"],
                "base_ref": refusal["base_ref"], "base_sha": refusal["base_sha"], "author": refusal["author"],
            }
            trust = getattr(ifc, "pr_checkout_author_trust", {}).get(scope.scope_id)
            if type(trust) is bool:
                item["pr_author_is_trusted"] = trust
            log_event_sync(
                BASE_MERGE_LIMIT_EVENT, turn_id=turn.turn_id, channel_id=turn.channel_id,
                items=[item], hard_refusals=[refusal], current_base=current,
            )

    def _merge_verified_target(
        self, target: str, *, pr_paths: frozenset[str] = frozenset(), pr_head_merge: bool = False,
    ) -> GitProcessResult:
        previous = self._expected_head
        _refresh_lease_index(self)
        receipt = self._interruption_receipt("merge", target)
        try:
            return self._command(("merge", "--no-ff", "--no-edit", "--", target), identity=True)
        except GitRefusal as exc:
            if receipt is not None and self._has_in_progress_merge_or_rebase():
                object.__setattr__(self._state, "interrupted_operation", receipt)
            unmerged = self._unmerged_paths() if exc.code == "git_failed" else ()
            if unmerged:
                if self._command(("rev-parse", "--verify", "MERGE_HEAD")).stdout.strip() != target:
                    raise GitRefusal(
                        "unverified_pr_head" if pr_head_merge else "unverified_base",
                        "conflict target differs from the verified PR head" if pr_head_merge
                        else "conflict target differs from the verified base",
                    ) from exc
                object.__setattr__(self._state, "conflict_merge", _ConflictMerge(
                    previous, target, pr_paths, frozenset(unmerged), pr_head_merge=pr_head_merge,
                ))
            if self._state.interrupted_operation is not None or unmerged:
                self._persist_interruption()
            if not unmerged:
                raise
            paths = ", ".join(repr(path) for path in sorted(unmerged))
            raise GitRefusal(
                "merge_conflict",
                f"merge conflict in unmerged path(s): {paths}; inspect with repo_unmerged, "
                "resolve and commit in this turn, or use repo_merge_abort if resolution "
                "is unsafe. "
                + ("After committing the PR-head resolution, call repo_merge again to update the base. "
                   if pr_head_merge else "")
                + ("Run the configured full suite for the base conflict resolution. "
                   if not pr_head_merge and self._scope.event_type == "pr_mergeability_conflicting" else "")
                + f"{_REMERGE_TEST_GUIDANCE} Git output: {exc}",
            ) from exc

    def _merge_repair_pr_head(self) -> GitProcessResult | None:
        lease = self._state.checkout_lease
        head = self._scope.observed_head_sha.lower()
        if lease.repair_publication_sha is None or self._base_is_ancestor(head, self._expected_head):
            return None
        from mimir.access_control import pr_checkout_lease_attestation

        verdict = pr_checkout_lease_attestation(self._auth_context, self._scope, lease)
        if not verdict.ok:
            raise GitRefusal("unverified_pr_head", f"retained repair attestation failed: {verdict.reason}")
        if self._has_in_progress_merge_or_rebase():
            raise GitRefusal("merge_in_progress", "finish the in-progress operation before merging the PR head")
        previous = self._expected_head
        result = self._merge_verified_target(head, pr_head_merge=True)
        self._refresh_expected_head()
        self._record_local_head(previous, merged_pr_head=head)
        return result

    def _merge_verified_base(self, base: str, *, for_publish: bool = False) -> GitProcessResult:
        if self._has_in_progress_merge_or_rebase():
            raise GitRefusal("merge_in_progress", "finish the in-progress operation before merging the base")
        previous = self._expected_head
        contains_base = self._base_is_ancestor(base, previous)
        advanced = base != self._scope.observed_base_sha.lower()
        if advanced and not contains_base:
            if self._state.base_merge_advances >= _MAX_BASE_MERGE_ADVANCES:
                self._record_base_merge_limit(base)
                raise GitRefusal(
                    "base_merge_limit_reached",
                    f"base moved to {base} after {_MAX_BASE_MERGE_ADVANCES} advance attempts; "
                    f"{self._stranded_work_message()}; resume on the next eligible turn",
                )
            object.__setattr__(self._state, "base_merge_advances", self._state.base_merge_advances + 1)
        conflict_resolution = self._scope.event_type == "pr_mergeability_conflicting"
        prior_proof = self._state.conflict_merge
        untested_conflict = (
            isinstance(prior_proof, _ConflictMerge) and prior_proof.full_test_required
            and self._state.full_tested_head != previous
        )
        pr_paths = frozenset()
        if conflict_resolution:
            merge_base = self._command((
                "merge-base", self._scope.observed_head_sha, base,
            )).stdout.strip()
            pr_paths = self._changed_paths(merge_base, self._scope.observed_head_sha)
        if not contains_base and (advanced or for_publish):
            object.__setattr__(self._state, "remerge_needs_test", True)
        result = self._merge_verified_target(base, pr_paths=pr_paths)

        if not contains_base:
            self._refresh_expected_head()
        self._record_local_head(previous, verified_base=base)
        # A recovered or rebased candidate may contain base but not the scoped
        # published head. Incorporate it to keep the new merge publishable.
        previous = self._expected_head
        missing_published_head = not self._base_is_ancestor(self._scope.observed_head_sha, previous)
        if missing_published_head:
            publication_merge = self._command(
                ("merge", "--no-edit", "--", self._scope.observed_head_sha), identity=True,
            )
            self._refresh_expected_head()
            self._record_local_head(previous)
            result = GitProcessResult(
                0, result.stdout + publication_merge.stdout, result.stderr + publication_merge.stderr,
            )
        if conflict_resolution and (not contains_base or missing_published_head or prior_proof is None):
            object.__setattr__(self._state, "conflict_merge", _ConflictMerge(
                self._scope.observed_head_sha, base, pr_paths, frozenset(),
                full_test_required=untested_conflict or not (advanced or for_publish),
            ))
            self._state.record_conflict_evidence(self._scope.scope_id, self._expected_head)
        return result

    def execute(self, operation: GitOperation, *, remediation_ci=None) -> GitOperationResult:
        """Authorize one typed operation and execute only server-built argv."""
        recovery = self._state.checkout_lease.interrupted_operation if self._state is not None else None
        if recovery is not None:
            completing_merge = recovery.kind == "merge" and isinstance(operation, GitCommit)
            if not completing_merge and not isinstance(operation, (GitStatus, GitUnmerged, GitRebaseAbort, GitMergeAbort)):
                _refuse_recovery(self._state.checkout_lease)
            try:
                recovery_checkout_state(self._state.checkout_lease, self._scope)
            except (OSError, RuntimeError, ValueError) as exc:
                raise GitRefusal("checkout_recovery_required", str(exc), execution_started=False) from exc
        if self._retained and not isinstance(
            operation, (GitStatus, GitDiff, GitStage, GitCommit),
        ):
            raise GitRefusal(
                "scope_action_denied",
                "retained factory scope does not grant this repository operation",
                execution_started=False,
            )
        self._root = self._validate_lease()
        self._assert_checkout_identity(allow_in_progress=isinstance(
            operation,
            (
                GitStatus, GitDiff, GitUnmerged,
                GitStage, GitMergeAbort, GitRebase, GitRebaseAbort, GitRevertAbort,
            ),
        ))

        if isinstance(operation, GitFetch):
            self._require("repo_fetch", RepoPRAction.CHECKOUT)
            lease = self._state.checkout_lease
            for ref, expected, identity in (
                (self._scope.checkout_ref or self._scope.destination_ref,
                 self._scope.observed_head_sha, "head"),
                (f"refs/heads/{self._scope.base_ref}", lease.base_sha, "base"),
            ):
                self._command((
                    "fetch", "--no-tags", "--no-recurse-submodules",
                    self._scope.canonical_origin, ref,
                ), network=True)
                actual = self._command(("rev-parse", "--verify", "FETCH_HEAD^{commit}")).stdout.strip()
                if actual.lower() != expected.lower():
                    if identity == "head":
                        if self._scope.pinned_review:
                            invalidate_pinned_review(self._auth_context, self._scope)
                            self._state.refuse_pinned_checkout()
                        raise GitRefusal(
                            "stale_scope",
                            f"PR head advanced: scoped head {expected.lower()} is stale; "
                            f"fetched head is {actual.lower()}",
                        )
                    ancestry = self._raw((
                        "merge-base", "--is-ancestor", expected.lower(), actual.lower(),
                    ))
                    if ancestry.returncode == 0:
                        raise GitRefusal(
                            "base_advanced",
                            f"PR base advanced during remediation: checked-out base "
                            f"{expected.lower()} is stale; fetched base is {actual.lower()}; "
                            "restart checkout before rebasing",
                        )
                    raise GitRefusal(
                        "base_history_rewritten",
                        f"PR base history was rewritten during remediation: checked-out base "
                        f"{expected.lower()} is stale; fetched base is {actual.lower()}",
                    )
            return GitOperationResult(True, "ok")

        if isinstance(operation, GitStatus):
            self._require("repo_status", RepoPRAction.INSPECT)
            untracked = "all" if operation.include_untracked else "no"
            result = self._command(("status", "--porcelain=v2", "-z", f"--untracked-files={untracked}"))
        elif isinstance(operation, GitDiff):
            self._require("repo_diff", RepoPRAction.INSPECT)
            paths = _validated_paths(operation.paths, required=False)
            if operation.mode not in {"working", "staged", "base"}:
                raise GitRefusal("invalid_shape", "unsupported diff mode")
            if operation.failing_test is not None:
                if operation.mode != "base" or self._retained:
                    raise GitRefusal("invalid_shape", "CI failure classification requires a PR base diff")
                if self._scope.pinned_review:
                    object.__setattr__(self._state, "ci_remediation_limit", None)
                    object.__setattr__(self._state, "ci_unrelated_probe", None)
                evidence = _validated_paths(
                    (operation.failing_test, *operation.imported_modules, *operation.inputs),
                    required=True,
                )
                # Use the published immutable PR diff, not local drafts, an
                # optional path filter, or commits produced during remediation.
                changed = set(self._checked((
                    "diff", "--name-only", "-z", "--no-renames",
                    f"{self._scope.observed_base_sha}...{self._scope.observed_head_sha}", "--",
                )).stdout.rstrip("\0").split("\0"))
                matched = set(evidence).intersection(changed)
                binding = self._state.dispatch_binding if self._state is not None else None
                pinned_ci = self._scope.pinned_review and binding and binding.event_type == "pr_ci_failure"
                marker_proof = self._ci_remediation_authorizations() if pinned_ci or not matched else {}
                authorized = (marker_proof or {}) if not matched else {}
                # For out-of-diff repairs, paths are exact requested edit targets;
                # without paths only the failing test itself is being authorized.
                targets = set(paths or (operation.failing_test,))
                allowed_by_operator = targets.issubset(authorized)
                authorized_by = []
                if allowed_by_operator:
                    for path in sorted(targets):
                        if authorized[path] not in authorized_by:
                            authorized_by.append(authorized[path])
                    if self._scope.pinned_review and len(authorized_by) != 1:
                        allowed_by_operator = False
                        authorized_by = []
                authorized_matches = targets if allowed_by_operator else set()
                related = bool(matched) or allowed_by_operator
                inconclusive = False
                if pinned_ci:
                    from .forge import (
                        ForgeError, _client, _remediation_proof, pr_trust_verdict, remediation_ci_failures, remediation_ci_job,
                    )
                    from .worklink.compute import PRRemediationCILimit, PRRemediationCIOverride

                    override = None
                    if allowed_by_operator:
                        marker = authorized_by[0]
                        override = PRRemediationCIOverride(
                            int(marker["comment_id"]), marker["author"], marker["version_digest"],
                        )
                    try:
                        observed = remediation_ci
                        if observed is None:
                            proof = _remediation_proof(binding.source_proof, "the original CI generation was not verified")
                            client = _client(self._scope)
                            if pr_trust_verdict(self._auth_context, self._scope, client) is not True:
                                raise ForgeError("current PR trust could not be verified")
                            observed = client.remediation_ci_evidence(
                                self._scope, expected_proof=proof, expected_jobs=binding.ci_jobs,
                                capture_logs=override is None,
                            )
                            if pr_trust_verdict(self._auth_context, self._scope, client) is not True:
                                raise ForgeError("current PR trust could not be verified")
                    except ForgeError:
                        observed = None
                    jobs = observed.jobs if observed is not None else ()
                    selected = None
                    imported_modules, inputs = (), ()
                    if override is None:
                        matched = set()
                        for job, failure in remediation_ci_failures(
                            jobs, operation.failing_test, operation.imported_modules, operation.inputs,
                        ):
                            imported_modules, inputs = failure.imported_modules, failure.inputs
                            matched = changed.intersection((failure.test_path, *imported_modules, *inputs))
                            selected = job, failure.version
                            if matched:
                                break
                    try:
                        limit = PRRemediationCILimit(
                            self._scope.scope_id, self._scope.observed_head_sha, self._scope.observed_base_sha,
                            operation.failing_test, imported_modules, inputs,
                            tuple(sorted(matched | authorized_matches)), tuple(sorted(targets)) if override else (),
                            override,
                        )
                    except (TypeError, ValueError) as exc:
                        raise GitRefusal("invalid_shape", "CI decision exceeds the accepted evidence or path limits") from exc
                    if override is not None:
                        selected = remediation_ci_job(jobs, limit)
                    # A verified intersection proves relevance. An unrelated
                    # verdict must also rule out intersections in sibling jobs.
                    inconclusive = marker_proof is None or selected is None or (override is None and not matched and (
                        not observed.all_jobs_sampled or any(
                            item.availability != "available" or len(item.failure_diagnostics) != 1
                            or not item.failure_diagnostics[0].supporting_paths_complete for item in jobs
                        ) or any(
                            changed.intersection((failure.test_path, *failure.imported_modules, *failure.inputs))
                            for item in jobs for failure in item.failure_diagnostics
                        )
                    ))
                    related = bool(matched or allowed_by_operator) and not inconclusive
                    if related and selected is not None:
                        job, diagnostic = selected
                        object.__setattr__(self._state, "ci_remediation_limit",
                                           replace(limit, failure_job=job, failure_diagnostic=diagnostic))
                    elif not inconclusive:
                        object.__setattr__(self._state, "ci_unrelated_probe", (
                            operation.failing_test, tuple(operation.imported_modules), tuple(operation.inputs), paths,
                        ))
                decision = {
                    "action": "remediate" if related else "report",
                    "edit_allowed": related,
                    "matched_paths": [] if inconclusive else sorted(matched | authorized_matches),
                    "authorized_by": [
                        {k: v for k, v in authority.items() if k != "version_digest"}
                        for authority in authorized_by
                    ] if not inconclusive else [],
                    "guidance": (
                        (
                            ("Request Worklink remediation only for the exact authorized matched_paths."
                             if self._scope.pinned_review else
                             "Remediate only the exact authorized matched_paths, verify, and push with a lease.")
                            if allowed_by_operator else
                            ("Request Worklink remediation for the related failure."
                             if self._scope.pinned_review else
                             "Remediate the related failure, verify, and push with a lease.")
                        )
                        if related else
                        ("CI evidence is insufficient to verify relevance on this head. Report the limitation; "
                         "leave the PR unchanged."
                         if inconclusive else
                         "Report the unrelated failure with pr_comment or operator escalation; leave the PR unchanged.")
                    ),
                }
                return GitOperationResult(
                    True, ("ci_failure_related" if related else
                           "ci_failure_inconclusive" if inconclusive else "ci_failure_unrelated"),
                    json.dumps(decision, sort_keys=True),
                )
            revisions: tuple[str, ...] = ()
            if operation.mode == "staged":
                revisions = ("--cached",)
            elif operation.mode == "base":
                if self._retained:
                    raise GitRefusal(
                        "invalid_shape",
                        "base diff is unavailable for a retained factory scope",
                        execution_started=False,
                    )
                assert self._state is not None
                revisions = (f"{self._state.checkout_lease.base_sha}...HEAD",)
            pathspecs = tuple(_validate_path(path) for path in paths)
            separator = ("--", *pathspecs) if pathspecs else ()
            result = self._command((
                "diff", "--no-color", "--no-ext-diff", "--no-textconv",
                *revisions, *separator,
            ))
        elif isinstance(operation, GitUnmerged):
            self._require("repo_unmerged", RepoPRAction.INSPECT)
            result = self._command(("ls-files", "--unmerged", "-z"))
        elif isinstance(operation, GitStage):
            self._require("repo_stage", RepoPRAction.WRITE)
            paths = _validated_paths(operation.paths, required=True)
            self._stage(paths)
            result = GitProcessResult(0)
        elif isinstance(operation, GitDeletePaths):
            self._require("repo_delete_paths", RepoPRAction.COMMIT)
            return self._delete_paths(operation.paths)
        elif isinstance(operation, GitCommit):
            self._require("repo_commit", RepoPRAction.WRITE, RepoPRAction.COMMIT)
            paths = _validated_paths(operation.paths, required=True)
            if (
                not isinstance(operation.message, str)
                or not operation.message.strip()
                or "\x00" in operation.message
                or len(operation.message.encode("utf-8")) > _MAX_MESSAGE_BYTES
            ):
                raise GitRefusal("invalid_message", "commit message is empty or exceeds the server limit")
            proof = self._state.conflict_merge if self._state is not None else None
            receipt = self._state.interrupted_operation if self._state is not None else None
            merge_target = (
                recovery.target if recovery is not None and recovery.kind == "merge"
                else receipt.target if receipt is not None and receipt.kind == "merge" else None
            )
            pr_head_merge = recovery.pr_head_merge if recovery is not None else (
                merge_target is not None
                and self._state.checkout_lease.repair_publication_sha is not None
                and merge_target == self._scope.observed_head_sha.lower()
            )
            if isinstance(proof, _ConflictMerge) and proof.pr_head_merge and (
                not pr_head_merge or merge_target != proof.base
            ):
                raise GitRefusal("unverified_pr_head", "missing matching PR head merge authority")
            if merge_target is not None and (
                self._command(("rev-parse", "--verify", "MERGE_HEAD")).stdout.strip() != merge_target
            ):
                raise GitRefusal(
                    "unverified_pr_head" if pr_head_merge else "unverified_base",
                    "merge target differs from the verified PR head" if pr_head_merge
                    else "merge target differs from the verified base",
                )
            base_conflict = (
                not self._retained and self._scope.event_type == "pr_mergeability_conflicting"
                and not pr_head_merge
            )
            message = self._merge_evidence_message(operation) if base_conflict else operation.message
            allowed_paths = set(paths) | self._merge_commit_paths()
            staged_before = set(filter(None, self._command((
                "diff", "--cached", "--name-only", "-z", "--no-ext-diff", "--no-textconv",
                "--no-renames",
            )).stdout.split("\x00")))
            if not staged_before.issubset(allowed_paths):
                raise GitRefusal(
                    "dirty_out_of_scope",
                    "the index contains paths outside this commit: "
                    f"{_out_of_scope_paths_message(staged_before - allowed_paths)}; "
                    "include them in `paths`, or unstage them",
                )
            self._stage(paths)
            staged_after = set(filter(None, self._command((
                "diff", "--cached", "--name-only", "-z", "--no-ext-diff", "--no-textconv",
                "--no-renames",
            )).stdout.split("\x00")))
            if (
                (not staged_after and not base_conflict and merge_target is None)
                or not staged_after.issubset(allowed_paths)
            ):
                raise GitRefusal(
                    "dirty_out_of_scope",
                    "staged paths do not match the explicit commit scope: "
                    f"{_out_of_scope_paths_message(staged_after - allowed_paths)}; "
                    "include them in `paths`, or unstage them",
                )
            previous = self._expected_head
            result = self._command(("commit", "-m", message), identity=True)
            self._refresh_expected_head()
            if pr_head_merge:
                self._record_local_head(previous, merged_pr_head=merge_target)
                object.__setattr__(self._state, "conflict_merge", None)
            else:
                self._record_local_head(previous, verified_base=merge_target)
                if base_conflict:
                    self._state.record_conflict_evidence(self._scope.scope_id, self._expected_head)
            if self._state is not None:
                object.__setattr__(self._state, "interrupted_operation", None)
                if recovery is not None:
                    object.__setattr__(self._state.checkout_lease, "interrupted_operation", None)
                    self._persist_interruption()
        elif isinstance(operation, GitMerge):
            self._require("repo_merge", RepoPRAction.WRITE, RepoPRAction.COMMIT)
            pr_merge = self._merge_repair_pr_head()
            result = self._merge_verified_base(self._fetch_merge_base())
            if pr_merge is not None:
                result = GitProcessResult(
                    0, pr_merge.stdout + result.stdout, pr_merge.stderr + result.stderr,
                )
        elif isinstance(operation, GitMergeAbort):
            self._require("repo_merge_abort", RepoPRAction.WRITE)
            _refresh_lease_index(self)
            result = self._command(("merge", "--abort"))
            self._finish_recovery(recovery)
            object.__setattr__(self._state, "interrupted_operation", None)
            object.__setattr__(self._state, "conflict_merge", None)
            self._persist_interruption()
        elif isinstance(operation, GitRebase):
            self._require("repo_rebase", RepoPRAction.WRITE, RepoPRAction.COMMIT)
            object.__setattr__(self._state, "_scoped_rebase", None)
            previous = self._expected_head
            if not _history_rewrite_push_permitted(self._scope):
                raise GitRefusal(
                    "rebase_in_lease_refused",
                    "rebase inside a PR checkout lease is refused because this scope "
                    "cannot publish rewritten history; use repo_merge to merge the base "
                    "and scoped published PR head, resolve any conflicts, then repo_push",
                )
            if self._has_in_progress_merge_or_rebase():
                raise GitRefusal("rebase_continue_refused", "abort the interrupted rebase; continuation is not supported")
            # These maintenance families consume a live base at issuance/turn
            # start. Verify it again before rewriting; a race retries with the
            # next ordinary event, never by silently re-pinning an active lease.
            if f"refs/heads/{self._scope.base_ref}" not in _PROTECTED_BRANCH_REFS:
                raise GitRefusal("unverified_base", "rebase requires a protected base")
            if self._scope.event_type in {
                "heartbeat_pr_maintenance", "pr_changes_requested_stale",
            }:
                verified_base = self._fetch_bound_base()
            else:
                self._command((
                    "fetch", "--no-tags", "--no-recurse-submodules",
                    self._scope.canonical_origin, f"refs/heads/{self._scope.base_ref}",
                ), network=True)
                verified_base = self._command((
                    "rev-parse", "--verify", "FETCH_HEAD^{commit}",
                )).stdout.strip().lower()
            ancestry = self._raw((
                "merge-base", "--is-ancestor", self._scope.observed_base_sha,
                verified_base,
            ))
            if ancestry.returncode != 0 or ancestry.timed_out or ancestry.output_limited:
                raise GitRefusal("unverified_base", "protected base does not descend from scoped base")
            receipt = self._interruption_receipt("rebase", verified_base)
            try:
                result = self._command(
                    ("rebase", "--", verified_base), identity=True,
                )
            except GitRefusal:
                if receipt is not None and self._has_in_progress_merge_or_rebase():
                    object.__setattr__(self._state, "interrupted_operation", receipt)
                raise
            self._refresh_expected_head()
            self._record_local_head(previous, verified_base=verified_base, rewrite=True)
            object.__setattr__(self._state, "interrupted_operation", None)
            # Only this successful typed operation can establish continuity.
            # Keep the remote observation/grant head untouched: force-with-lease
            # must still compare against the PR's original published head.
            if verified_base == self._scope.observed_base_sha.lower():
                from .policy import _scoped_rebase_binding

                object.__setattr__(self._state, "_scoped_rebase", (
                    _scoped_rebase_binding(self._scope, self._state.checkout_lease),
                    self._expected_head,
                ))
        elif isinstance(operation, GitRebaseAbort):
            self._require("repo_rebase_abort", RepoPRAction.WRITE)
            result = self._command(("rebase", "--abort"))
            self._finish_recovery(recovery)
            object.__setattr__(self._state, "interrupted_operation", None)
        elif isinstance(operation, GitRevert):
            self._require("repo_revert", RepoPRAction.WRITE, RepoPRAction.COMMIT)
            previous = self._expected_head
            if not _SHA_RE.fullmatch(operation.commit):
                raise GitRefusal("invalid_commit", "revert requires one full commit id")
            allowed = set(filter(None, self._command((
                "rev-list", "HEAD", f"^{self._state.checkout_lease.base_sha}", "--",
            )).stdout.splitlines()))
            if operation.commit.lower() not in {commit.lower() for commit in allowed}:
                raise GitRefusal("invalid_revert_ancestry", "revert commit is outside head ^base")
            result = self._command(("revert", "--no-edit", operation.commit), identity=True)
            self._refresh_expected_head()
            self._record_local_head(previous)
        elif isinstance(operation, GitRevertAbort):
            self._require("repo_revert_abort", RepoPRAction.WRITE)
            result = self._command(("revert", "--abort"))
        elif isinstance(operation, GitPush):
            self._require("repo_push", RepoPRAction.PUSH)
            handoff = self._state.checkout_lease.repair_publication_sha is not None
            if handoff and not self._base_is_ancestor(self._scope.observed_head_sha, self._expected_head):
                raise GitRefusal("pr_head_merge_required", "call repo_merge to incorporate the current PR head")
            if self._scope.event_type == "pr_mergeability_conflicting":
                if self._state.conflict_evidence_head != self._expected_head:
                    raise GitRefusal(
                        "conflict_evidence_required",
                        "conflict push refused until the resulting commit names the preserved "
                        "base/head properties and verification for each",
                    )
                proof = self._state.conflict_merge
                if not isinstance(proof, _ConflictMerge):
                    raise GitRefusal("conflict_evidence_required", "typed merge proof is missing")
                if proof.full_test_required and self._state.full_tested_head != self._expected_head:
                    raise GitRefusal(
                        "full_test_required",
                        "conflict push requires every configured full suite leg at clean HEAD",
                    )
                outside = self._changed_paths(proof.base, self._expected_head) - proof.pr_paths
                if outside:
                    raise GitRefusal(
                        "conflict_resolution_outside_pr_paths",
                        "resolution changes paths outside the original PR diff; escalate: "
                        + _out_of_scope_paths_message(outside),
                    )
            overrides = self._config_overrides()
            ancestry = self._raw((
                "merge-base", "--is-ancestor", self._scope.observed_head_sha,
                self._expected_head,
            ))
            rewritten_history = ancestry.returncode != 0
            if rewritten_history and not _history_rewrite_push_permitted(self._scope):
                raise GitRefusal(
                    "force_push_refused",
                    "push would not be a fast-forward; use repo_merge to merge the base "
                    "and scoped published PR head, resolve any conflicts, then repo_push; "
                    "a later checkout replaces divergent history: proven byte-equivalent work "
                    "is discarded; other work is preserved for operator recovery, not resumed",
                )
            try:
                push_remote, auth_env, sensitive_values = self._push_remote()
                remote = self._command((
                    "ls-remote", "--heads", push_remote,
                    self._scope.destination_ref,
                ), network=True, network_remote=push_remote, overrides=overrides,
                    env=auth_env, sensitive_values=sensitive_values).stdout
                records = [line.split("\t", 1) for line in remote.splitlines() if line]
                if (
                    len(records) != 1
                    or len(records[0]) != 2
                    or records[0][0].lower() != self._scope.observed_head_sha.lower()
                    or records[0][1] != self._scope.destination_ref
                ):
                    raise GitRefusal(
                        "stale_scope", self._stranded_work_message(),
                    )
                current_base = self._fetch_merge_base(env=auth_env, sensitive_values=sensitive_values)
                if not self._base_is_ancestor(current_base, self._expected_head):
                    self._require("repo_merge", RepoPRAction.WRITE, RepoPRAction.COMMIT)
                    merged = self._merge_verified_base(current_base, for_publish=True)
                    return GitOperationResult(
                        False, "base_remerged", merged.stdout,
                        f"Merged verified base {current_base} at local HEAD {self._expected_head}; "
                        f"the PR head was not pushed. {_REMERGE_TEST_GUIDANCE}",
                    )
                if (
                    self._state.remerge_needs_test
                    and self._expected_head not in {
                        self._state.remerge_tested_head, self._state.full_tested_head,
                    }
                ):
                    return GitOperationResult(False, "base_remerge_tests_required", stderr=_REMERGE_TEST_GUIDANCE)
                # A missing lane cannot excuse a failed or unresolved configured run.
                blockers = {
                    suite for (suite, _), status in self._state._remediation_test_results.items()
                    if status == "failed"
                    or (status != "passed" and self._state._remediation_unavailable_lanes)
                }
                if blockers:
                    return GitOperationResult(
                        False, "remediation_tests_not_passed",
                        stderr="Configured test suites did not pass at this repair: "
                        + ", ".join(sorted(blockers)),
                    )
                push_args = ["push", "--porcelain"]
                if handoff or rewritten_history or self._scope.event_type == "pr_mergeability_conflicting":
                    push_args.append(
                        f"--force-with-lease={self._scope.destination_ref}:"
                        f"{self._scope.observed_head_sha}"
                    )
                push_args.extend((push_remote, f"HEAD:{self._scope.destination_ref}"))
                result = self._command(tuple(push_args), network=True,
                    network_remote=push_remote, overrides=overrides,
                    env=auth_env, sensitive_values=sensitive_values)
                self._command((
                    "fetch", "--no-tags", "--no-recurse-submodules", push_remote,
                    self._scope.destination_ref,
                ), network=True, network_remote=push_remote, overrides=overrides,
                    env=auth_env, sensitive_values=sensitive_values)
                observed = self._command((
                    "rev-parse", "--verify", "FETCH_HEAD^{commit}",
                ), overrides=overrides).stdout.strip().lower()
                reachability = self._raw((
                    *overrides, "merge-base", "--is-ancestor",
                    self._expected_head, observed,
                ))
                if reachability.timed_out:
                    raise GitRefusal("timeout", "push verification exceeded its time limit")
                if reachability.output_limited:
                    raise GitRefusal("output_limit", "push verification exceeded its output limit")
                if reachability.returncode == 1:
                    raise GitRefusal(
                        "push_not_applied",
                        f"push did not update {self._scope.destination_ref} to contain expected "
                        f"commit {self._expected_head}; observed remote commit {observed}; "
                        f"{self._stranded_work_message()}",
                    )
                if reachability.returncode != 0:
                    raise GitRefusal(
                        "git_failed",
                        reachability.stderr.strip() or "push reachability verification failed",
                    )
                self._command(("update-ref", PUBLISHED_HEAD_REF, observed))
                previous_head = self._scope.observed_head_sha
                _record_agent_push(self._scope, observed)
                # Keep the turn identity fixed; only our own verified publication
                # advances its observation, never a concurrent writer's commit.
                lease = self._state.checkout_lease
                advanced_lease = replace(lease, head_sha=self._expected_head, repair_publication_sha=None)
                metadata_path = lease.path / _METADATA
                staging = metadata_path.with_suffix(".tmp")
                try:
                    staging.write_text(
                        json.dumps(_metadata(advanced_lease), sort_keys=True) + "\n",
                        encoding="utf-8",
                    )
                    os.replace(staging, metadata_path)
                finally:
                    staging.unlink(missing_ok=True)
                # Deliberately bypass frozen dataclasses in place: callers retain
                # these lease/scope objects and must observe the head advance;
                # replacing them with frozen copies would leave callers stale.
                # Only our verified own-publication reaches this point, and the
                # persisted lease metadata is atomically replaced above before
                # either in-memory observation advances. All other scope fields
                # stay fixed; do not cache these objects as immutable head snapshots.
                object.__setattr__(lease, "head_sha", self._expected_head)
                object.__setattr__(lease, "repair_publication_sha", None)
                object.__setattr__(self._scope, "observed_head_sha", self._expected_head)
                object.__setattr__(self._state, "remerge_needs_test", False)
                _record_verified_push(
                    self._scope, previous_head, self._expected_head,
                    fast_forward=not rewritten_history,
                )
            except GitRefusal as exc:
                if exc.code == "git_failed":
                    raise GitRefusal(
                        "git_failed", f"push failed: {exc}; {self._stranded_work_message()}",
                    ) from exc
                raise
        else:
            raise GitRefusal("invalid_shape", "unsupported typed Git operation")
        return GitOperationResult(True, "ok", result.stdout, result.stderr)


def is_tracked_file_in_pr_checkout(state: RepoReviewState, path: Path) -> bool:
    """Check index membership under the selected owner's lease and Git policy."""
    try:
        return RepoGitTools(state).is_tracked_file(path)
    except (GitRefusal, OSError, RuntimeError, ValueError):
        return False


# Contained project tests
import ast
import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field, replace
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import sys
from collections.abc import Awaitable, Callable
from typing import TypeVar
import uuid

from .contained_checkout import ContainedCheckout, create_repo_test_checkout
from .contained_execution import (
    CollectedExecutionResult,
    SensitiveMaterialScrubber,
    base_worker_environment,
    execute_contained,
    heavy_lock_environment,
)
from mimir.contained_snapshot import (
    ContainedSnapshotError,
    SnapshotCredentialsRefused,
    SnapshotEmbeddedRepository,
)
from mimir.event_logger import safe_log_event
from .policy import RepoPRAction, RepoReviewState, RetainedFactoryScope
from mimir.read_policy import SECRET_SCAN_LIMIT_BYTES
from mimir.redaction import redact_text
from mimir.repo_test_jobs import LIVE_OUTPUT_ROOT as _LIVE_OUTPUT_ROOT
from mimir.repo_test_jobs import sweep_repo_test_outputs, register_repo_test_output


from .worklink.backends.registry import WorklinkConfig
from .worklink.identities import get_identities
from .worklink.pytest_environment import PYTEST_GUARD_ROOT
from .worklink.worker_client import StaleWorkerExecutorError


#: Run-only ceiling for one project-test invocation (lease queueing is separate).
#:
#: 300s could not run this repository's own suite. Every measured full-suite run
#: sits between 492s and 597s, so ``repo_test`` timed out on the gate command
#: every time -- not intermittently, arithmetically. The agent reviewed pull
#: requests reporting "the bounded runner timed out with empty output" and fell
#: back to whatever counts the author supplied.
#:
#: 900s was then chosen from those same measurements, and that was the wrong
#: basis: every one of them was taken on an idle machine, while the runner's
#: normal condition is a busy one. The agent and the worklink builds share a
#: host, so the suite competes with whatever the factory is doing. Measured at
#: 1023s with two concurrent builds running -- it passed, load stretches the
#: run rather than breaking it, but 1023s is already past 900s, so the bound
#: reintroduced the same arithmetic timeout under the load the runner actually
#: sees.
#:
#: 1800s is sized against the loaded case instead, and matches the upper bound
#: CI already allows its own pytest jobs. A generous bound fails safe here: too
#: high merely delays a report that something is wrong, while too low silently
#: denies the agent any full-suite evidence of its own, which is what happened
#: through nine review rounds on #1594.
# Operator-declared suites may override this default with validated timeout_s.
_TIMEOUT_SECONDS = 1800.0
# The loaded #431 run needed about 32 minutes for core and 45 for Cultivate.
_FULL_SUITE_LEG_TIMEOUTS = {"core": 3000, "cultivate": 4200}
_LEASE_TIMEOUT_SECONDS = 14400
_LEASE_KILL_GRACE_SECONDS = 10
# Executed inside the run-only timeout, after the lease has been acquired.
# Contained workers are local: their monotonic clock shares the controller's
# epoch. The first nonce-bound frame precedes all output from the leg itself.
_LEASE_RUN_START = (
    "import os,sys,time; "
    "os.write(2, (sys.argv[1]+str(time.monotonic())+'\\n').encode()); "
    "os.execvp(sys.argv[2], sys.argv[2:])"
)
# A full suite includes wheel builds and dependency setup, not just one command:
# allow 16x shell_exec's 1 MiB per stream, matching Worklink's 16 MiB stderr
# budget while staying at one quarter of its 64 MiB stdout budget. Overflow
# still stops execution; the smaller returned excerpts remain unchanged.
_CAPTURE_BYTES = 16 * 1024 * 1024
_RETURN_STDOUT_CHARS = 8_000
_RETURN_STDERR_CHARS = 4_000
_RETURN_LINE_CHARS = 1_000
_RETURN_DIAGNOSTIC_BYTES = 8 * 1024
_RETURN_DIAGNOSTIC_MATCHES = 20
_RETURN_TEST_SELECTOR_ARG_BYTES = 2_048
_DIAGNOSTIC_MARKER = re.compile(
    r"^error|^\s+= note:|undefined reference|\bld:|linker|panicked at"
    r"|^E\s|FAILED|not ok|Error:|process didn't exit successfully"
    r"|exit status: [1-9]|signal: |Caused by:|\b[\w./-]+: error:",
)
_MAX_SELECTORS = 32
_MAX_SELECTOR_LENGTH = 256
_MAX_SELECTOR_BYTES = 4_096
_SELECTOR_PATTERN = re.compile(r"[A-Za-z0-9._/,:+=-]+", re.ASCII)
_PERMISSION_PATH_PATTERN = re.compile(
    rb"(?:failed to open file |failed to access )?[`'](?P<path>/[^`'\r\n]+)[`']"
    rb"[^\r\n]*(?:Permission denied|os error 13|EACCES)",
    re.IGNORECASE,
)
_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
_PYTEST_NODE_ID = re.compile(r"[A-Za-z0-9_./:\[\]=,+-]{1,256}", re.ASCII)
_PYTEST_SUMMARY_HEADER = re.compile(r"^=+ short test summary info =+$")
_PYTEST_SECTION_END = re.compile(r"^=+ .+ =+$")
_PYTEST_COUNTS = re.compile(r"\b(\d+) (failed|errors?|passed|skipped)\b")
_PYTEST_FINAL_LINE = re.compile(r"^=+ (.+) =+$")
_PYTEST_QUIET_FINAL = re.compile(
    r"(?:\d+ (?:failed|errors?|passed|skipped|deselected|xfailed|xpassed|warnings?)"
    r"(?:, )?)+ in \d+(?:\.\d+)?s(?: \([^\r\n]*\))?"
)
_PYTEST_DURATION = re.compile(r"\bin (\d+(?:\.\d+)?s)(?: \([^\r\n]*\))?$")
_PYTEST_FAILING_BYTES = 4_096
_RETURN_FAILING_NODES = 10


def pytest_node_inventory(root: Path) -> frozenset[str]:
    """Read definitions from controller-owned source, never importing test code.

    No symlink or hidden/cache tree is followed. Resource limits fail closed;
    unsupported dynamic test definitions are omitted rather than trusted.
    """
    nodes: set[str] = set()
    entries = 0
    total_bytes = 0
    try:
        if root.is_symlink() or not root.is_dir():
            return frozenset()
        for directory, dirs, files in os.walk(root, followlinks=False):
            dirs[:] = sorted(d for d in dirs if not d.startswith('.')
                             and d not in {'node_modules', '__pycache__', 'venv', 'site-packages'}
                             and not (Path(directory) / d).is_symlink())
            entries += len(dirs) + len(files)
            if entries > 100_000:
                return frozenset()
            for name in sorted(files):
                if not (name.startswith('test_') or name.endswith('_test.py')) or not name.endswith('.py'):
                    continue
                path = Path(directory) / name
                if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode):
                    continue
                size = path.stat().st_size
                total_bytes += size
                if size > 2_000_000 or total_bytes > 64_000_000:
                    return frozenset()
                relative = path.relative_to(root).as_posix()
                try:
                    tree = ast.parse(path.read_bytes())
                except (SyntaxError, ValueError, UnicodeError, MemoryError, RecursionError):
                    # A parse bomb (deep nesting) must not crash repo_test; its
                    # definitions are simply never trusted.
                    continue
                for definition in tree.body:
                    if isinstance(definition, (ast.FunctionDef, ast.AsyncFunctionDef)) and definition.name.startswith('test'):
                        nodes.add(f'{relative}::{definition.name}')
                    elif isinstance(definition, ast.ClassDef) and definition.name.startswith('Test'):
                        for method in definition.body:
                            if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)) and method.name.startswith('test'):
                                nodes.add(f'{relative}::{definition.name}::{method.name}')
    except (OSError, ValueError):
        return frozenset()
    return frozenset(nodes)


_NODE_INVENTORY_CACHE_SIZE = 32
_NODE_INVENTORIES: OrderedDict[tuple[str, str], frozenset[str]] = OrderedDict()


def _inventory_key(root: Path, scope_id: str) -> tuple[str, str]:
    # Normalise so the runner's resolved root and the classifier's lease path
    # always agree; a mismatch would silently make every failure untrusted.
    return (str(Path(root).resolve()), scope_id)


def remember_node_inventory(root: Path, scope_id: str, inventory: frozenset[str]) -> None:
    """Record the inventory captured before a run for the result classifier."""
    try:
        key = _inventory_key(root, scope_id)
    except (OSError, RuntimeError):
        return
    _NODE_INVENTORIES[key] = inventory
    _NODE_INVENTORIES.move_to_end(key)
    while len(_NODE_INVENTORIES) > _NODE_INVENTORY_CACHE_SIZE:
        _NODE_INVENTORIES.popitem(last=False)


def recorded_node_inventory(root: Path, scope_id: str) -> frozenset[str] | None:
    """Return the pre-run inventory, or ``None`` when no run recorded one.

    ``None`` is distinct from an empty inventory: a miss must make the whole
    result untrusted, including a summary whose ``failing`` list is empty.
    """
    try:
        key = _inventory_key(root, scope_id)
    except (OSError, RuntimeError):
        # e.g. a symlink loop planted out of band: fail closed, never crash
        # result classification.
        return None
    return _NODE_INVENTORIES.get(key)


def validated_pytest_node(candidate: str, inventory: frozenset[str]) -> str | None:
    """Remove parameter prose; only return a real leased-source definition."""
    if _PYTEST_NODE_ID.fullmatch(candidate) is None:
        return None
    base, bracket, parameter = candidate.partition('[')
    if bracket and (not parameter.endswith(']') or len(parameter[:-1]) > 64
                    or '[' in parameter or ']' in parameter[:-1]):
        return None
    if base not in inventory:
        return None
    return base


def pytest_failure_summary(
    stdout: bytes, inventory: frozenset[str] = frozenset(),
) -> dict[str, object]:
    """Extract numeric observations and source-validated ids from untrusted output.

    A plugin may forge sections/counts, so section position is not an attestation.
    Only source definitions cross the boundary; counts remain observations.
    """
    lines = stdout.decode("utf-8", errors="replace").splitlines()
    failing: list[str] = []
    dropped = 0
    # Read the last section, but validate every id against pre-execution source.
    failing_bytes = 0
    starts = [i for i, line in enumerate(lines) if _PYTEST_SUMMARY_HEADER.fullmatch(line)]
    if starts:
        for line in lines[starts[-1] + 1:]:
            if _PYTEST_SECTION_END.fullmatch(line):
                break
            if line.startswith(("FAILED ", "ERROR ")):
                # Pytest may append ' - reason'; never parse the reason as an id.
                candidate = line.split(" ", 1)[1].split(" - ", 1)[0]
                node = validated_pytest_node(candidate, inventory)
                if node is None:
                    dropped += 1
                elif node in failing:
                    continue
                elif len(failing) < 50 and failing_bytes + len(node) <= _PYTEST_FAILING_BYTES:
                    failing.append(node)
                    failing_bytes += len(node)
                else:
                    dropped += 1
    counts: dict[str, int | None] = dict.fromkeys(("failed", "errors", "passed", "skipped"))
    for line in reversed(lines):
        match = _PYTEST_FINAL_LINE.fullmatch(line)
        if match is not None:
            text = match[1]
        elif _PYTEST_QUIET_FINAL.fullmatch(line):
            text = line
        else:
            continue
        found = _PYTEST_COUNTS.findall(text)
        if found:
            for amount, kind in found:
                if len(amount) <= 9:
                    counts["errors" if kind in {"error", "errors"} else kind] = int(amount)
            break
    return {**counts, "failing": failing, "failing_dropped": dropped}


def _pytest_terminal_summary(stdout: bytes) -> dict[str, int | str] | None:
    """Return only numeric pytest footer observations, never arbitrary output text."""
    for line in reversed(stdout.decode("utf-8", errors="replace").splitlines()):
        match = _PYTEST_FINAL_LINE.fullmatch(line)
        text = match[1] if match is not None else line
        if match is None and _PYTEST_QUIET_FINAL.fullmatch(line) is None:
            continue
        duration = _PYTEST_DURATION.search(text)
        counts = _PYTEST_COUNTS.findall(text)
        if duration is None or not counts:
            continue
        summary: dict[str, int | str] = {
            "passed": 0, "failed": 0, "errors": 0, "skipped": 0,
            "duration": duration[1],
        }
        for amount, kind in counts:
            if len(amount) <= 9:
                summary["errors" if kind in {"error", "errors"} else kind] = int(amount)
        return summary
    return None


class ProjectTestRefusal(RuntimeError):
    """A named policy refusal, distinct from a red test suite.

    Omitted phase information deliberately fails closed to the post-execution
    verdict; genuinely pre-execution sites must opt out explicitly.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        execution_started: bool = True,
        fixed_message: bool = False,
        detail: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.execution_started = execution_started
        self.fixed_message = fixed_message
        self.detail = detail


@dataclass(frozen=True)
class ProjectTestProcessResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False
    output_limited: bool = False
    stdout_dropped_bytes: int = 0
    stderr_dropped_bytes: int = 0


@dataclass(frozen=True)
class ProjectTestResult:
    ok: bool
    code: str
    returncode: int | None
    pytest_summary: dict[str, int | str] | None = field(default=None, kw_only=True)
    failing_node_ids: list[str] = field(default_factory=list, kw_only=True)
    diagnostics: str = field(default="", kw_only=True)
    stdout: str = ""
    stderr: str = ""
    command: tuple[str, ...] = ()
    command_args_omitted: int = field(default=0, kw_only=True)
    command_source: str = ""
    output_limited: bool = False
    stdout_dropped_bytes: int = 0
    stderr_dropped_bytes: int = 0
    stdout_return_dropped_bytes: int = 0
    stderr_return_dropped_bytes: int = 0
    git_context: str = ""
    stdout_path: str = ""
    stderr_path: str = ""
    suite: str = "default"
    failure_summary: dict[str, object] | None = None
    failed_leg: str | None = None
    legs: tuple[dict[str, object], ...] = ()
    full_suite_evidence: bool = False
    remerge_test_evidence: bool = False
    setup: tuple[dict[str, object], ...] = ()
    failed_setup: str | None = None
    signal: str | None = None
    hint: str = ""
    timeout_phase: str | None = None
    timeout_s: float = _TIMEOUT_SECONDS
    ci_gated: bool = False
    progress_percent: int | None = field(default=None, kw_only=True)
    deadline_only: bool = field(default=False, kw_only=True)
    oom_killed: int | None = field(default=None, kw_only=True)


@dataclass(frozen=True)
class _ResolvedTestLeg:
    name: str
    command: tuple[str, ...]
    env: tuple[tuple[str, str], ...] = ()
    default_paths: tuple[str, ...] = ()
    is_setup: bool = False
    tier: str = "medium"
    timeout_s: int = 1800
    ci_gated: bool = False


def _rust_test_leg(command: tuple[str, ...], env: dict[str, str]) -> bool:
    """Rust means cargo argv[0], or an explicitly configured Rust toolchain home."""
    return Path(command[0]).name == "cargo" or bool({"CARGO_HOME", "RUSTUP_HOME"} & env.keys())


def _report_sccache_ignored(reason: str) -> None:
    from mimir.event_logger import log_event_sync

    try:
        log_event_sync("repo_test_sccache_ignored", reason_code=reason, level="warning")
    except Exception:  # noqa: BLE001 — telemetry must not prevent ignoring an unsafe default
        log.warning("repo_test_sccache_ignored: %s", reason)


def _deployment_sccache_env() -> dict[str, str]:
    """Inherit only deployment defaults, never discover wrappers in a checkout/PATH."""
    wrapper = os.environ.get("RUSTC_WRAPPER")
    if not wrapper:
        return {}
    path = Path(wrapper)
    try:
        valid = (
            wrapper == _SCCACHE_WRAPPER
            and path.is_absolute()
            and path.resolve(strict=True) == path
            and path.is_file()
            and os.access(path, os.X_OK)
        )
    except (OSError, RuntimeError, ValueError):
        valid = False
    if not valid:
        # Do not copy an untrusted path into telemetry.
        _report_sccache_ignored("invalid_wrapper")
        return {}
    directory = os.environ.get("SCCACHE_DIR")
    if directory is None:
        return {}
    from .worklink.backends.opencode import validate_test_env

    try:
        validate_test_env({"SCCACHE_DIR": directory})
    except ValueError:
        _report_sccache_ignored("invalid_cache_dir")
        return {}
    # The image's cache path is a default; the wrapper selects and validates
    # the cache for the runner's euid after launch.
    env = {"RUSTC_WRAPPER": wrapper, "SCCACHE_DIR": directory}
    size = os.environ.get("SCCACHE_CACHE_SIZE")
    if size is not None:
        try:
            validate_test_env({"SCCACHE_CACHE_SIZE": size})
        except ValueError:
            _report_sccache_ignored("invalid_cache_size")
        else:
            env["SCCACHE_CACHE_SIZE"] = size
    return env


def _sccache_fallback_cause(stderr: bytes, scrubber: SensitiveMaterialScrubber) -> str | None:
    event = b"worklink_sccache_fallback"
    if event not in stderr:
        return None
    # Read the first complete launcher warning before the returned stderr
    # excerpt is trimmed. This is advisory output, not test evidence.
    for match in re.finditer(rb"(?m)^[ \t]*\{[^\r\n]{1,8192}\}\r?$", stderr):
        line = match[0]
        if event not in line:
            continue
        try:
            warning = json.loads(line)
        except (ValueError, RecursionError):
            continue
        cause = warning.get("cause")
        if warning.get("event") == event.decode() and isinstance(cause, str) and cause.strip():
            return _safe_output(cause.encode("utf-8", errors="replace"), scrubber, _RETURN_LINE_CHARS)[0]
    return None


def _test_runner_started(result: CollectedExecutionResult) -> bool:
    """Shared conservative progress check for lane and focused Rust timeouts."""
    # Missing captured bytes cannot establish absence of test progress.
    if result.output_overflow or result.stdout_dropped_bytes or result.stderr_dropped_bytes:
        return True
    output = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", result.stdout + b"\n" + result.stderr)
    return bool(re.search(
        rb"(?m)^\s*(?:Finished\s+|Running\s+|Starting\s+\d+\s+tests|running\s+\d+\s+tests"
        rb"|test result:|(?:PASS|FAIL|TIMEOUT)\s+|test\s+\S+\s+\.\.\."
        rb"|[.FsxXE]+(?:\s|$))"
        rb"|^.*\b(?:PASSED|FAILED|SKIPPED|XFAIL|XPASS|ERROR)\b"
        rb"|^\s*\S+\.py(?:::\S+)?\s+[.FsxXE]+(?:\s|$)"
        rb"|\[\s*\d+%\]|\b\d+\s+(?:passed|failed|skipped|errors?)\b", output,
    ))


def _test_deadline_observations(result: CollectedExecutionResult) -> tuple[int | None, bool]:
    """Extract the last pytest percentage and visible failures from captured output."""
    progress = None
    failed = False
    # Most runners write progress on stdout; use stderr only as a fallback.
    for stream in (result.stderr, result.stdout):
        output = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", stream)
        for match in re.finditer(rb"\[[ \t]*(100|[0-9]{1,2})%\]", output):
            progress = int(match[1])
        marks = re.finditer(
            rb"(?m)^[ \t]*(?:\S+\.py[ \t]+)?([.FsxXE]+)(?=[ \t\r\n\[]|$)", output,
        )
        failed |= any(b"F" in match[1] or b"E" in match[1] for match in marks) or bool(re.search(
            rb"(?m)\b(?:FAILED|FAIL|ERROR)\b|\b[1-9][0-9]* (?:failed|errors?)\b"
            rb"|^[ \t]*(?:not ok\b|error:)",
            output,
        ))
    return progress, failed


def _rust_compile_timeout(
    selected: tuple[str, ...], leg: _ResolvedTestLeg, result: CollectedExecutionResult,
) -> bool:
    if not selected or not _rust_test_leg(leg.command, dict(leg.env)):
        return False
    output = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", result.stdout + b"\n" + result.stderr)
    return bool(re.search(rb"(?m)^\s*Compiling\s+\S+", output)) and not _test_runner_started(result)


def _focused_rust(selected: tuple[str, ...], legs: tuple[_ResolvedTestLeg, ...]) -> bool:
    # Setup steps (#2287) are never test legs; classify only the test legs.
    test_legs = [leg for leg in legs if not leg.is_setup]
    return bool(selected) and bool(test_legs) and all(
        Path(leg.command[0]).name == "cargo" and leg.command[1:3] == ("nextest", "run")
        for leg in test_legs
    )


def _test_killed_signal(result: CollectedExecutionResult) -> str | None:
    # Explicit timeout telemetry wins over signals from our own termination.
    if result.timed_out or result.exit_code in {None, 0}:
        return None
    number = -result.exit_code if result.exit_code < 0 else result.exit_code - 128
    if result.exit_code == 101 or not 1 <= number <= 64:
        # Cargo exits 101 when rustc was killed, rather than propagating -signal.
        match = re.search(rb"\bsignal:\s*(\d+)\b", result.stderr + b"\n" + result.stdout)
        if match is None:
            return None
        number = int(match[1])
    try:
        return signal.Signals(number).name
    except ValueError:
        return f"signal {number}"


ContainedRunner = Callable[..., Awaitable[CollectedExecutionResult]]
CheckoutFactory = Callable[..., ContainedCheckout]
_CheckoutIOResult = TypeVar("_CheckoutIOResult")


async def _check_review_checkout(
    scope: RepoPRActionScope | RetainedFactoryScope, check: Callable[..., _CheckoutIOResult],
    /, *args: Any, **kwargs: Any,
) -> _CheckoutIOResult:
    """Only a pinned lease's liveness check makes live GitHub requests."""
    if getattr(scope, "pinned_review", False):
        return await run_pr_trust_check(check, *args, **kwargs)
    return check(*args, **kwargs)


async def _checkout_io(
    operation: Callable[[], _CheckoutIOResult],
    *,
    discard: Callable[[_CheckoutIOResult], None] | None = None,
) -> _CheckoutIOResult:
    """Settle checkout IO before propagating cancellation.

    A thread cannot be cancelled: losing its result could leak a newly minted
    checkout. Shield it (including against repeated cancellation), then dispose
    of a cancelled creation's result off-loop before releasing the caller's lease.
    Factory failures still use the factory's own partial-checkout cleanup.
    """
    pending = asyncio.create_task(asyncio.to_thread(operation))
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(pending)
            break
        except asyncio.CancelledError:
            if pending.cancelled():
                raise
            cancelled = True
    if cancelled:
        if discard is not None:
            await _checkout_io(lambda: discard(result))
        raise asyncio.CancelledError
    return result


def _selector_matches(path: str, suite: RepositoryTestSuite) -> bool:
    """Use the same path rule for suite inference and refusal diagnostics."""
    selector_path = path.partition("::")[0]
    return (
        selector_path.startswith(suite.selector_prefixes)
        or selector_path.endswith(suite.selector_suffixes)
    )


def _configured_command(
    repo_slug: str, selectors: tuple[str, ...] = (), suite: str | None = None,
    root: Path | None = None,
) -> tuple[tuple[str, ...] | tuple[_ResolvedTestLeg, ...], dict[str, str], str, str, bool]:
    """Resolve a selected suite into prevalidated shell-free commands."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        raise ProjectTestRefusal(
            "test_not_configured",
            "MIMIR_HOME is not configured",
            execution_started=False,
        )
    try:
        config = WorklinkConfig.load(Path(home) / "worklink.yaml")
        inventory = RepositoryInventory.load(Path(home) / "repositories.yaml")
        record = inventory.repository(repo_slug) if inventory.declared else None
        if record is not None and record.test_command is not None:
            command = record.test_command
            source = "repository"
        else:
            command = config.defaults.test_command
            source = "deployment"
        suites = record.test_suites if record is not None else ()
        legacy = not suites
        if legacy or (record.test_command is not None and not any(s.default for s in suites)):
            timeout_s = record.test_timeout_s if record is not None else None
            suites = (RepositoryTestSuite(
                "default", command, default=True,
                timeout_s=timeout_s if timeout_s is not None else 1800,
            ), *suites)
        default = next((s for s in suites if s.default), None)
        if suite is not None:
            matches = [s for s in suites if s.name == suite]
        elif (
            selectors and not legacy and isinstance(selectors, tuple)
            and all(isinstance(s, str) for s in selectors)
        ):
            matches = [
                s for s in suites
                if all(_selector_matches(path, s) for path in selectors)
            ]
        else:
            matches = [default] if default is not None else []
        if len(matches) != 1:
            message = "select exactly one declared test suite: " + ", ".join(s.name for s in suites)
            if isinstance(suite, str) and _TEST_SUITE_NAME.fullmatch(suite) and not matches:
                raise ProjectTestRefusal(
                    "test_suite_unavailable",
                    message + f"; missing suite for requested lane {suite!r}: no "
                    "matching test_suites entry in $MIMIR_HOME/repositories.yaml "
                    "(including any CI setup). PR CI remains the validation surface for this lane",
                    execution_started=False,
                )
            if not matches and selectors and not legacy and suite is None:
                unmatched = [
                    path for path in selectors
                    if not any(_selector_matches(path, s) for s in suites)
                ]
                if unmatched:
                    options = " (or ".join(f'suite="{s.name}"' for s in suites)
                    message += f"; unmatched selectors: {unmatched!r}; pass {options}" + ")" * (len(suites) - 1)
            raise ProjectTestRefusal(
                "test_suite_selection_refused",
                message,
                execution_started=False,
            )
        chosen = matches[0]
        project_tool_env = read_project_tool_env(repo_slug)
        deployment_test_env = config.backend_settings.get("opencode", {}).get("test_env", {})
        rust_homes = deployment_rust_homes(deployment_test_env)
        if not legacy and chosen in record.test_suites:
            source = "repository"
    except ProjectTestRefusal:
        raise
    except (OSError, RuntimeError, ValueError) as exc:
        raise ProjectTestRefusal(
            "test_config_invalid",
            "project test command is invalid",
            execution_started=False,
        ) from exc
    env = {
        "PATH": _PATH,
        # HOME is deliberately absent here. A writable HOME is required -- every
        # mainstream runner initialises a cache under it, and "/nonexistent" made
        # uv fail before reaching pytest ("Permission denied" creating
        # /nonexistent/.cache/uv) -- but it must be created FRESH PER EXECUTION and
        # removed afterwards, so ``execute`` owns it rather than this function.
        #
        # A shared HOME would be a channel between executions: the tests running in
        # it are PR-controlled, so one PR could plant ambient config (a .npmrc, a
        # pip.conf -- only Git configuration is neutralised below) for a later PR to
        # pick up. Caching is not worth a cross-PR write channel.
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "CI": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        **rust_homes,
    }
    # WorklinkConfig validates the deployment path. Repository suite env has a
    # separate allowlist and cannot supply or redirect this cache.
    if PLAYWRIGHT_ENV in deployment_test_env:
        env[PLAYWRIGHT_ENV] = deployment_test_env[PLAYWRIGHT_ENV]
    configured_legs = chosen.legs or (RepositoryTestLeg(chosen.name, chosen.command),)
    independent_deadlines = not selectors and len(configured_legs) > 1
    resolved_legs = tuple(
        replace(
            _resolve_test_leg(leg, root, env, selectors, legacy, source,
                              project_tool_env=project_tool_env),
            tier=chosen.tier,
            timeout_s=(
                leg.timeout_s or max(chosen.timeout_s, _FULL_SUITE_LEG_TIMEOUTS.get(leg.name, 0))
                if independent_deadlines else chosen.timeout_s
            ),
            ci_gated=chosen.ci_gated,
        )
        for leg in configured_legs
    )
    setup = tuple(
        replace(
            _resolve_test_leg(step, root, env, (), legacy, source,
                              project_tool_env=project_tool_env),
            is_setup=True, tier=chosen.tier, ci_gated=chosen.ci_gated,
        )
        for step in chosen.setup
    )
    if chosen.legs or setup or chosen.tier != "medium" or chosen.timeout_s != 1800 or chosen.ci_gated:
        return (*setup, *resolved_legs), env, source, chosen.name, chosen == default
    return resolved_legs[0].command, dict(resolved_legs[0].env), source, chosen.name, chosen == default


def _resolve_test_leg(
    leg: RepositoryTestLeg, root: Path | None, base_env: dict[str, str],
    selectors: tuple[str, ...], legacy: bool, source: str,
    *, project_tool_env: Mapping[str, str] | None = None,
) -> _ResolvedTestLeg:
    try:
        words = shlex.split(leg.command, posix=True)
    except ValueError as exc:
        raise ProjectTestRefusal(
            "test_config_invalid", "project test command is invalid", execution_started=False,
        ) from exc
    if not words:
        raise ProjectTestRefusal(
            "test_command_unresolvable",
            f"project test command from {source} configuration is empty",
            execution_started=False,
        )
    rust_homes = {name: base_env[name] for name in RUST_HOME_NAMES if name in base_env}
    for name, value in leg.env:
        if name in rust_homes and value != rust_homes[name]:
            raise ProjectTestRefusal(
                "test_config_invalid", f"test leg cannot override deployment {name}",
                execution_started=False,
            )
    # Preserve the existing shell-free `env -u NAME` compatibility form. Its
    # unset operation applies only to this leg's fresh environment.
    leg_env = dict(base_env)
    if Path(words[0]).name == "env":
        index = 1
        while index < len(words) and words[index] in {"-u", "--unset"}:
            if index + 1 >= len(words) or not words[index + 1].isidentifier():
                raise ProjectTestRefusal(
                    "test_config_invalid",
                    "invalid env unset directive",
                    execution_started=False,
                )
            name = words[index + 1]
            if name in rust_homes:
                raise ProjectTestRefusal(
                    "test_config_invalid", f"test leg cannot unset deployment {name}",
                    execution_started=False,
                )
            leg_env.pop(name, None)
            index += 2
        words = words[index:]
        if not words:
            raise ProjectTestRefusal(
                "test_config_invalid", "test runner is missing", execution_started=False
            )

    if not legacy and selectors and Path(words[0]).name == "npm" and words[1:2] == ["run"]:
        if "--" not in words:
            words.append("--")
    executable = Path(words[0])
    relative_runner = not executable.is_absolute() and "/" in words[0]
    try:
        if executable.is_absolute():
            resolved_text = str(executable.resolve(strict=True))
        elif relative_runner:
            resolved_text = (
                str((root / executable).resolve(strict=True)) if root is not None else None
            )
        else:
            resolved_text = shutil.which(words[0], path=_PATH)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ProjectTestRefusal(
            "test_command_unresolvable",
            "configured test runner is unavailable",
            execution_started=False,
        ) from exc
    if not resolved_text:
        raise ProjectTestRefusal(
            "test_command_unresolvable",
            "configured test runner is unavailable",
            execution_started=False,
        )
    resolved = Path(resolved_text)
    try:
        resolved = resolved.resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ProjectTestRefusal(
            "test_command_unresolvable",
            "configured test runner is unavailable",
            execution_started=False,
        ) from exc
    if (
        (relative_runner and (root is None or not resolved.is_relative_to(root)))
        or not resolved.is_file()
        or not os.access(resolved, os.X_OK)
    ):
        raise ProjectTestRefusal(
            "test_command_unresolvable",
            "configured test runner is unavailable",
            execution_started=False,
        )
    if _rust_test_leg(tuple(words), dict(leg.env)):
        leg_env.update(_deployment_sccache_env())
    leg_env.update(leg.env)
    if project_tool_env:
        leg_env.update(project_tool_env)
    # rustup dispatches by argv[0]. Validate the resolved target above, but keep
    # the cargo proxy name for fixed-PATH/absolute invocations (never relax the
    # checkout-containment rule for repository-relative runners).
    runner = str(resolved)
    if not relative_runner and executable.name == "cargo":
        runner = str(executable) if executable.is_absolute() else resolved_text
    return _ResolvedTestLeg(
        leg.name, (runner, *words[1:]), tuple(leg_env.items()), leg.default_paths,
    )


def _validated_selectors(
    root: Path, selectors: tuple[str, ...], *, suite: str = "default",
) -> tuple[str, ...]:
    if not isinstance(selectors, tuple):
        raise ProjectTestRefusal(
            "test_selector_invalid",
            "test selectors must be a tuple",
            execution_started=False,
        )
    if len(selectors) > _MAX_SELECTORS:
        raise ProjectTestRefusal(
            "test_selector_count_exceeded",
            "too many test selectors",
            execution_started=False,
        )
    if any(not isinstance(item, str) for item in selectors):
        raise ProjectTestRefusal(
            "test_selector_invalid",
            "test selectors must be strings",
            execution_started=False,
        )
    if sum(len(item.encode("utf-8")) for item in selectors) > _MAX_SELECTOR_BYTES:
        raise ProjectTestRefusal(
            "test_selectors_too_large",
            "test selectors are too large",
            execution_started=False,
        )
    validated: list[str] = []
    for item in selectors:
        path_text, separator, node_id = item.partition("::")
        candidate = PurePosixPath(path_text)
        if suite == "frontend" and (separator or candidate.suffix not in {".ts", ".tsx"}):
            raise ProjectTestRefusal(
                "test_selector_invalid",
                "frontend selectors must be relative .ts or .tsx paths without node ids",
                execution_started=False,
            )
        if (
            not item
            or len(item) > _MAX_SELECTOR_LENGTH
            or not item.isascii()
            or _SELECTOR_PATTERN.fullmatch(path_text) is None
            or (separator and _PYTEST_NODE_ID.fullmatch(node_id) is None)
            or item.startswith(("-", "@"))
            or "\\" in path_text
        ):
            raise ProjectTestRefusal(
                "test_selector_invalid",
                "test selector is not a relative path or node id",
                execution_started=False,
            )
        if candidate.is_absolute() or ".." in candidate.parts:
            raise ProjectTestRefusal(
                "test_selector_outside_checkout",
                "test selector does not resolve inside the authorized checkout",
                execution_started=False,
            )
        if any(part in {"", "."} for part in candidate.parts):
            raise ProjectTestRefusal(
                "test_selector_invalid",
                "test selector is not a relative path or node id",
                execution_started=False,
            )
        unresolved = root / path_text
        if any(
            (root.joinpath(*candidate.parts[:index])).is_symlink()
            for index in range(1, len(candidate.parts) + 1)
        ):
            raise ProjectTestRefusal(
                "test_selector_symlink",
                "test selector traverses a symlink in the authorized checkout",
                execution_started=False,
            )
        try:
            resolved = unresolved.resolve(strict=True)
            canonical = resolved.relative_to(root).as_posix()
        except FileNotFoundError as exc:
            raise ProjectTestRefusal(
                "test_selector_not_found",
                f"test selector was not found in checkout: {item}",
                execution_started=False,
            ) from exc
        except ValueError as exc:
            raise ProjectTestRefusal(
                "test_selector_outside_checkout",
                "test selector does not resolve inside the authorized checkout",
                execution_started=False,
            ) from exc
        except (OSError, RuntimeError) as exc:
            raise ProjectTestRefusal(
                "test_selector_unresolvable",
                "test selector could not be resolved in the authorized checkout",
                execution_started=False,
            ) from exc
        validated.append(f"{canonical}::{node_id}" if separator else canonical)
    return tuple(validated)


@dataclass(frozen=True)
class _NextestSelection:
    package: str
    binary_id: str | None = None
    test_name: str = ""
    module_prefix: str = ""

    def matches(self, binary_id: str, test_name: str) -> bool:
        if self.binary_id is None:
            return binary_id.partition("::")[0] == self.package
        return (
            binary_id == self.binary_id
            and (not self.test_name or test_name == self.test_name)
            and test_name.startswith(self.module_prefix)
        )


def _nextest_passed_tests(stderr: bytes) -> set[tuple[str, str]]:
    # Match completion records, including retries, passing leaks/timeouts, and
    # nextest's optional progress counter. Skipped tests aren't run evidence.
    output = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", stderr).decode("utf-8", errors="replace")
    return set(re.findall(
        r"(?m)^[ \t]*(?:PASS|TRY \d+ PASS|LEAK|TIMEOUT-PASS) +\[\s*\d+(?:\.\d+)?s\] +"
        r"(?:\(\s*\d+/\s*\d+\) +)?(\S+) ([^\r\n]+)\r?$", output,
    ))


def _nextest_selector_arguments(
    root: Path, selectors: tuple[str, ...], *, widened_files: list[str] | None = None,
    selections: list[_NextestSelection] | None = None,
) -> tuple[str, ...]:
    """Map conventional Rust source paths to a union of nextest filtersets.

    Never treat a file path as a test-name substring. Only Rust identifiers
    enter regexes; package/target names use exact matchers with a narrow alphabet.
    For custom targets and unknown layouts, file-only selectors widen to their
    owning package. Node ids require a known target. Callers validate selector
    containment first.
    """
    import tomllib

    def refuse(selector: str) -> None:
        raise ProjectTestRefusal(
            "test_selector_invalid",
            f"Rust selector cannot be mapped to a conventional nextest target: {selector}",
            execution_started=False,
        )

    def identifier(value: str) -> bool:
        return re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) is not None

    def conventional_target(config: dict, kind: str, name: str, path: str) -> bool:
        if config["package"].get(f"auto{kind}s") is False:
            return False
        targets = config.get(kind, [])
        if not isinstance(targets, list):
            return False
        for target in targets:
            if not isinstance(target, dict):
                return False
            target_path = target.get("path")
            if target.get("name") == name or (
                isinstance(target_path, str) and os.path.normpath(target_path) == path
            ):
                return False
        return True

    def source_root(package_root: Path, path: str) -> bool:
        candidate = package_root / path
        return not candidate.is_symlink() and candidate.is_file()

    def target_expression(
        config: dict, package_root: Path, parts: list[str], node: str, separator: str, package: str,
    ) -> tuple[str, _NextestSelection] | None:
        if separator and (not node or not all(identifier(segment) for segment in node.split("::"))):
            return None
        if len(parts) < 2 or not parts[-1].endswith(".rs"):
            return None
        # An explicit target can place its root in another kind's source tree
        # (for example [[test]] path = "src/custom.rs"). Do not call it a library
        # module just because src/lib.rs also exists.
        library_path = config.get("lib", {})
        if isinstance(library_path, dict):
            library_path = library_path.get("path")
        if isinstance(library_path, str) and os.path.normpath(library_path) == "/".join(parts):
            return None
        for kind in ("test", "bin", "example", "bench"):
            targets = config.get(kind, [])
            if isinstance(targets, list) and any(
                isinstance(target, dict) and isinstance(target.get("path"), str)
                and os.path.normpath(target["path"]) == "/".join(parts)
                for target in targets
            ):
                return None
        stem = parts[-1][:-3]
        module: list[str] = []
        if parts[0] == "tests":
            if len(parts) == 2:
                name, target_path = stem, "/".join(parts)
            else:
                name = parts[1]
                target_path = f"tests/{name}/main.rs"
                if not source_root(package_root, target_path):
                    return None
                module = parts[2:-1] + (
                    [] if stem == "mod" or parts[2:] == ["main.rs"] else [stem]
                )
            if not identifier(name) or not conventional_target(config, "test", name, target_path):
                return None
            expression = f"package(={package}) & kind(test) & binary(={name})"
            binary_id = f"{package}::{name}"
        elif parts == ["src", "main.rs"] or parts[:2] == ["src", "bin"]:
            if parts == ["src", "main.rs"]:
                name, target_path = package, "src/main.rs"
            elif len(parts) == 3:
                name, target_path = stem, "/".join(parts)
            elif len(parts) >= 4:
                name = parts[2]
                target_path = f"src/bin/{name}/main.rs"
                if not source_root(package_root, target_path):
                    return None
                module = parts[3:-1] + (
                    [] if stem == "mod" or parts[3:] == ["main.rs"] else [stem]
                )
            else:
                return None
            if re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", name) is None or not conventional_target(
                config, "bin", name, target_path,
            ):
                return None
            expression = f"package(={package}) & kind(bin) & binary(={name})"
            binary_id = f"{package}::bin/{name}"
        elif parts[0] == "src" and source_root(package_root, "src/lib.rs"):
            library = config.get("lib", {})
            if not isinstance(library, dict) or "name" in library or "path" in library:
                return None
            module = parts[1:-1] + ([] if stem in {"lib", "mod"} else [stem])
            if stem == "main" or "bin" in module or (stem == "lib" and len(parts) != 2):
                return None
            expression = f"package(={package}) & kind(lib)"
            binary_id = package
        else:
            return None
        if not all(identifier(segment) for segment in module):
            return None
        module_prefix = "::".join(module) + "::" if module else ""
        if separator:
            test_name = node if node.startswith(module_prefix) else module_prefix + node
            return f"{expression} & test(={test_name})", _NextestSelection(package, binary_id, test_name)
        if module_prefix and parts[0] == "src":
            expression += f" & test(/^{module_prefix}/)"
            return expression, _NextestSelection(package, binary_id, module_prefix=module_prefix)
        return expression, _NextestSelection(package, binary_id)

    expressions: list[tuple[str, str]] = []
    packages: list[str] = []
    widened_packages: set[str] = set()
    for selector in selectors:
        path, separator, node = selector.partition("::")
        parts = list(Path(path).parts)
        package_root = root
        # The nearest manifest owns the source, including workspace members not
        # stored under crates/. Never fall through an unreadable/virtual manifest
        # and attribute a member's files to an unrelated parent package.
        for index in range(len(parts) - 1, -1, -1):
            package_root = root.joinpath(*parts[:index])
            manifest = package_root / "Cargo.toml"
            if manifest.is_symlink() or manifest.exists():
                parts = parts[index:]
                break
        manifest = package_root / "Cargo.toml"
        if manifest.is_symlink() or not manifest.is_file():
            refuse(selector)
        try:
            config = tomllib.loads(manifest.read_text(encoding="utf-8"))
            package = config["package"]["name"]
        except (OSError, ValueError, KeyError, TypeError):
            refuse(selector)
        if not isinstance(package, str) or re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", package) is None:
            refuse(selector)
        target = target_expression(config, package_root, parts, node, separator, package)
        if target is None:
            if separator:
                refuse(selector)
            widened_packages.add(package)
            if widened_files is not None and path not in widened_files:
                widened_files.append(path)
            selection = _NextestSelection(package)
        else:
            expression, selection = target
            expressions.append((package, f"({expression})"))
        if selections is not None:
            selections.append(selection)
        if package not in packages:
            packages.append(package)
    # Filtersets select tests only from binaries Cargo actually builds. Explicitly
    # include every selected package (including the root in mixed selections),
    # rather than relying on the workspace's default-members.
    package_arguments = tuple(argument for package in packages for argument in ("-p", package))
    if not packages:
        return ()
    if len(widened_packages) == len(packages):
        return package_arguments
    # -E is global: a package-only union arm leaves widened packages entirely
    # unrestricted while preserving precise selections in the other packages.
    filters = [expression for package, expression in expressions if package not in widened_packages]
    filters.extend(f"(package(={package}))" for package in packages if package in widened_packages)
    return (*package_arguments, "-E", " | ".join(filters))


def _remap_command(root: Path, command: tuple[str, ...]) -> tuple[str, ...]:
    executable = Path(command[0])
    try:
        relative = executable.relative_to(root)
    except ValueError:
        return command
    return (f"./{relative.as_posix()}", *command[1:])


def _reported_test_argv(
    argv: tuple[str, ...], command_length: int, scrubber: SensitiveMaterialScrubber,
) -> tuple[tuple[str, ...], int]:
    """Bound the added selector arguments without clipping an individual argument."""
    reported = list(argv[:command_length])
    remaining = _RETURN_TEST_SELECTOR_ARG_BYTES
    for argument in argv[command_length:]:
        safe = redact_text(scrubber.scrub_text(argument))
        remaining -= len(json.dumps(safe)) + 2  # JSON argument and separator
        if remaining < 0:
            break
        reported.append(safe)
    return tuple(reported), len(argv) - len(reported)


def _lease_test_command(
    command: tuple[str, ...], environment: dict[str, str], identifier: str, remaining: float,
    *, wrapper: str,
) -> tuple[str, ...]:
    """Use the lease helper's timeout selection, in the worker's fixed PATH."""
    tool = environment.get("MIMIR_HEAVY_TIMEOUT_TOOL") or environment.get("MIMIR_HEAVY_GTIMEOUT")
    if not tool:
        candidates = ("gtimeout", "timeout") if sys.platform == "darwin" else ("timeout", "gtimeout")
        tool = next(
            (name for name in candidates if shutil.which(name, path=environment["PATH"])),
            candidates[0],
        )
    return (
        "sh", wrapper, tool, "-k", "10s", f"{remaining}s",
        "python3", "-c", _LEASE_RUN_START, f"\x1erepo-test-{identifier}:",
        *command,
    )


def _lease_test_result(
    result: CollectedExecutionResult, identifier: str, launched: float, finished: float,
) -> tuple[CollectedExecutionResult, float]:
    """Strip internal telemetry and return queue time, never trusting test prose."""
    marker = f"\x1erepo-test-{identifier}:".encode()
    before, found, after = result.stderr.partition(marker)
    if not found:
        if result.timed_out or result.exit_code in {124, 137}:
            raise ProjectTestRefusal(
                "repo_test_lease_wait_timeout", "project tests did not start before the lease wait expired",
                execution_started=False,
            )
        # A successful leg must have passed the in-lease start trampoline.
        if result.exit_code == 0 and not result.output_overflow:
            raise RuntimeError("project test lease start telemetry is missing")
        return result, 0.0
    timestamp, newline, output = after.partition(b"\n")
    try:
        started = float(timestamp)
    except ValueError:
        started = float("nan")
    if not newline or not launched <= started <= finished:
        raise RuntimeError("project test lease start telemetry is invalid")
    return replace(
        result, stderr=before + output,
        timed_out=result.timed_out or result.exit_code == 124,
    ), started - launched


def _safe_output(
    value: bytes,
    scrubber: SensitiveMaterialScrubber,
    limit: int,
) -> tuple[str, int]:
    scrubbed = redact_text(scrubber.scrub_text(value))
    return _bounded_scrubbed_output(scrubbed, limit)


def _clip_output_lines(
    text: str, *, omission: tuple[int, int, int] | None = None,
) -> tuple[str, int]:
    """Elide line middles without changing line endings or the tail policy.

    ``omission`` describes an inserted positional marker: start, end, byte count.
    """
    dropped = 0

    def clip(match: re.Match[str]) -> str:
        nonlocal dropped
        line = match[0]
        head_size = _RETURN_LINE_CHARS // 2
        max_omitted = len(line.encode("utf-8")) + (omission[2] if omission is not None else 0)
        marker_budget = len(f"…[{max_omitted} bytes omitted]…")
        tail_size = _RETURN_LINE_CHARS - head_size - marker_budget
        tail_start = len(line) - tail_size
        prior_dropped = marker_bytes = 0
        if omission is not None:
            start, end, amount = omission
            start -= match.start()
            end -= match.start()
            if start < tail_start and end > head_size:
                # The positional marker is synthetic, not captured output.
                # Fold it into the new marker without counting its bytes as
                # newly dropped, or leaving a partial marker in the excerpt.
                head_size = min(head_size, start)
                tail_start = max(tail_start, end)
                marker_bytes = len(line[start:end].encode("utf-8"))
                prior_dropped = amount
        omitted = len(line[head_size:tail_start].encode("utf-8")) - marker_bytes
        dropped += omitted
        return line[:head_size] + f"…[{omitted + prior_dropped} bytes omitted]…" + line[tail_start:]

    return re.sub(rf"[^\r\n]{{{_RETURN_LINE_CHARS + 1},}}", clip, text), dropped


def _failure_diagnostics(
    stdout: bytes, stderr: bytes, scrubber: SensitiveMaterialScrubber,
) -> str:
    """Prefer rendered Cargo errors, then text errors with two context lines."""
    selected: list[str] = []
    remaining = _RETURN_DIAGNOSTIC_BYTES
    matches = 0
    text_streams: list[list[str]] = []
    compiler_errors: list[str] = []
    compiler_warnings: list[str] = []
    # Scrub whole streams before selecting or clipping, so a secret crossing a
    # line/selection boundary cannot survive as an unrecognizable fragment.
    for stream in (stderr, stdout):
        scrubbed = redact_text(scrubber.scrub_text(stream))
        scrubbed = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", scrubbed)
        lines: list[str] = []
        for line in scrubbed.splitlines():
            record = None
            if line.lstrip().startswith("{"):
                try:
                    record = json.loads(line)
                except (json.JSONDecodeError, RecursionError):
                    pass
            if isinstance(record, dict) and record.get("reason") == "compiler-message":
                message = record.get("message")
                if isinstance(message, dict) and isinstance(message.get("rendered"), str):
                    if message.get("level") == "error":
                        compiler_errors.append(message["rendered"])
                    elif message.get("level") == "warning":
                        compiler_warnings.append(message["rendered"])
                continue
            lines.append(line)
        text_streams.append(lines)

    # Cargo/nextest summaries on stderr must not consume the budget ahead of
    # causal compiler messages on stdout. One rendered message is one match.
    sources: list[tuple[list[str], bool]] = []
    for rendered in compiler_errors or compiler_warnings:
        # JSON decoding can reveal escaped newlines, Unicode and secrets which
        # were not recognizable in the serialized stream. Scrub before clipping.
        rendered = redact_text(scrubber.scrub_text(rendered))
        rendered = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", rendered)
        sources.append((rendered.splitlines(), True))
    sources.extend((lines, False) for lines in text_streams)
    for lines, is_rendered in sources:
        context = 0
        if is_rendered:
            if matches >= _RETURN_DIAGNOSTIC_MATCHES:
                continue
            matches += 1
            context = len(lines)
        for line in lines:
            if (
                not is_rendered and matches < _RETURN_DIAGNOSTIC_MATCHES
                and _DIAGNOSTIC_MARKER.search(line)
            ):
                matches += 1
                context = 3
            if not context:
                continue
            context -= 1
            clipped, _ = _clip_output_lines(line)
            encoded = (clipped + "\n").encode("utf-8")
            if len(encoded) > remaining:
                selected.append(encoded[:remaining].decode("utf-8", errors="ignore"))
                return "".join(selected)
            selected.append(clipped + "\n")
            remaining -= len(encoded)
            if remaining == 0:
                return "".join(selected)
    return "".join(selected)


def _has_causal_failure_diagnostic(diagnostics: str) -> bool:
    """Generic Cargo process/compile summaries alone do not establish a code error."""
    generic = re.compile(
        r"^(?:error:\s+could not compile\b.*|(?:error:\s+)?process didn't exit successfully.*"
        r"|Caused by:|(?:sccache\s+)?rustc\b.*(?:exit status: [1-9][0-9]*|signal: [0-9]+).*)$"
    )
    return any(line.strip() and not generic.fullmatch(line.strip())
               for line in diagnostics.splitlines())


def _bounded_scrubbed_output(scrubbed: str, limit: int) -> tuple[str, int]:
    if len(scrubbed) <= limit:
        return _clip_output_lines(scrubbed)
    suffix = scrubbed
    # Reserve a short opening for context and keep the terminal diagnostics.
    # Count UTF-8 bytes in the *scrubbed* text that the returned excerpt omits.
    head_size = min(limit // 4, len(suffix))
    prefix = suffix[:head_size]
    # Reserve enough space for the longest possible byte count, then use any
    # remaining space for the tail (the count and marker stay self-consistent).
    marker_budget = len(f"…[{len(scrubbed.encode('utf-8'))} bytes omitted]…")
    tail_size = min(max(0, limit - head_size - marker_budget), len(suffix) - head_size)
    tail = suffix[-tail_size:] if tail_size else ""
    dropped = len(suffix[head_size:len(suffix) - tail_size].encode("utf-8"))
    marker = f"…[{dropped} bytes omitted]…"
    clipped, line_dropped = _clip_output_lines(
        prefix + marker + tail,
        omission=(len(prefix), len(prefix) + len(marker), dropped),
    )
    return clipped, dropped + line_dropped


def _safe_stderr_output(
    value: bytes,
    scrubber: SensitiveMaterialScrubber,
    limit: int,
) -> tuple[str, int]:
    """Prefer a pytest faulthandler dump over positional stderr context."""
    scrubbed = redact_text(scrubber.scrub_text(value))
    marker = re.search(r"Timeout \([^\r\n]+\)!", scrubbed)
    if marker is not None and len(scrubbed) > limit:
        # Faulthandler lists stuck-thread frames first: unlike ordinary output,
        # keep a contiguous dump opening, not a head/tail excerpt of the dump.
        start = marker.start()
        omitted_prefix = len(scrubbed[:start].encode("utf-8"))
        prefix = f"…[{omitted_prefix} bytes omitted]…" if start else ""
        dump = scrubbed[start:]
        kept_chars = max(0, limit - len(prefix))
        dropped = omitted_prefix + len(dump[kept_chars:].encode("utf-8"))
        excerpt = prefix + dump[:kept_chars]
    else:
        return _bounded_scrubbed_output(scrubbed, limit)
    clipped, line_dropped = _clip_output_lines(excerpt)
    return clipped, dropped + line_dropped


def _live_output_paths(
    home: str, identifier: str, owner: str | None = None,
) -> tuple[Path, Path, str, str]:
    root = Path(home).resolve() / _LIVE_OUTPUT_ROOT
    stem = f"repo-test-{owner + '-' if owner else ''}{identifier}"
    stdout_relative = (_LIVE_OUTPUT_ROOT / f"{stem}.stdout.log").as_posix()
    stderr_relative = (_LIVE_OUTPUT_ROOT / f"{stem}.stderr.log").as_posix()
    return (
        root / f"{stem}.stdout.log",
        root / f"{stem}.stderr.log",
        stdout_relative,
        stderr_relative,
    )


def _remove_live_output(*paths: Path) -> None:
    for path in paths:
        try:
            path.unlink()
        except OSError:
            # Checkpoint cleanup must not change a completed suite's verdict.
            # The transcript janitor removes any file that survives this attempt.
            pass


def _retain_live_output(
    path: Path, value: bytes, scrubber: SensitiveMaterialScrubber, limit: int,
    dropped: int,
) -> None:
    """Publish a private, bounded, scrubbed log after the worker has retired."""
    scrubbed = redact_text(scrubber.scrub_text(value)).encode("utf-8")
    marker = b"\n[output truncated at capture limit]\n"
    if dropped or len(scrubbed) > limit:
        scrubbed = scrubbed[:max(0, limit - len(marker))].decode(
            "utf-8", errors="ignore",
        ).encode("utf-8") + marker[:limit]
    # The runner established the private output root before launch. Do not
    # follow a replacement link or let a linked destination redirect the write.
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = f".{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        fd = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600, dir_fd=directory_fd,
        )
        with os.fdopen(fd, "wb") as stream:
            stream.write(scrubbed)
        os.replace(temporary, path.name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd)
    finally:
        try:
            os.unlink(temporary, dir_fd=directory_fd)
        except OSError:
            pass
        os.close(directory_fd)


def _worker_can_search(metadata: os.stat_result) -> bool:
    identities = get_identities()
    mode = metadata.st_mode
    if metadata.st_uid == identities.worklink_uid:
        return bool(mode & stat.S_IXUSR)
    if metadata.st_gid == identities.worklink_gid:
        return bool(mode & stat.S_IXGRP)
    return bool(mode & stat.S_IXOTH)


def _permission_diagnostic(path: Path) -> dict[str, object] | None:
    identities = get_identities()
    absolute = Path(os.path.abspath(path))
    current = Path(absolute.anchor)
    diagnostic: dict[str, object] | None = None
    for part in absolute.parts[1:-1]:
        current /= part
        try:
            metadata = current.stat(follow_symlinks=False)
        except OSError:
            return diagnostic
        if stat.S_ISDIR(metadata.st_mode) and not _worker_can_search(metadata):
            diagnostic = {
                "path": redact_text(str(absolute)),
                "path_mode": f"0o{stat.S_IMODE(metadata.st_mode):03o}",
                "path_uid": metadata.st_uid,
                "path_gid": metadata.st_gid,
                "runner_effective_uid": identities.worklink_uid,
                "runner_effective_gid": identities.worklink_gid,
                "traversal_failed": redact_text(str(current)),
            }
    return diagnostic


def _permission_diagnostic_from_error(
    error: BaseException | bytes,
) -> dict[str, object] | None:
    path: str | None = None
    if isinstance(error, OSError) and error.errno == 13 and error.filename is not None:
        path = os.fsdecode(error.filename)
    elif isinstance(error, bytes):
        match = _PERMISSION_PATH_PATTERN.search(error)
        if match is not None:
            path = os.fsdecode(match.group("path"))
    if path is None or not os.path.isabs(path):
        return None
    return _permission_diagnostic(Path(path))


def _permission_refusal_message(diagnostic: dict[str, object]) -> str:
    fields = " ".join(f"{key}={value}" for key, value in diagnostic.items())
    return f"contained project test path permission denied: {fields}"


def _git_execution_context() -> str:
    identities = get_identities()
    return (
        "contained Git context: runner=worklink "
        f"uid={identities.worklink_uid} gid={identities.worklink_gid}; "
        # The repo-test checkout is owned by the RUNNER, not the controller, so a
        # repository's own provisioning can set modes on tracked files. Naming the
        # wrong owner here sends a reader after a permission problem they do not have.
        f"checkout_owner=worklink uid={identities.worklink_uid} "
        f"gid={identities.worklink_gid}; global_config=/dev/null; "
        "system_config=disabled; safe.directory=*"
    )


@dataclass(frozen=True)
class _PreparedProjectTest:
    checkout: ContainedCheckout
    root: Path
    scope: RepoPRActionScope | RetainedFactoryScope
    repository: str
    issue: int
    selectors: tuple[str, ...]
    selected: tuple[str, ...]
    legs: tuple[_ResolvedTestLeg, ...]
    paths_by_leg: tuple[tuple[str, ...], ...]
    widened_files_by_leg: tuple[tuple[str, ...], ...]
    nextest_selections_by_leg: tuple[tuple[_NextestSelection, ...], ...]
    nextest_legs: tuple[bool, ...]
    lease_environment: dict[str, str]
    command_source: str
    suite_name: str
    is_default: bool
    git_tools: RepoGitTools
    tested_head: str | None
    source_lease: PRCheckoutLease | None
    clean_snapshot: bool
    conflict_resolution: bool
    node_inventory: frozenset[str]
    scrubber: SensitiveMaterialScrubber
    local_slot: Any = None


def _test_step_passed(summary: Mapping[str, object]) -> bool:
    return summary["returncode"] == 0 and not (summary["timed_out"] or summary["output_limited"])


def _is_remediation_candidate(state: RepoReviewState | None) -> bool:
    if state is None or state.git_expected_head is None:
        return False
    scope = state.action_scope
    return (
        scope.event_type not in {"pr_mergeability_conflicting", "pr_mergeability_rebase"}
        and RepoPRAction.PUSH.value in scope.allowed_operations
        and state.git_expected_head != scope.observed_head_sha.lower()
    )


def _record_unavailable_suite(
    state: RepoReviewState | None, exc: ProjectTestRefusal, suite: str | None,
) -> None:
    if exc.code == "test_suite_unavailable" and _is_remediation_candidate(state):
        assert state is not None and suite is not None
        state._remediation_unavailable_lanes.add(suite)


def _report_ci_only_publication(state: RepoReviewState, result: dict[str, Any]) -> None:
    """Report the verification split only after the repaired head was published."""
    passed = sorted({
        suite for (suite, _), status in state._remediation_test_results.items()
        if status == "passed"
    })
    ci_only = sorted(state._remediation_unavailable_lanes.difference(passed))
    if not ci_only:
        return
    scope = state.action_scope
    evidence = {
        "head_sha": scope.observed_head_sha,
        "passed_locally": passed,
        "not_run_locally_no_suite": ci_only,
    }
    passed_text = ", ".join(f"`{suite}`" for suite in passed) or "none"
    ci_only_text = ", ".join(f"`{suite}`" for suite in ci_only)
    result["test_evidence"] = evidence
    result["publication_comment"] = (
        f"Published repair `{scope.observed_head_sha}`.\n\n"
        f"- Passed locally: {passed_text}\n"
        f"- Not run locally (no suite); hosted CI only: {ci_only_text}\n\n"
        "Review readiness waits for green hosted CI at this head."
    )
    from mimir.event_logger import log_event_sync

    try:
        log_event_sync(
            "pr_remediation_published_ci_only",
            repository=scope.canonical_repo, pull_request=scope.pr_number, **evidence,
        )
    except RuntimeError:
        # Standalone tool callers may not have a process event logger.
        pass


def _record_remediation_test(
    state: RepoReviewState | None, prepared: _PreparedProjectTest, result: ProjectTestResult | None,
) -> None:
    if not _is_remediation_candidate(state):
        return
    assert state is not None
    lease = prepared.source_lease
    if (
        lease is None or state.checkout_lease is not lease or not lease.is_active
        or state.git_expected_head != prepared.tested_head
    ):
        return
    key = (prepared.suite_name, tuple(sorted(prepared.selected)))
    if prepared.clean_snapshot and result is not None:
        if result.ok:
            state._remediation_test_results[key] = "passed"
            return
        if result.code == "tests_failed":
            state._remediation_test_results[key] = "failed"
            return
    if state._remediation_test_results.get(key) != "failed":
        state._remediation_test_results[key] = "incomplete"


async def _conflict_test_snapshot_matches(
    prepared: _PreparedProjectTest, state: RepoReviewState, *, strict: bool = False,
) -> bool:
    if not prepared.clean_snapshot or state.git_expected_head != prepared.tested_head:
        return False
    try:
        clean = await run_pr_trust_check(prepared.git_tools._clean_worktree_at, prepared.tested_head)
    except (GitRefusal, OSError, RuntimeError, ValueError):
        if strict:
            raise
        # A frozen job still has a result if its live checkout was reclaimed.
        return False
    return clean and state.git_expected_head == prepared.tested_head


def _repo_test_failure_detail(exc: BaseException, *, snapshot: bool = False) -> str:
    """Only host-owned categories, never exception messages or paths."""
    from mimir.contained_snapshot import SnapshotSourceChanged, SnapshotUnreadableEntry

    if isinstance(exc, FileNotFoundError):
        return "checkout_missing"
    # Raw permission errors also arise during worker execution, where the
    # existing path_permission_denied diagnostics must remain distinct.
    if isinstance(exc, SnapshotUnreadableEntry) or (
        snapshot and isinstance(exc, OSError) and exc.errno in (errno.EACCES, errno.EPERM)
    ):
        return "snapshot_unreadable_entry"
    if isinstance(exc, SnapshotSourceChanged):
        return "tree_changed_during_copy"
    return "other:" + re.sub(r"[^A-Za-z0-9_]", "_", type(exc).__name__)[:64]


_COMPILE_SCHEDULER_FAILURES = 0
_COMPILE_SCHEDULER_ALERT_AFTER = 3


async def _compile_scheduler_failed(
    exc: BaseException, scrubber: SensitiveMaterialScrubber, *, repository: str, issue: int,
) -> str:
    """Keep diagnosis safe for both the agent and the operator notification."""
    global _COMPILE_SCHEDULER_FAILURES
    _COMPILE_SCHEDULER_FAILURES += 1
    failures = _COMPILE_SCHEDULER_FAILURES
    # Redact BEFORE bounding, including credentials spanning the truncation edge.
    detail = " ".join(_redact_git_output(
        scrubber.scrub_text(f"{type(exc).__name__}: {exc}")
    ).split())[:512]
    await safe_log_event(
        "repo_test_scheduler_unavailable", detail=detail, failures=failures,
        repository=repository, pull_request=issue,
    )
    if failures % _COMPILE_SCHEDULER_ALERT_AFTER == 0:
        from mimir.tools.operator_alert import send_operator_notice

        try:
            delivered = await send_operator_notice(
                f"repo_test local compile scheduler unavailable after {failures} attempts: {detail}. "
                "Fresh connection/startup retries failed; inspect the scheduler socket owner, "
                "broker process and descriptor limits."
            )
        except Exception:
            delivered = False
        await safe_log_event(
            "repo_test_scheduler_operator_alert", detail=detail, failures=failures,
            delivered=bool(delivered), repository=repository, pull_request=issue,
        )
    return detail


class RepoProjectTests:
    """Execute the fixed project test command in a disposable contained checkout."""

    def __init__(
        self,
        review_state: RepoReviewState | None = None,
        *,
        retained_scope: RetainedFactoryScope | None = None,
        runner: ContainedRunner = execute_contained,
        checkout_factory: CheckoutFactory = create_repo_test_checkout,
        timeout: float | None = None,
        output_limit: int = _CAPTURE_BYTES,
    ) -> None:
        if (review_state is None) == (retained_scope is None):
            raise ValueError("exactly one repository scope is required")
        if (timeout is not None and timeout <= 0) or output_limit <= 0:
            raise ValueError("project test timeout and output limit must be positive")
        self._state = review_state
        self._retained_scope = retained_scope
        self._runner = runner
        self._checkout_factory = checkout_factory
        self._timeout = timeout
        self._output_limit = output_limit

    async def execute(
        self, selectors: tuple[str, ...] = (), *, suite: str | None = None,
        record_evidence: bool = True,
        job_checkpoint: Callable[..., None] | None = None,
    ) -> ProjectTestResult:
        prepared = await self.prepare(selectors, suite=suite)
        return await self.execute_prepared(
            prepared, record_evidence=record_evidence, job_checkpoint=job_checkpoint,
        )

    async def prepare(
        self, selectors: tuple[str, ...] = (), *, suite: str | None = None,
        execution_started: bool = True,
    ) -> _PreparedProjectTest:
        """Freeze all checkout-dependent inputs before a background job is published."""
        scope = (
            self._state.action_scope
            if self._state is not None else self._retained_scope
        )
        assert scope is not None
        retained = isinstance(scope, RetainedFactoryScope)
        source_lease = self._state.checkout_lease if not retained else None
        if not retained and RepoPRAction.TEST.value not in scope.allowed_operations:
            raise ProjectTestRefusal("scope_action_denied", "scope does not grant repo.test", execution_started=False)
        if (not retained and RepoPRAction.PR_REVIEW.value in scope.allowed_operations
                and RepoPRAction.PUSH.value not in scope.allowed_operations):
            home = os.environ.get("MIMIR_HOME", "").strip()
            if home:
                inventory = RepositoryInventory.load(Path(home) / "repositories.yaml")
                record = inventory.repository(scope.canonical_repo)
                policy = record.review_tests if record is not None else "full"
                if policy == "none":
                    raise ProjectTestRefusal(
                        "review_test_policy", "review_tests: none; CI is the validation surface for reviews",
                        execution_started=False,
                    )
                if policy == "targeted" and not selectors and (suite is None or suite == "default"):
                    raise ProjectTestRefusal(
                        "review_test_policy",
                        "review_tests: targeted; unscoped full repo_test runs are refused for reviews; "
                        "use diff-related selectors or a named suite and read pr_checks for full-suite CI evidence",
                        execution_started=False,
                    )
        try:
            lease_environment = heavy_lock_environment()
        except ValueError as exc:
            raise ProjectTestRefusal("heavy_lock_invalid", str(exc), execution_started=False) from None
        git_tools: RepoGitTools | None = None
        try:
            if retained:
                git_tools = RepoGitTools(
                    retained_scope=scope, runner=retained_factory_git_runner,
                )
            else:
                git_tools = await _check_review_checkout(scope, RepoGitTools, self._state)
                if not _review_only_scope(scope):
                    await run_pr_trust_check(git_tools._require_legacy_write)
            root = await run_pr_trust_check(git_tools.validated_checkout_root)
        except GitRefusal as exc:
            raise ProjectTestRefusal(
                exc.code,
                str(exc),
                execution_started=bool(
                    git_tools is not None and git_tools.execution_started
                ),
            ) from exc
        try:
            repository = scope.repository if retained else scope.canonical_repo
            issue = scope.issue_id if retained else scope.pr_number
            commands, configured_env, command_source, suite_name, is_default = _configured_command(
                repository, selectors, suite, root
            )
            selected = _validated_selectors(root, selectors, suite=suite_name)
            legs = (
                commands if commands and isinstance(commands[0], _ResolvedTestLeg)
                else (_ResolvedTestLeg(suite_name, commands, tuple(configured_env.items())),)
            )
            # Validate every fallback before the first leg can start.
            paths_by_leg = tuple(
                () if leg.is_setup else (
                    selected if selectors else _validated_selectors(root, leg.default_paths, suite=suite_name)
                )
                for leg in legs
            )
            nextest_legs = tuple(
                not leg.is_setup
                and Path(leg.command[0]).name == "cargo" and leg.command[1:3] == ("nextest", "run")
                for leg in legs
            )
            mapped_paths = []
            widened_files_by_leg = []
            nextest_selections_by_leg = []
            for nextest, paths in zip(nextest_legs, paths_by_leg):
                widened_files: list[str] = []
                selections: list[_NextestSelection] = []
                mapped_paths.append(
                    _nextest_selector_arguments(
                        root, paths, widened_files=widened_files, selections=selections,
                    )
                    if nextest and paths else paths
                )
                widened_files_by_leg.append(tuple(widened_files))
                nextest_selections_by_leg.append(tuple(selections))
            paths_by_leg = tuple(mapped_paths)
        except ProjectTestRefusal as exc:
            raise ProjectTestRefusal(
                exc.code,
                str(exc),
                execution_started=exc.execution_started,
                fixed_message=exc.fixed_message,
            ) from exc
        conflict_resolution = (
            not retained and not scope.pinned_review and scope.event_type == "pr_mergeability_conflicting"
        )
        tested_head = self._state.git_expected_head if not retained else None
        clean_snapshot = (
            (retained or not (
                conflict_resolution or self._state.remerge_needs_test
                or _is_remediation_candidate(self._state)
            ))
            or await run_pr_trust_check(git_tools._clean_worktree_at, tested_head)
        )
        # Capture controller source before any worker/plugin can execute.
        node_inventory = await asyncio.to_thread(pytest_node_inventory, root)
        remember_node_inventory(root, scope.scope_id, node_inventory)
        scrubber = SensitiveMaterialScrubber(
            checkout=root,
            source_paths=(os.environ.get("MIMIR_HOME", ""),),
        )
        try:
            home = os.environ.get("MIMIR_HOME", "").strip()
            record = (
                RepositoryInventory.load(Path(home) / "repositories.yaml").repository(repository)
                if home else None
            )
            checkout_arguments = {
                "scope_id": scope.scope_id,
                "pr_number": issue,
                "known_sensitive": (),
                "shared_execution": True,
                "build_output_dirs": tuple(os.fsencode(name) for name in (
                    record.build_output_dirs if record else ("target", "node_modules")
                )),
            }
            if retained:
                checkout_arguments.update(
                    excluded_prefixes=(b".factory",),
                    source_git_runner=retained_factory_subprocess_runner,
                    bundle_provider=retained_factory_snapshot_bundle,
                )
            checkout = await _checkout_io(
                lambda: self._checkout_factory(root, **checkout_arguments),
                discard=lambda created: created.close(),
            )
        except SnapshotCredentialsRefused as exc:
            await safe_log_event(
                "repo_test_containment_refused",
                reason_code="snapshot_credentials",
                detail=_repo_test_failure_detail(exc),
                repository=repository,
                pull_request=issue,
            )
            raise ProjectTestRefusal(
                "test_snapshot_credentials_refused",
                "project test snapshot contains credential-like material",
                execution_started=execution_started,
                fixed_message=True,
                detail=_repo_test_failure_detail(exc),
            ) from exc
        except SnapshotEmbeddedRepository as exc:
            # Distinct from the generic branch below on purpose: this one is an
            # ordinary tree layout, not a broken snapshot, and the fix is to point
            # at a tree without a nested checkout. Folded into "unavailable" it
            # reads as a fault in the containment path itself.
            await safe_log_event(
                "repo_test_containment_refused",
                reason_code="snapshot_embedded_repository",
                detail=_repo_test_failure_detail(exc),
                repository=repository,
                pull_request=issue,
            )
            raise ProjectTestRefusal(
                "test_snapshot_embedded_repository",
                "project test snapshot source contains an embedded Git repository",
                execution_started=execution_started,
                fixed_message=True,
                detail=_repo_test_failure_detail(exc),
            ) from exc
        except (ContainedSnapshotError, OSError, RuntimeError, ValueError) as exc:
            await safe_log_event(
                "repo_test_containment_refused",
                reason_code="snapshot_unavailable",
                detail=_repo_test_failure_detail(exc, snapshot=True),
                repository=repository,
                pull_request=issue,
            )
            raise ProjectTestRefusal(
                "test_snapshot_unavailable",
                "project test snapshot is unavailable",
                execution_started=execution_started,
                fixed_message=True,
                detail=_repo_test_failure_detail(exc, snapshot=True),
            ) from exc

        local_slot = None
        if _focused_rust(selected, legs):
            from .worklink.jobs import _connect_job_slot, local_job_key

            global _COMPILE_SCHEDULER_FAILURES
            try:
                local_slot = await _connect_job_slot(local_job_key(), legs[0].tier)
            except (asyncio.CancelledError, RuntimeError):
                await _checkout_io(checkout.close)
                raise
            except (OSError, ValueError) as exc:
                scrubber.add_path(checkout.path)
                try:
                    detail = await _compile_scheduler_failed(
                        exc, scrubber, repository=repository, issue=issue,
                    )
                finally:
                    await _checkout_io(checkout.close)
                raise ProjectTestRefusal(
                    "test_scheduler_unavailable",
                    "local compile scheduler unavailable; retry: a fresh scheduler connection "
                    "is initialized on each attempt; persistent failures alert the operator "
                    f"after {_COMPILE_SCHEDULER_ALERT_AFTER} attempts",
                    execution_started=False, fixed_message=True, detail=detail,
                ) from exc
            else:
                _COMPILE_SCHEDULER_FAILURES = 0
        return _PreparedProjectTest(
            checkout, root, scope, repository, issue, selectors, selected, legs,
            paths_by_leg, tuple(widened_files_by_leg), tuple(nextest_selections_by_leg),
            nextest_legs, lease_environment,
            command_source, suite_name, is_default, git_tools, tested_head, source_lease,
            clean_snapshot, conflict_resolution, node_inventory, scrubber, local_slot,
        )

    async def execute_prepared(
        self, prepared: _PreparedProjectTest, *, record_evidence: bool = True,
        job_checkpoint: Callable[..., None] | None = None,
        close_checkout: bool = True,
        retain_failure_logs: bool = True,
        reused_legs: frozenset[str] = frozenset(),
    ) -> ProjectTestResult:
        closed = False

        async def close() -> None:
            nonlocal closed
            if close_checkout and not closed:
                closed = True
                await self.close_prepared(prepared)

        if record_evidence:
            _record_remediation_test(self._state, prepared, None)
        try:
            result = await self._execute_prepared(
                prepared, record_evidence=record_evidence, job_checkpoint=job_checkpoint,
                close=close, retain_failure_logs=retain_failure_logs, reused_legs=reused_legs,
            )
        finally:
            # Also covers configuration failures before the first worker.
            await close()
        if record_evidence:
            _record_remediation_test(self._state, prepared, result)
        if record_evidence and result.full_suite_evidence:
            assert self._state is not None
            head = self._state.git_expected_head
            if head is None:
                raise ProjectTestRefusal(
                    "inactive_checkout", "the checkout has no current HEAD",
                    execution_started=True, fixed_message=True,
                )
            await _check_review_checkout(
                prepared.scope, self._state.record_full_test, prepared.scope.scope_id, head,
            )
        if record_evidence and result.remerge_test_evidence:
            await _check_review_checkout(
                prepared.scope, self._state.record_remerge_test, prepared.scope.scope_id, prepared.tested_head,
            )
        return result

    async def close_prepared(
        self, prepared: _PreparedProjectTest, *, execution_started: bool = True,
    ) -> None:
        try:
            await _checkout_io(prepared.checkout.close)
        except asyncio.CancelledError:
            # The checkout is closed; a cancelled caller must not keep its slot.
            if prepared.local_slot is not None:
                prepared.local_slot.close()
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            detail = _repo_test_failure_detail(exc)
            await safe_log_event(
                "repo_test_containment_refused", reason_code="cleanup_failed",
                detail=detail, repository=prepared.repository, pull_request=prepared.issue,
            )
            raise ProjectTestRefusal(
                "test_snapshot_cleanup_failed", "project test snapshot cleanup failed",
                execution_started=execution_started, fixed_message=True, detail=detail,
            ) from exc
        else:
            if prepared.local_slot is not None:
                prepared.local_slot.close()

    async def _execute_prepared(
        self, prepared: _PreparedProjectTest, *, record_evidence: bool,
        job_checkpoint: Callable[..., None] | None,
        close: Callable[[], Awaitable[None]],
        retain_failure_logs: bool,
        reused_legs: frozenset[str],
    ) -> ProjectTestResult:
        checkout, root, scope = prepared.checkout, prepared.root, prepared.scope
        repository, issue = prepared.repository, prepared.issue
        selectors, selected = prepared.selectors, prepared.selected
        legs, paths_by_leg = prepared.legs, prepared.paths_by_leg
        nextest_legs, lease_environment = prepared.nextest_legs, prepared.lease_environment
        command_source, suite_name = prepared.command_source, prepared.suite_name
        node_inventory, scrubber = prepared.node_inventory, prepared.scrubber
        retained = isinstance(scope, RetainedFactoryScope)
        scrubber.add_path(checkout.path)
        # Focused Rust uses the same local slots as builders, not a host lease.
        # Other toolchains and selector-free/full runs retain their lease.
        focused_rust = _focused_rust(selected, legs)
        lease_wrapper = None
        if lease_environment and not focused_rust:
            # executor.sh installs these together, outside the checkout and
            # owned by root. Prefer them even when a checkout ships a wrapper.
            installed_wrapper = Path(PYTEST_GUARD_ROOT) / "heavy_run.sh"
            missing = [
                str(path) for path in (installed_wrapper, installed_wrapper.with_suffix(".py"))
                if not path.is_file() or path.resolve() != path
            ]
            if not missing:
                lease_wrapper = str(installed_wrapper)
            elif (checkout.path / "scripts/heavy_run.sh").is_file():
                lease_wrapper = "./scripts/heavy_run.sh"
            else:
                from mimir.tools.operator_alert import send_operator_notice

                message = (
                    "repo_test refused to run without the configured heavy-run lease: "
                    f"deployment helper unavailable at {', '.join(missing)} and no checkout wrapper. "
                    "Restore the executor image's lease helper and retry."
                )
                log.warning("%s (%s #%s)", message, repository, issue)
                await safe_log_event(
                    "repo_test_lease_warning", reason_code="wrapper_missing", level="warning",
                    missing_helpers=missing, repository=repository, pull_request=issue,
                )
                try:
                    await send_operator_notice(message)
                except Exception:
                    log.warning("repo_test could not deliver the heavy-run lease operator notice")
                raise ProjectTestRefusal(
                    "repo_test_lease_helper_missing", message, execution_started=False,
                )
        prepared_legs = []
        sweep_repo_test_outputs(Path(os.environ["MIMIR_HOME"]))
        lease = None if retained else self._state.checkout_lease
        for leg, selections in zip(legs, prepared.nextest_selections_by_leg):
            identifier = str(uuid.uuid4())
            stdout_path, stderr_path, stdout_relative, stderr_relative = _live_output_paths(
                os.environ["MIMIR_HOME"], identifier,
                _repo_test_output_owner(lease) if isinstance(lease, PRCheckoutLease) else None,
            )
            command = _remap_command(root, leg.command)
            environment = base_worker_environment(identifier)
            if focused_rust:
                for name in lease_environment:
                    environment.pop(name, None)
            environment.update(leg.env)
            if selections:
                # Keep nextest's per-test completion records even for quiet
                # profiles, without including captured output from passing tests.
                environment["NEXTEST_STATUS_LEVEL"] = "pass"
                environment["NEXTEST_SUCCESS_OUTPUT"] = "never"
            environment.pop("HOME", None)
            environment.update({
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "safe.directory",
                "GIT_CONFIG_VALUE_0": "*",
            })
            if Path(command[0]).name == "uv":
                # Disable ambient uv config above the fd-entered checkout.
                environment["UV_NO_CONFIG"] = "1"
                environment.setdefault("UV_CACHE_DIR", f'{environment["XDG_CACHE_HOME"]}/uv')
            if lease_wrapper is not None:
                # Each wrapper acquires with the operator's validated lease
                # settings, including the tier and optional exclusivity class.
                environment.update(lease_environment)
                environment.setdefault("MIMIR_HEAVY_TIER", "medium")
                environment.setdefault("MIMIR_HEAVY_LOCK_TIMEOUT", str(_LEASE_TIMEOUT_SECONDS))
                for name in ("MIMIR_HEAVY_TIMEOUT_TOOL", "MIMIR_HEAVY_GTIMEOUT"):
                    if name in os.environ:
                        value = os.environ[name]
                        # A relative override with a slash resolves in the
                        # worker's checkout, before the lease is acquired.
                        if "/" in value and not Path(value).is_absolute():
                            raise ProjectTestRefusal(
                                "test_config_invalid", f"{name} must be a tool name or an absolute path",
                                execution_started=False,
                            )
                        environment[name] = value
            if any(scrubber.contains_sensitive(value) for value in (*command, *environment.values())):
                raise ProjectTestRefusal(
                    "test_config_invalid", "project test command or environment contains a controller path",
                    execution_started=True, fixed_message=True,
                )
            prepared_legs.append((command, environment, identifier, stdout_path, stderr_path,
                                  stdout_relative, stderr_relative, selections))
        result: CollectedExecutionResult | None = None
        total_oom_killed = 0
        leg_summaries: list[dict[str, object]] = []
        setup_summaries: list[dict[str, object]] = []
        reported_command: tuple[str, ...] = ()
        command_args_omitted = 0
        deadline: float | None = None
        independent_deadlines = not selectors and sum(not leg.is_setup for leg in legs) > 1
        try:
            if focused_rust:
                # Admission precedes the first leg and its timeout budget. Hold
                # the slot across all legs, until contained cleanup completes.
                await prepared.local_slot.acquire(job_checkpoint)
            for leg_index, (leg, paths, widened_files, prepared_leg) in enumerate(zip(
                legs, paths_by_leg, prepared.widened_files_by_leg, prepared_legs,
            )):
                if not leg.is_setup and leg.name in reused_legs:
                    continue
                (command, environment, identifier, stdout_path, stderr_path,
                 stdout_relative, stderr_relative, selections) = prepared_leg
                executed_argv: tuple[str, ...] = ()
                keep_output = False
                leg_oom_killed = 0
                try:
                    try:
                        # Setup and selector-free multi-leg runs get fresh
                        # budgets. Focused legs share a run-only deadline.
                        limit = self._timeout if self._timeout is not None else leg.timeout_s
                        if leg.is_setup or independent_deadlines:
                            remaining = limit
                        elif deadline is None:
                            remaining = limit
                            deadline = time.monotonic() + remaining
                        else:
                            remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            # Never launch another worker with an expired budget.
                            result = CollectedExecutionResult(None, b"", b"", True, False, 0, 0)
                        else:
                            argv = (*command, *paths)
                            executed_argv = argv
                            wait_timeout = remaining
                            if lease_wrapper is not None:
                                argv = _lease_test_command(
                                    argv, environment, identifier, remaining, wrapper=lease_wrapper,
                                )
                                # Leave room for the helper's queue+run bound and
                                # both timeout tools' termination grace periods.
                                wait_timeout += (
                                    int(environment["MIMIR_HEAVY_LOCK_TIMEOUT"])
                                    + 2 * _LEASE_KILL_GRACE_SECONDS
                                )
                            launched = time.monotonic()
                            if job_checkpoint is not None:
                                job_checkpoint(worker=identifier)
                            oom_before = read_oom_kill()
                            result = await self._runner(
                                argv, checkout.capability, environment, (),
                                identifier=identifier, timeout_s=wait_timeout,
                                stdout_limit=self._output_limit, stderr_limit=self._output_limit,
                                scrubber=scrubber,
                                stdout_path=stdout_path if retain_failure_logs else None,
                                stderr_path=stderr_path if retain_failure_logs else None,
                            )
                            leg_oom_killed = oom_kill_delta(oom_before)
                            total_oom_killed += leg_oom_killed
                            if lease_wrapper is not None:
                                result, queued = _lease_test_result(
                                    result, identifier, launched, time.monotonic(),
                                )
                                if not leg.is_setup and deadline is not None:
                                    deadline += queued
                    except ProjectTestRefusal:
                        raise
                    except StaleWorkerExecutorError as exc:
                        await safe_log_event(
                            "repo_test_containment_refused", reason_code="stale_root_executor",
                            detail=_repo_test_failure_detail(exc),
                            repository=repository, pull_request=issue,
                        )
                        raise ProjectTestRefusal(
                            "test_stale_root_executor", str(exc), execution_started=True,
                            detail=_repo_test_failure_detail(exc),
                        ) from exc
                    except (OSError, RuntimeError, ValueError) as exc:
                        diagnostic = _permission_diagnostic_from_error(exc)
                        if diagnostic is not None:
                            await safe_log_event(
                                "repo_test_containment_refused", reason_code="path_permission_denied",
                                detail=_repo_test_failure_detail(exc),
                                repository=repository, pull_request=issue, **diagnostic,
                            )
                            raise ProjectTestRefusal(
                                "test_path_permission_denied", _permission_refusal_message(diagnostic),
                                execution_started=True, detail=_repo_test_failure_detail(exc),
                            ) from exc
                        await safe_log_event(
                            "repo_test_containment_refused", reason_code="containment_unavailable",
                            detail=_repo_test_failure_detail(exc),
                            repository=repository, pull_request=issue,
                        )
                        raise ProjectTestRefusal(
                            "test_containment_unavailable", "contained project test execution is unavailable",
                            execution_started=True, fixed_message=True,
                            detail=_repo_test_failure_detail(exc),
                        ) from exc
                    if not leg.is_setup and result.exit_code not in {None, 0}:
                        diagnostic = _permission_diagnostic_from_error(result.stderr)
                        if diagnostic is not None:
                            await safe_log_event(
                                "repo_test_containment_refused", reason_code="path_permission_denied",
                                detail="other:PermissionError",
                                repository=repository, pull_request=issue, **diagnostic,
                            )
                            raise ProjectTestRefusal(
                                "test_path_permission_denied", _permission_refusal_message(diagnostic),
                                execution_started=True, detail="other:PermissionError",
                            )
                    if widened_files:
                        notice = "Rust selectors widened to whole-package scope: " + ", ".join(widened_files) + "\n"
                        result = replace(result, stderr=notice.encode() + result.stderr)
                    selector_failure = ""
                    if selections and result.exit_code in (0, 4) and not (result.timed_out or result.output_overflow):
                        # Exit 4 means the whole union was empty. For a successful
                        # exit, each arm needs its own evidence, even if a widened
                        # arm from the same package subsumed it in the run filter.
                        passed = _nextest_passed_tests(result.stderr) if result.exit_code == 0 else set()
                        unmatched = [
                            selector for selector, selection in zip(
                                selectors or leg.default_paths, selections, strict=True,
                            )
                            if not any(selection.matches(binary_id, name) for binary_id, name in passed)
                        ]
                        if unmatched:
                            selector_failure = "No tests matched the selectors: " + ", ".join(unmatched)
                            result = replace(result, stderr=selector_failure.encode() + b"\n" + result.stderr)
                    killed_signal = _test_killed_signal(result)
                    failed = bool(selector_failure) or result.exit_code != 0 or result.timed_out or result.output_overflow
                    if failed and retain_failure_logs:
                        # read_file refuses a log that is too large for its secret scan.
                        capture_limit = min(self._output_limit, _CAPTURE_BYTES, SECRET_SCAN_LIMIT_BYTES - 1)
                        _retain_live_output(
                            stdout_path, result.stdout, scrubber, capture_limit,
                            result.stdout_dropped_bytes,
                        )
                        _retain_live_output(
                            stderr_path, result.stderr, scrubber, capture_limit,
                            result.stderr_dropped_bytes,
                        )
                        if isinstance(lease, PRCheckoutLease):
                            for output_path in (stdout_path, stderr_path):
                                register_repo_test_output(output_path, self._state.action_scope.scope_id, lease.path)
                        keep_output = True
                    diagnostics = (
                        _failure_diagnostics(result.stdout, result.stderr, scrubber)
                        if result.exit_code != 0 or result.timed_out or result.output_overflow else ""
                    )
                    summaries = setup_summaries if leg.is_setup else leg_summaries
                    cache_active = environment.get("RUSTC_WRAPPER") == _SCCACHE_WRAPPER
                    cache_cause = _sccache_fallback_cause(result.stderr, scrubber) if cache_active else None
                    summaries.append({
                        "name": leg.name, "returncode": result.exit_code,
                        "timed_out": result.timed_out, "output_limited": result.output_overflow,
                        "timeout_s": limit,
                        "pytest_summary": None if leg.is_setup else _pytest_terminal_summary(result.stdout),
                        "failing_node_ids": (
                            (pytest_failure_summary(result.stdout, node_inventory) or {})
                            if not leg.is_setup and killed_signal is None else {}
                        ).get("failing", [])[:_RETURN_FAILING_NODES],
                        "stdout": _safe_output(result.stdout, scrubber, _RETURN_STDOUT_CHARS)[0],
                        "stderr": _safe_stderr_output(result.stderr, scrubber, _RETURN_STDERR_CHARS)[0],
                        "diagnostics": diagnostics,
                        "signal": killed_signal,
                        "stdout_path": stdout_relative if keep_output else "",
                        "stderr_path": stderr_relative if keep_output else "",
                        **oom_report(leg_oom_killed, diagnostics=diagnostics),
                    })
                    if cache_cause is not None:
                        summaries[-1].update(cache="fallback", cache_cause=cache_cause)
                    if not leg.is_setup:
                        leg_command, omitted = _reported_test_argv(executed_argv, len(command), scrubber)
                        summaries[-1].update(command=leg_command, command_args_omitted=omitted)
                        if executed_argv:
                            reported_command, command_args_omitted = leg_command, omitted
                    if failed:
                        break
                finally:
                    if retain_failure_logs and not keep_output:
                        _remove_live_output(stdout_path, stderr_path)
        finally:
            # Preserve the synchronous path's cleanup-before-evidence ordering.
            await close()

        assert result is not None

        stdout, stdout_return_dropped = _safe_output(result.stdout, scrubber, _RETURN_STDOUT_CHARS)
        stderr, stderr_return_dropped = _safe_stderr_output(result.stderr, scrubber, _RETURN_STDERR_CHARS)
        summary = _pytest_terminal_summary(result.stdout)
        failure_summary = (
            pytest_failure_summary(result.stdout, node_inventory)
            if result.exit_code not in {None, 0} and not result.output_overflow and not result.timed_out
            else None
        )
        result_fields = {
            "command": command if leg.is_setup else reported_command,
            "command_args_omitted": command_args_omitted,
            "command_source": command_source,
            "suite": suite_name,
            "timeout_s": limit,
            "ci_gated": leg.ci_gated,
            "oom_killed": total_oom_killed or None,
            "diagnostics": diagnostics,
            "output_limited": result.output_overflow or bool(stdout_return_dropped or stderr_return_dropped),
            "stdout_dropped_bytes": result.stdout_dropped_bytes,
            "stderr_dropped_bytes": result.stderr_dropped_bytes,
            "stdout_return_dropped_bytes": stdout_return_dropped,
            "stderr_return_dropped_bytes": stderr_return_dropped,
            "stdout_path": stdout_relative if keep_output else "",
            "stderr_path": stderr_relative if keep_output else "",
        }
        parsed = {
            "pytest_summary": summary,
            "failing_node_ids": (failure_summary["failing"][:_RETURN_FAILING_NODES]
                                  if failure_summary is not None else []),
        }
        setup_report = {
            "setup": tuple(setup_summaries),
            "failed_setup": leg.name if leg.is_setup else None,
        }
        if total_oom_killed:
            result_fields["diagnostics"] = oom_report(
                total_oom_killed, diagnostics=diagnostics,
            )["diagnostics"]
            if (leg_oom_killed and not _has_causal_failure_diagnostic(diagnostics)
                    and (result.exit_code != 0 or result.timed_out or result.output_overflow)):
                return ProjectTestResult(
                    False, "test_oom", result.exit_code, stdout, stderr,
                    **result_fields, **setup_report,
                    legs=tuple(leg_summaries),
                    failed_leg=None if leg.is_setup else leg.name,
                    failure_summary={"message": result_fields["diagnostics"]},
                    hint=OOM_REMEDIATION, git_context=_git_execution_context(),
                )
        if leg.is_setup:
            # Setup is never test evidence, even if its output resembles a test footer.
            return ProjectTestResult(
                False, "test_setup_failed", result.exit_code, stdout, stderr,
                **result_fields, **setup_report,
                legs=tuple(leg_summaries), git_context=_git_execution_context(),
            )
        leg_report = {"legs": tuple(leg_summaries), "failed_leg": (
            leg.name if failed else None
        ), **setup_report}
        killed_signal = _test_killed_signal(result)
        if killed_signal is not None:
            return ProjectTestResult(
                False, "test_killed", result.exit_code, stdout, stderr,
                **result_fields, **leg_report,
                signal=killed_signal,
                hint="Check if memory pressure killed the runner or this repair caused the signal. "
                     "Check the shared per-home compile concurrency bound (medium: one of two "
                     "slots; large: both slots) if memory pressure is suspected.",
                git_context=_git_execution_context(),
            )
        if result.timed_out:
            if independent_deadlines:
                progress, observed_failure = _test_deadline_observations(result)
                deadline_only = (
                    result.exit_code in {None, 124, 137, 143, -signal.SIGKILL, -signal.SIGTERM}
                    and not observed_failure
                    and not total_oom_killed
                    and not (result.output_overflow or result.stdout_dropped_bytes or result.stderr_dropped_bytes)
                )
                progress_text = f"last reported progress: {progress}%" if progress is not None else "progress unknown"
                return ProjectTestResult(
                    False, "leg_deadline_exceeded", None, stdout, stderr,
                    **result_fields, **parsed, **leg_report,
                    git_context=_git_execution_context(), progress_percent=progress,
                    deadline_only=deadline_only,
                    hint=f"{leg.name} exceeded its {limit:g}s deadline ({progress_text}).",
                )
            compile_timeout = _rust_compile_timeout(selected, leg, result)
            tests_started = _test_runner_started(result)
            hint = (
                f"tests started or test progress is unknown and did not finish within {limit:g}s; "
                "a test may hang; investigate before relying on CI."
                if tests_started else
                f"this lane could not complete within {limit:g}s; it is not a failed check. "
                "Raise the suite's `timeout_s`, or rely on hosted CI for this lane, "
                "if operator guidance allows."
            )
            if compile_timeout:
                cache_status = "active (wrapper enabled)" if cache_active else "inactive"
                if cache_cause is not None:
                    cache_status = "inactive (wrapper reported compiler fallback)"
                hint = (
                    f"Rust compile phase timed out before any test output within {limit:g}s; sccache {cache_status}. "
                    "This is incomplete validation, not a test failure. Re-run the same focused "
                    "repo_test; with sccache active, completed compilations warm the persistent "
                    "cache on this run. Scoped tests must pass before publication."
                )
            return ProjectTestResult(
                False, "test_timeout", None, stdout, stderr,
                **result_fields, **parsed, **leg_report,
                git_context=_git_execution_context(),
                timeout_phase="compile" if compile_timeout else ("test" if tests_started else "unknown"),
                hint=hint,
            )
        if selector_failure:
            if any(
                (path := selector.partition("::")[0]).startswith(("src/", "crates/"))
                and "/src/" in f"/{path}" and not path.endswith("/lib.rs")
                for selector in unmatched
            ):
                stderr += (
                    "\nThe derived module path matched no tests; #[path]-mounted modules may use a different path. "
                    "Select library tests by full test path using src/lib.rs::<module::path::test_name> "
                    "(prefix crates/<crate>/ for workspace members), using the failing test names CI reports.\n"
                )
            return ProjectTestResult(
                False, "test_selector_matched_nothing", result.exit_code, stdout, stderr,
                **result_fields, **parsed, **leg_report,
                hint=redact_text(scrubber.scrub_text(selector_failure)), git_context=_git_execution_context(),
            )
        if result.exit_code != 0 or result.output_overflow:
            if nextest_legs[leg_index] and result.exit_code == 4:
                stderr = "No tests matched the selectors (cargo nextest exit 4).\n" + stderr
            code = "tests_failed"
            if result.output_overflow:
                # Preserve the exit distinction without treating truncated evidence
                # as a pass, even when the child managed to exit successfully.
                code = "test_output_overflow" if result.exit_code == 0 else "tests_failed_output_overflow"
            return ProjectTestResult(
                False, code, result.exit_code, stdout, stderr,
                **result_fields, **parsed, **leg_report,
                git_context=_git_execution_context(),
                failure_summary=(failure_summary if code == "tests_failed" else None),
            )
        # A non-default suite must not satisfy the existing default-test push gate.
        # This controller-computed qualification is shared by synchronous and
        # asynchronous publication. Plugin names are not part of the contract:
        # every configured default-suite leg must actually complete successfully.
        summaries = (*setup_summaries, *leg_summaries)
        all_legs_passed = (
            tuple(summary["name"] for summary in summaries) == tuple(
                leg.name for leg in legs if leg.is_setup or leg.name not in reused_legs
            )
            and all(_test_step_passed(summary) for summary in summaries)
        )
        remerge_needs_test = not retained and self._state.remerge_needs_test
        snapshot_matches = (
            not (prepared.conflict_resolution or remerge_needs_test)
            or await _conflict_test_snapshot_matches(prepared, self._state, strict=record_evidence)
        )
        full_suite_evidence = (
            not retained and not selectors and prepared.is_default
            and all_legs_passed and snapshot_matches
        )
        return ProjectTestResult(
            True, "tests_passed", 0, stdout, stderr,
            **result_fields, **parsed, **leg_report, git_context=_git_execution_context(),
            full_suite_evidence=full_suite_evidence,
            remerge_test_evidence=(
                remerge_needs_test and (bool(selectors) or not prepared.is_default)
                and all_legs_passed and snapshot_matches
            ),
        )

# Model-facing repository tools
import logging
import base64
from contextlib import ExitStack, asynccontextmanager, nullcontext, suppress
from dataclasses import asdict
from functools import wraps
import os
import re
import stat
from pathlib import Path
from typing import Any, Literal

from langchain.tools import ToolRuntime
from langchain_core.tools import StructuredTool, ToolException, tool
from langchain_core.tools.base import create_schema_from_function

from mimir.models import AuthContext, SourceLabel
from .policy import RepoReviewState, RetainedFactoryScope





log = logging.getLogger(__name__)


@asynccontextmanager
async def _hold_pr_checkout_lease_async(lease: PRCheckoutLease) -> AsyncIterator[PRCheckoutLease]:
    with ExitStack() as stack:
        await run_pr_trust_check(stack.enter_context, hold_pr_checkout_lease(lease))
        yield lease


_GIT_BINDING_REFUSAL_CODES = frozenset({
    "cross_pr_checkout",
    "inactive_checkout",
    "invalid_checkout",
    "invalid_scope",
})
_CONTENT_FREE_GIT_REFUSALS = {
    "inactive_checkout": frozenset({"an active matching checkout lease is required"}),
    "invalid_checkout": frozenset({
        "retained checkout is unavailable", "retained checkout identity is invalid",
        "checkout lease may not be a symlink", "checkout lease path is unavailable",
        "checkout lease escapes its server root",
    }),
    "invalid_scope": frozenset({
        "scope head is not a full commit id", "scope base is not a full commit id",
        "scope destination is not a branch ref", "scope base is not a branch ref",
        "scope remote is not server-bound origin",
    }),
    "scope_action_denied": frozenset({
        "retained factory scope does not grant this repository operation",
    }),
}
_REPOSITORY_AUTHORIZATION_REFUSED = "repository_authorization_refused"
_REPOSITORY_BINDING_INVALID = "repository_binding_invalid"
_REPOSITORY_GIT_FAILED = "repository_git_failed"
_FIXED_TEST_REFUSALS = {
    "test_snapshot_unavailable": frozenset({"project test snapshot is unavailable"}),
    "test_containment_unavailable": frozenset({"contained project test execution is unavailable"}),
    "test_snapshot_cleanup_failed": frozenset({"project test snapshot cleanup failed"}),
    "test_config_invalid": frozenset({
        "project test command is invalid", "invalid env unset directive",
        "test runner is missing",
        "project test command or environment contains a controller path",
    }),
    "test_snapshot_credentials_refused": frozenset({
        "project test snapshot contains credential-like material",
    }),
    "test_snapshot_embedded_repository": frozenset({
        "project test snapshot source contains an embedded Git repository",
    }),
    "inactive_checkout": frozenset({"the checkout has no current HEAD"}),
}
_SUMMARY_SELECTOR = re.compile(r"[A-Za-z0-9._/,:+=-]{1,256}", re.ASCII)
_SUMMARY_SUITE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", re.ASCII)
_SUMMARY_HEAD = re.compile(r"[0-9a-f]{40,64}", re.ASCII)


def _tool_refusal(
    message: str,
    exc: BaseException,
    *,
    execution_started: bool = True,
) -> ToolException:
    """Preserve pre-execution policy refusals without downgrading execution faults."""
    if isinstance(exc, ToolPolicyRefusal) and not execution_started:
        return ToolPolicyRefusal(message)
    if not execution_started and isinstance(exc, (GitRefusal, ProjectTestRefusal)):
        return ToolPolicyRefusal(message)
    return ToolException(message)


def _state(
    runtime: ToolRuntime[AuthContext] | None,
    repository: str,
    pull_request: int,
) -> RepoReviewState:
    from .forge import resolve_review_state

    try:
        return resolve_review_state(runtime, repository, pull_request)
    except ToolException as exc:
        detail = str(exc).removeprefix("pull-request operation rejected: ")
        message = f"repository operation rejected: {detail}"
        raise _tool_refusal(message, exc) from exc


def _retained_scope(
    runtime: ToolRuntime[AuthContext] | None,
    repository: str,
    issue: int,
) -> RetainedFactoryScope | None:
    context = getattr(runtime, "context", None) if runtime is not None else None
    scope = getattr(context, "retained_factory_scope", None)
    if not isinstance(scope, RetainedFactoryScope):
        return None
    if scope.repository != repository or scope.issue_id != issue:
        return None
    return scope


def _publish_retained_result(
    runtime: ToolRuntime[AuthContext] | None, scope: RetainedFactoryScope,
) -> None:
    from mimir.access_control import publish_protected_result

    context = getattr(runtime, "context", None) if runtime is not None else None
    principal = getattr(context, "canonical_principal", None)
    if getattr(context, "is_service", False) and principal:
        principal = f"service:{principal}"
    publish_protected_result((SourceLabel(
        principal=principal,
        domain="repository",
        resource_id=(
            f"{scope.repository}#issue/{scope.issue_id}"
            f"@retained/{scope.scope_id}"
        ),
        bridge_instance="worklink",
        sensitivity="internal",
        authorized_principals=frozenset({principal}) if principal else frozenset(),
        source_kind="protected_tool",
        integrity="trusted",
        integrity_effect="active_ingest",
    ),))


def _retained_result(
    runtime: ToolRuntime[AuthContext] | None,
    scope: RetainedFactoryScope,
    result: dict[str, Any],
) -> dict[str, Any]:
    _publish_retained_result(runtime, scope)
    result["provenance"] = {
        "kind": "retained_factory_scope",
        "scope_id": scope.scope_id,
        "repository": scope.repository,
        "issue_id": scope.issue_id,
        "run_id": scope.run_id,
    }
    return result


def _retained_refusal(operation: str) -> ToolPolicyRefusal:
    return ToolPolicyRefusal(
        f"repository operation rejected: retained factory scope does not grant {operation}"
    )


def _publish_attested_lease_result(
    runtime: ToolRuntime[AuthContext] | None,
    state: RepoReviewState,
    *, tool_name: str | None = None,
) -> None:
    """Publish provenance; a pinned result must not escape failed attestation."""
    from mimir.access_control import (
        log_pr_checkout_lease_attestation_refused, pr_checkout_lease_attestation,
    )

    scope = state.action_scope
    context = getattr(runtime, "context", None) if runtime is not None else None

    def refuse(reason: str) -> None:
        log_pr_checkout_lease_attestation_refused(context, scope, reason)
        if scope.pinned_review:
            invalidate_pinned_review(context, scope)
            raise LeaseAttestationRefusal(reason)

    if context is None:
        if scope.pinned_review:
            refuse("no_author_trust")
        return
    from mimir.access_control import _github_repo_from_remote

    # The failed command may contain remote server text. Bind that text to our
    # origin and the exact allowed refs before inheriting the lease verdict.
    # The lease predicate itself pins the original head independently of the
    # base branch; local descendants retain their separate lineage checks.
    if (
        scope.head_remote != "origin"
        or (scope.head_repo != scope.canonical_repo and not scope.pinned_review)
        or (_github_repo_from_remote(scope.canonical_origin) or "").casefold() != scope.canonical_repo.casefold()
        or not scope.destination_ref.startswith("refs/heads/")
        or scope.destination_ref != f"refs/heads/{scope.head_ref}"
        or scope.checkout_ref not in (None, f"refs/pull/{scope.pr_number}/head")
    ):
        if scope.pinned_review:
            refuse("checkout_state_mismatch")
        return
    if (not scope.pinned_review and tool_name in {"repo_status", "repo_unmerged"}
            and state.interrupted_operation is not None):
        from .policy import _live_scoped_pr_lease

        grants = getattr(context, "scoped_pr_grants", None)
        if (getattr(context.ifc_state, "pr_checkout_author_trust", {}).get(scope.scope_id) is True
                and _live_scoped_pr_lease(
                    scope, state, tool_name=tool_name, turn_nonce=getattr(grants, "nonce", None),
                ) is state.checkout_lease):
            _publish_attested_scope_result(runtime, scope, scope.observed_head_sha)
            return
    attestation = pr_checkout_lease_attestation(context, scope, state.checkout_lease)
    if not attestation.ok:
        refuse(attestation.reason)
        return
    _publish_attested_scope_result(runtime, scope, scope.observed_head_sha)


def _publish_attested_scope_result(
    runtime: ToolRuntime[AuthContext] | None, scope: Any, head_sha: str,
) -> None:
    """Publish the exact repository source shared by checkout and Git results."""
    from mimir.access_control import publish_protected_result

    context = getattr(runtime, "context", None) if runtime is not None else None
    if context is None:
        return
    principal = getattr(context, "canonical_principal", None)
    if getattr(context, "is_service", False) and principal:
        principal = f"service:{principal}"
    publish_protected_result((SourceLabel(
        principal=principal,
        domain="repository",
        resource_id=f"{scope.canonical_repo}#pull/{scope.pr_number}@{head_sha}",
        bridge_instance="forge",
        sensitivity="internal",
        authorized_principals=frozenset({principal}) if principal else frozenset(),
        source_kind="protected_tool",
        integrity="trusted",
        integrity_effect="active_ingest",
    ),))


def _enforcement_enabled(
    runtime: ToolRuntime[AuthContext] | None,
    *,
    repository: str,
    pull_request: int,
) -> bool:
    """Resolve the central flag, failing closed and reporting unknown state."""
    context = getattr(runtime, "context", None) if runtime is not None else None
    enforcement = getattr(context, "enforcement_enabled", None)
    if isinstance(enforcement, bool):
        return enforcement

    try:
        from mimir.event_logger import log_event_sync

        log_event_sync(
            "repo_enforcement_state_unknown",
            repository=repository,
            pull_request=pull_request,
            fallback_enforcement=True,
        )
    except Exception as exc:  # noqa: BLE001 — telemetry must not alter the decision
        log.warning(
            "repo_enforcement_state_unknown: repository=%s pull_request=%s; "
            "failing closed (event logging failed: %s)",
            repository,
            pull_request,
            exc,
        )
    return True


def _execute(
    runtime: ToolRuntime[AuthContext] | None,
    repository: str,
    pull_request: int,
    operation: Any,
) -> dict[str, Any]:
    git_tools: RepoGitTools | None = None
    state: RepoReviewState | None = None
    lease_guard = ExitStack()
    try:
        retained = _retained_scope(runtime, repository, pull_request)
        if retained is not None:
            if not isinstance(operation, (GitStatus, GitDiff, GitStage, GitCommit)):
                raise _retained_refusal(type(operation).__name__)
            home_value = os.environ.get("MIMIR_HOME", "").strip()
            if not home_value:
                raise ToolPolicyRefusal("repository operation rejected: MIMIR_HOME is unavailable")
            from .worklink.retained_scope import retained_factory_effect_lease
            from mimir.access_control import retained_invocation_lease_active

            host_held = retained_invocation_lease_active(
                retained, getattr(runtime, "context", None),
            )
            lease_context = (nullcontext(retained) if host_held else
                             retained_factory_effect_lease(Path(home_value), retained))
            with lease_context as lease:
                if not host_held and lease.scope is None:
                    raise ToolPolicyRefusal(
                        f"repository operation rejected: {lease.refusal_reason}"
                    )
                git_tools = RepoGitTools(
                    retained_scope=retained, runner=retained_factory_git_runner,
                )
                return _retained_result(
                    runtime, retained, asdict(git_tools.execute(operation)),
                )
        state = _state(runtime, repository, pull_request)
        if isinstance(getattr(state, "checkout_lease", None), PRCheckoutLease) and state.checkout_lease.is_active:
            lease_guard.enter_context(hold_pr_checkout_lease(state.checkout_lease))
        git_tools = RepoGitTools(
            state,
            auth_context=getattr(runtime, "context", None) if runtime is not None else None,
            enforce=_enforcement_enabled(
                runtime,
                repository=repository,
                pull_request=pull_request,
            ),
        )
        previous_head = state.action_scope.observed_head_sha
        result = asdict(git_tools.execute(operation))
        if (
            isinstance(operation, GitPush)
            and result["ok"]
            and state.action_scope.observed_head_sha != previous_head
        ):
            context = getattr(runtime, "context", None) if runtime is not None else None
            grants = getattr(context, "scoped_pr_grants", None)
            if grants is not None:
                grants.observe_push("cultivate", state.action_scope, state.checkout_lease, previous_head)
            if context is not None and context.ifc_state is not None:
                context.ifc_state.record_own_push(
                    state.action_scope.canonical_repo, state.action_scope.pr_number,
                    previous_head,
                )
            _report_ci_only_publication(state, result)
        _publish_attested_lease_result(
            runtime, state, tool_name=(
                "repo_status" if isinstance(operation, GitStatus) else
                "repo_unmerged" if isinstance(operation, GitUnmerged) else None
            ),
        )
        return result
    except LeaseAttestationRefusal:
        raise
    except (GitRefusal, ToolException, RuntimeError, ValueError) as exc:
        cause_code = getattr(exc, "code", None)
        execution_started = bool(
            (exc.execution_started if isinstance(exc, GitRefusal) else False)
            or (git_tools is not None and git_tools.execution_started)
        )
        if isinstance(exc, ToolPolicyRefusal):
            code = _REPOSITORY_AUTHORIZATION_REFUSED
        elif execution_started:
            code = _REPOSITORY_GIT_FAILED
        elif isinstance(exc, ValueError) or cause_code in _GIT_BINDING_REFUSAL_CODES or (
            isinstance(exc, ToolException) and not isinstance(exc, GitRefusal)
        ):
            code = _REPOSITORY_BINDING_INVALID
        elif isinstance(exc, GitRefusal):
            code = _REPOSITORY_AUTHORIZATION_REFUSED
        else:
            code = _REPOSITORY_GIT_FAILED
        cause = f" [{cause_code}]" if cause_code else ""
        detail = _redact_git_output(str(exc))
        message = f"repository operation rejected ({code}){cause}: {detail}"
        if execution_started and state is not None:
            _publish_attested_lease_result(runtime, state)
        elif (
            isinstance(exc, GitRefusal)
            and not execution_started
            and str(exc) in _CONTENT_FREE_GIT_REFUSALS.get(exc.code, ())
        ):
            from mimir.access_control import publish_protected_result

            publish_protected_result((), content_free_error=message)
        raise _tool_refusal(
            message,
            exc,
            execution_started=execution_started,
        ) from None
    finally:
        lease_guard.close()


@tool
def repo_checkout(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
    *,
    from_published_head: bool = False,
) -> dict[str, Any]:
    """Create the exact checkout lease bound to this turn's immutable PR scope.

    On a remediation scope, set from_published_head=true to archive this PR's
    retained unpublished work as superseded and start from the exact published head.

    Prior-turn drafts are automatically archived privately under state/pr-lease-drafts
    before reset and cleanup; preserved_prior_work names the artifact. A
    dirty_lease_from_prior_turn refusal preserves drafts if safe archival cannot
    complete. After checkout, classify CI failures using
    repo_diff(mode='base', failing_test=..., imported_modules=..., inputs=...).
    inputs names repository-relative data/config/fixture/resource files read by
    the test (no traversal). Remediate failures related to the PR's changed paths
    or exact paths authorized by a trusted WORKLINK_REMEDIATION_SCOPE comment
    for the current head; report unrelated failures with
    pr_comment or operator escalation and leave the PR unchanged.
    """
    if _retained_scope(runtime, repository, pull_request) is not None:
        raise _retained_refusal("repo_checkout")
    return checkout_scoped_pr(repository, pull_request, runtime, from_published_head=from_published_head)


class LeaseAttestationRefusal(ToolPolicyRefusal):
    """A server-classified refusal with no checkout authority to return."""

    def __init__(self, reason: str, *, existing: bool = False) -> None:
        from mimir.access_control import LeaseAttestationReason

        code = LeaseAttestationReason(reason)
        if code is LeaseAttestationReason.OK:
            raise ValueError("invalid attestation refusal")
        self.reason = code.value
        detail = "existing lease attestation refused" if existing else "lease attestation refused"
        super().__init__(f"repository checkout rejected: {detail} ({self.reason})")


def _resumed_candidate_details(scope: RepoPRActionScope, candidate: str | None) -> dict[str, str]:
    published = scope.observed_head_sha.lower()
    if candidate is None or candidate == published:
        return {}
    return {
        "candidate_head": candidate,
        "published_head": published,
        "abandon": "Call repo_checkout with from_published_head=true for this PR to archive retained work.",
    }


def pinned_review_state(context: AuthContext | None, scope: RepoPRActionScope) -> RepoReviewState | None:
    """Resolve by scope identity, including when the checkout is already stale."""
    states = [getattr(context, "repo_review_state", None)]
    for name in ("repo_pr_scope_registry", "server_discovered_pr_states"):
        registry = getattr(context, name, None)
        if registry is not None:
            states.append(registry.resolve(scope.canonical_repo, scope.pr_number))
    return next((state for state in states if state is not None and state.action_scope is scope), None)


def invalidate_pinned_review(context: AuthContext | None, scope: RepoPRActionScope) -> None:
    """Revoke this turn's authority, keeping a cleanup-only handle."""
    state = pinned_review_state(context, scope)
    if state is not None:
        state.refuse_pinned_checkout()
    ifc = getattr(context, "ifc_state", None)
    if ifc is not None:
        ifc.framework_pr_checkouts.pop(scope.scope_id, None)
        ifc.pr_content_trusted_scopes.discard(scope.scope_id)
        if ifc.pr_checkout_author_trust.get(scope.scope_id) is True:
            # A failed verdict grants nothing, and its cause explains the refusal.
            ifc.pr_checkout_author_trust.pop(scope.scope_id, None)  # Another call may withdraw it as well.


def checkout_scoped_pr(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext],
    *, from_published_head: bool = False,
) -> dict[str, Any]:
    """Shared checkout implementation for the host and the callable tool."""
    from mimir._deepagents_subagent_auth import is_delegated_execution
    from mimir.access_control import author_trust_refusal, log_pr_checkout_lease_attestation_refused
    from .forge import (
        PRRemediationDeferred, _client, _UnverifiedRemediationBase, defer_remediation_review, pr_trust_verdict,
        remediation_checkout_preflight,
    )
    from .policy import RepoPRScopeRegistry, ServerDiscoveredPRStates
    from .worklink.pr_ownership import PRControlError

    context = getattr(runtime, "context", None) if runtime is not None else None
    grants = getattr(context, "scoped_pr_grants", None)
    continuation = getattr(grants, "repo_test_continuation", None)
    pre_turn = getattr(runtime, "pre_turn_checkout", False)
    # During a turn the tool gate holds the lease-root lock around the whole call.
    ask_before_turn = github_check(context, repository, pull_request, wait=pre_turn)

    def defer_busy_review(exc: RepoTestPendingRefusal | PRCheckoutBusyRefusal) -> dict | None:
        registry = getattr(context, "repo_pr_scope_registry", None)
        if not pre_turn or not isinstance(registry, RepoPRScopeRegistry):
            return None
        state = registry.resolve(repository, pull_request)
        binding = state.dispatch_binding if state is not None else None
        job_id = exc.job_id if isinstance(exc, RepoTestPendingRefusal) else None
        if binding is not None and defer_remediation_review(binding, job_id=job_id):
            return {"status": "review_deferred", "code": exc.code, "job_id": job_id,
                    "review_id": binding.feedback_id, "message": str(exc)}
        return None

    # Refuse before preflight, framework reuse or attestation can mutate any
    # shared state. Only the identical host binding may enter completion resume;
    # it still faces all of the identity/liveness/attestation checks below.
    try:
        _assert_pr_checkout_unreserved(
            repository, pull_request, continuation=None if from_published_head else continuation,
        )
    except RepoTestPendingRefusal as exc:
        if deferred := defer_busy_review(exc):
            return deferred
        if pre_turn:
            # The existing host no-work path keeps the turn and non-lease tools
            # available without classifying this as an attestation failure (which
            # would revoke a shared lease).
            return {"status": "stopped", "code": exc.code, "job_id": exc.job_id, "message": str(exc)}
        raise
    if is_delegated_execution() and context is not None:
        if from_published_head:
            raise ToolPolicyRefusal("repository checkout rejected: only the parent turn can abandon retained work")
        # Check every shared carrier before preflight can remint a scope or
        # acquisition can replace/revoke an existing lease. First acquisition
        # remains available to a delegate; its lease belongs to the shared turn.
        states = [context.repo_review_state]
        for registry in (context.repo_pr_scope_registry, context.server_discovered_pr_states):
            if registry is not None:
                states.extend(registry.review_states)
        if any(
            state is not None and state.checkout_lease is not None
            and isinstance(repository, str) and state.repo.casefold() == repository.casefold()
            and state.pr_number == pull_request
            for state in states
        ):
            raise ToolPolicyRefusal(
                "repository checkout rejected: checkout lifecycle belongs to the parent turn "
                "while it holds a lease for this PR; use the parent's existing checkout"
            )
    known = None
    if isinstance(repository, str) and type(pull_request) is int:
        for registry in (getattr(context, "server_discovered_pr_states", None),
                         getattr(context, "repo_pr_scope_registry", None)):
            if isinstance(registry, (RepoPRScopeRegistry, ServerDiscoveredPRStates)):
                known = registry.resolve(repository, pull_request)
                if known is not None:
                    break
    if known is not None and _review_only_scope(known.action_scope) and not known.action_scope.pinned_review:
        # Leave already issued review authority pinned; the write preflight may
        # remint legacy remediation or withhold it while a publisher owns the PR.
        state, stopped = known, None
    else:
        try:
            state, stopped = ask_before_turn(remediation_checkout_preflight)(context, repository, pull_request)
        except PRRemediationDeferred as exc:
            # An unverified base has returned the attempt, and this turn may ask for it again.
            if isinstance(exc, _UnverifiedRemediationBase) or not github_trust_unanswered(
                    context, repository, pull_request):
                return {"status": "deferred", "message": str(exc), "guidance": "No checkout lease was acquired."}
            state, stopped = known, str(exc)
    if stopped is not None:
        if state is not None and state.action_scope.pinned_review:
            invalidate_pinned_review(context, state.action_scope)
            if github_trust_unanswered(context, repository, pull_request):  # Not "nothing to remediate".
                log_pr_checkout_lease_attestation_refused(context, state.action_scope, "github_unreachable")
                if pre_turn:
                    return {"status": "attestation_refused", "reason": "github_unreachable"}
                raise LeaseAttestationRefusal("github_unreachable")
        return {
            "status": "stopped",
            "message": stopped,
            "guidance": (
                "There is nothing to remediate for this trigger. End this turn "
                "without an operator alert. No checkout lease was acquired."
            ),
        }
    if state is None:
        raise ToolPolicyRefusal("repository checkout rejected: no authorized pull request state")
    scope = state.action_scope
    # Preflight resolves authorized state for the exact repo and PR. Its write
    # grant identifies remediation authority: the poller's service principal
    # and the lease owner's forge login are separate identities. Acquisition
    # checks the scope ID for attached leases and the PR and owner for retained work.
    if from_published_head and RepoPRAction.WRITE.value not in scope.allowed_operations:
        raise ToolPolicyRefusal("repository checkout rejected: abandonment requires a remediation scope")
    existing = state.checkout_lease
    framework = (
        context.ifc_state.framework_pr_checkouts.get(scope.scope_id)
        if context is not None and context.ifc_state is not None else None
    )
    framework_match = (
        existing is not None and framework is not None
        and framework[0] == (str(existing.path), existing.recovery_id)
    )

    def live_review_verdict(*, renew: bool = True) -> bool | None:
        """Take a live verdict and record it, with its cause, for this turn only.

        A check with ``renew=False`` can take trust away but never give it.
        """
        from mimir.pollers import _github_author_trust_cause, github_author_trust_cause

        if context is None or context.ifc_state is None:
            return None
        # Record only turn-local authority, never trust checkout metadata.
        trust = context.ifc_state.pr_checkout_author_trust
        causes = context.ifc_state.pr_checkout_author_trust_cause
        cause_token = _github_author_trust_cause.set(None)
        verdict = None
        cancelled = False
        try:
            verdict = pr_trust_verdict(context, scope, _client(scope))
        except asyncio.CancelledError:
            # A cancelled verification is not an unanswered author lookup.
            cancelled = True
            _github_author_trust_cause.reset(cause_token)
            raise
        finally:
            if not cancelled:
                if verdict is None:
                    causes[scope.scope_id] = github_author_trust_cause() or "author_unresolved"
                else:
                    causes.pop(scope.scope_id, None)
                if renew or verdict is not True:
                    trust[scope.scope_id] = verdict
        return verdict

    if (framework_match or (scope.pinned_review and existing is not None)) and not from_published_head:
        from mimir.access_control import pr_checkout_lease_attestation

        try:
            with _hold_cached_pr_admission(scope, existing):
                if scope.pinned_review:
                    live_review_verdict()
                    try:
                        assert_live_pr_checkout_lease(existing)
                    except (OSError, RuntimeError, ValueError) as exc:
                        silent = github_trust_unanswered(context, repository, pull_request)
                        reason = "github_unreachable" if silent else "checkout_state_mismatch"
                        raise LeaseAttestationRefusal(reason, existing=True) from exc
                attestation = pr_checkout_lease_attestation(context, scope, existing)
                if not attestation.ok:
                    raise LeaseAttestationRefusal(attestation.reason, existing=True)
                _publish_attested_lease_result(runtime, state)
        except LeaseAttestationRefusal as refusal:
            log_pr_checkout_lease_attestation_refused(context, scope, refusal.reason)
            if scope.pinned_review:
                invalidate_pinned_review(context, scope)
                if getattr(runtime, "pre_turn_checkout", False):
                    return {"status": "attestation_refused", "reason": refusal.reason}
            else:
                context.ifc_state.framework_pr_checkouts.pop(scope.scope_id, None)
                existing.revoke()
                state.revoke_checkout_lease(existing)
            raise
        except PRControlError as exc:
            return {"status": "stopped", "message": str(exc)}
        except PRCheckoutBusyRefusal as exc:
            if deferred := defer_busy_review(exc):
                return deferred
            raise
        return {
            "status": "resumed", "path": str(existing.path), "scope_id": existing.scope_id,
            "head_sha": existing.head_sha,
            "candidate_commits": framework[1] if framework_match else (),
            **_resumed_candidate_details(scope, state.git_expected_head),
            **({"preserved_prior_work": state.checkout_recovery_notices}
               if state.checkout_recovery_notices else {}),
        }
    author_resolved = False

    def resolve_author_trust() -> None:
        nonlocal author_resolved
        if author_resolved:
            return
        author_resolved = True
        if context is not None and context.ifc_state is not None:
            context.ifc_state.pr_checkout_author_trust[scope.scope_id] = None
            context.ifc_state.pr_checkout_author_trust_cause[scope.scope_id] = "author_unresolved"
        live_review_verdict()

    def attest_resume(lease: PRCheckoutLease) -> None:
        from mimir.access_control import pr_checkout_lease_attestation

        resolve_author_trust()
        attestation = pr_checkout_lease_attestation(context, scope, lease)
        if not attestation.ok:
            raise LeaseAttestationRefusal(attestation.reason, existing=True)

    def resume_completion() -> dict[str, Any]:
        # This is the same work, not an abandoned prior-turn draft. Admit it
        # before ordinary recovery/archive classification, but still attest it.
        if (continuation.scope is not scope or existing is None
                or (str(existing.path), existing.recovery_id) != continuation.lease_identity
                or existing.last_turn_id != continuation.starting_turn_id):
            raise ToolPolicyRefusal("repository checkout rejected: completion lease handoff mismatch")
        protocol = grants._protocols[scope.owner]
        if protocol.live_lease(scope, state) is not existing:
            raise ToolPolicyRefusal("repository checkout rejected: completion lease is no longer live")
        attest_resume(existing)
        from mimir._context import get_current_turn

        turn = get_current_turn()
        prior_turn_id = existing.last_turn_id
        _renew_pr_checkout_handoff_locked(existing, last_turn_id=getattr(turn, "turn_id", None))
        from mimir.event_logger import log_event_sync

        log_event_sync(
            "pr_checkout_lease_completion_handoff", scope_id=scope.scope_id,
            previous_turn_id=prior_turn_id, last_turn_id=existing.last_turn_id,
        )
        _publish_attested_lease_result(runtime, state)
        from mimir.repo_test_jobs import get_registry

        registry = get_registry()
        if registry is not None:
            registry.release_binding(continuation)
        return {
            "status": "resumed", "path": str(existing.path), "scope_id": scope.scope_id,
            "head_sha": existing.head_sha, "candidate_commits": (),
            **_resumed_candidate_details(scope, state.git_expected_head),
        }

    try:
        if continuation is not None and not from_published_head:
            if existing is None:
                return resume_completion()  # Reports the mismatched handoff before any effect.
            with _hold_cached_pr_admission(scope, existing):
                return resume_completion()
        # May wait: no lock is held. Trust is recorded below, once there is a checkout.
        if scope.pinned_review and ask_before_turn(live_review_verdict)(renew=False) is not True:
            raise LeaseAttestationRefusal("no_author_trust")
        lease, candidates = acquire_pr_checkout_lease(
            state.action_scope, owner=state.action_scope.principal,
            review_state=state,
            # Tool and framework resumes share the no-renewal-on-refusal rule.
            attest_resume=attest_resume,
            **({"review_validator": lambda: live_review_verdict(renew=False) is True,
                "review_invalidator": lambda: invalidate_pinned_review(context, scope)}
               if scope.pinned_review else {}),
            **({"from_published_head": True, "attached": existing if framework_match else None}
               if from_published_head else {}),
        )
        if framework_match and from_published_head:
            context.ifc_state.framework_pr_checkouts[scope.scope_id] = (framework[0], ())
    except PRControlError as exc:
        return {"status": "stopped", "message": str(exc)}
    except RepoTestPendingRefusal as exc:
        if deferred := defer_busy_review(exc):
            return deferred
        raise
    except DirtyPRCheckoutLeaseRefusal as exc:
        if context is not None and context.ifc_state is not None:
            context.ifc_state.framework_pr_checkouts.pop(scope.scope_id, None)
        if state.checkout_lease is not None:
            attached = state.checkout_lease
            attached.revoke()
            state.revoke_checkout_lease(attached)
        _report_retained_candidates(
            "pr_checkout_dirty_lease_from_prior_turn", scope, [],
            **exc.signal,
        )
        return {
            **exc.signal,
            # The host consumes the existing generic admission reason; opaque
            # provider details carry the structured draft signal to the model.
            "reason": "checkout_state_mismatch",
            "details": {
                **exc.signal,
                **({"retained_leases": state.checkout_recovery_notices}
                   if state.checkout_recovery_notices else {}),
            },
        }
    except LeaseAttestationRefusal as exc:
        # The review validator only answers yes or no; its verdict recorded why.
        recorded = author_trust_refusal(context, scope)
        if exc.reason == "no_author_trust" and recorded != exc.reason:
            exc = LeaseAttestationRefusal(recorded)
        log_pr_checkout_lease_attestation_refused(context, scope, exc.reason)
        if scope.pinned_review:
            invalidate_pinned_review(context, scope)
        recovery_details = "; ".join(
            notice["message"] for notice in state.checkout_recovery_notices
            if notice.get("reason") in {"retained_lease_requires_recovery", "retained_lease_base_changed"}
        )
        if recovery_details:
            exc.args = (f"{exc}; {recovery_details}",)
        attached = state.checkout_lease
        if attached is not None:
            attached.revoke()
            state.revoke_checkout_lease(attached)
        if getattr(runtime, "pre_turn_checkout", False):
            return {
                "status": "attestation_refused", "reason": exc.reason,
                **({"details": {"retained_leases": state.checkout_recovery_notices}}
                   if state.checkout_recovery_notices else {}),
            }
        raise exc
    except (OSError, RuntimeError, ValueError) as exc:
        if isinstance(exc, PRCheckoutBusyRefusal) and (deferred := defer_busy_review(exc)):
            return deferred
        if scope.pinned_review:
            invalidate_pinned_review(context, scope)
        detail = _redact_git_output(str(exc))
        recovery_details = "; ".join(
            notice["message"] for notice in state.checkout_recovery_notices
            if notice.get("reason") in {"retained_lease_requires_recovery", "retained_lease_base_changed"}
        )
        if recovery_details:
            detail += f"; {recovery_details}"
        if (isinstance(exc, RuntimeError) and not isinstance(exc, GitTransportError)
                and not any(recovery in detail for recovery in (
                    "operator action required:", "re-scope", "repo_push",
                    "repo_cleanup", "repo_test_result", "call repo_",
                ))):
            detail += (
                "; operator action required: inspect `mimir cultivate pr-lease recovery list` "
                "and the retained lease, repair the reported condition or rebuild"
            )
        if state.checkout_lease is not None:
            _publish_attested_lease_result(runtime, state)
        # Admission refusals are a no-checkout result for the host, not a turn
        # crash. Preserve transport retries and metadata-persistence faults.
        if (getattr(runtime, "pre_turn_checkout", False) and isinstance(exc, RuntimeError)
                and not isinstance(exc, GitTransportError)):
            return {
                "status": "attestation_refused", "reason": "checkout_state_mismatch", "message": detail,
                **({"details": {"retained_leases": state.checkout_recovery_notices}}
                   if state.checkout_recovery_notices else {}),
            }
        raise ToolException(f"repository checkout rejected: {detail}") from exc
    ask_before_turn(resolve_author_trust)()
    try:
        ask_before_turn(_publish_attested_lease_result)(runtime, state)
    except LeaseAttestationRefusal as refusal:
        if getattr(runtime, "pre_turn_checkout", False):
            return {"status": "attestation_refused", "reason": refusal.reason}
        raise
    if lease.repair_publication_sha is not None:
        recovery = (
            "Finish the interrupted merge with repo_commit or repo_merge_abort first. "
            if lease.interrupted_operation is not None else ""
        )
        state.checkout_recovery_notices.append({
            "reason": "retained_repair_head_advanced",
            "message": (
                f"Resumed the retained repair after the PR head moved to {scope.observed_head_sha}. "
                f"{recovery}Use repo_merge to integrate the verified PR head and base. "
                f"{_REMERGE_TEST_GUIDANCE}"
            ),
        })
    if getattr(lease, "interrupted_operation", None) is not None:
        interrupted = lease.interrupted_operation
        unmerged = asdict(RepoGitTools(state).execute(GitUnmerged()))
        return {
            "status": "recovery", "path": str(lease.path), "scope_id": lease.scope_id,
            "head_sha": lease.head_sha, "candidate_commits": candidates,
            **_resumed_candidate_details(scope, candidates[-1] if candidates else None),
            "interrupted_operation": {
                key: value for key, value in asdict(interrupted).items()
                if key != "pr_head_merge" or value
            },
            "repo_unmerged": unmerged,
            **({"preserved_prior_work": state.checkout_recovery_notices}
               if state.checkout_recovery_notices else {}),
            "message": (
                f"Interrupted {interrupted.kind} on {interrupted.branch}; "
                + ("commit the staged resolutions with repo_commit, or " if interrupted.kind == "merge" else "")
                + f"call {interrupted.abort_tool}."
            ),
        }
    return {
        "status": "resumed" if candidates else "checked_out",
        "path": str(lease.path),
        "scope_id": lease.scope_id,
        "head_sha": lease.head_sha,
        "candidate_commits": candidates,
        **_resumed_candidate_details(scope, candidates[-1] if candidates else None),
        "preserved_prior_work": state.checkout_recovery_notices,
    }


@tool
def repo_cleanup(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Remove this turn's lease; delegated requests are deferred to turn end."""
    from mimir._deepagents_subagent_auth import is_delegated_execution

    if _retained_scope(runtime, repository, pull_request) is not None:
        raise _retained_refusal("repo_cleanup")
    state = _state(runtime, repository, pull_request)
    lease = state.checkout_lease
    if lease is None:
        raise ToolPolicyRefusal("repository cleanup rejected: no active checkout lease")
    _refuse_recovery(lease)
    _publish_attested_lease_result(runtime, state)
    if is_delegated_execution():
        state.defer_checkout_cleanup()
        return {"status": "deferred", "scope_id": state.action_scope.scope_id}
    try:
        removed = cleanup_pr_checkout_lease(lease, review_state=state)
    except (OSError, RuntimeError, ValueError) as exc:
        detail = _redact_git_output(str(exc))
        raise ToolException(f"repository cleanup rejected: {detail}") from exc
    if removed:
        from .policy import rearm_released_pr_checkout

        rearm_released_pr_checkout(getattr(runtime, "context", None), state, lease)
    return {"status": "cleaned", "removed": removed, "scope_id": state.action_scope.scope_id}


def cleanup_deferred_pr_checkouts(context: AuthContext) -> None:
    """Drain delegate requests and retire unpublished base updates at turn end."""
    states = [context.repo_review_state]
    for registry in (context.repo_pr_scope_registry, context.server_discovered_pr_states):
        if registry is not None:
            states.extend(registry.review_states)
    seen: set[int] = set()
    for state in states:
        if state is None or id(state) in seen:
            continue
        seen.add(id(state))
        lease = state.checkout_lease or state.detached_review_lease
        if lease is None:
            continue
        maintenance = (
            state.action_scope.event_type == _MAINTENANCE_EVENT
            and lease.head_sha != state.action_scope.observed_head_sha
            and not _pending_pr_checkout_job(lease)
        )
        if state.checkout_cleanup_deferred or maintenance or lease.pinned_review:
            try:
                cleanup_pr_checkout_lease(
                    lease, review_state=state,
                    maintenance_only=not (state.checkout_cleanup_deferred or lease.pinned_review),
                )
            except (OSError, RuntimeError, ValueError) as exc:
                # Leave the lease/request for the unchanged expiry reaper.
                # One failure must not strand the other deferred requests.
                from mimir.event_logger import log_event_sync

                try:
                    log_event_sync(
                        "pr_checkout_deferred_cleanup_failed",
                        scope_id=state.action_scope.scope_id,
                        error=_redact_git_output(str(exc)),
                    )
                except Exception:  # noqa: BLE001 — telemetry must not strand cleanup
                    log.warning("pr_checkout_deferred_cleanup_failed: %s", state.action_scope.scope_id)


@tool
def repo_fetch(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Fetch only the immutable head and base refs bound to this turn."""
    return _execute(runtime, repository, pull_request, GitFetch())


@tool
def repo_status(
    repository: str,
    pull_request: int,
    include_untracked: bool = True,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read porcelain status from the active bound checkout.

    On a retained Worklink remediation turn, ``repository`` is the retained
    run's repository and ``pull_request`` is the incident's Chainlink issue id.
    """
    return _execute(runtime, repository, pull_request, GitStatus(include_untracked))


_PINNED_REVIEW_TEST_GUIDANCE = "Report the test result for this head; do not change the review checkout or publish."


def _project_test_refusal(
    exc: RuntimeError | ValueError, selectors: tuple[str, ...], *, pinned_review: bool = False,
) -> ToolException:
    """Use the same agent-facing refusal for execution and queue admission."""
    code = getattr(exc, "code", "project_test_failed")
    message = f"project test rejected ({code}): {exc}"
    if isinstance(exc, ProjectTestRefusal) and code == "test_scheduler_unavailable" and exc.detail:
        message += f"\nScheduler cause: {exc.detail}"
    message += "\n" + (
        _PINNED_REVIEW_TEST_GUIDANCE if pinned_review else _remediation_test_guidance(code, scoped=bool(selectors))
    )
    if (
        isinstance(exc, ProjectTestRefusal)
        and exc.fixed_message
        and str(exc) in _FIXED_TEST_REFUSALS.get(code, ())
    ):
        return ToolPolicyRefusal(message)
    return _tool_refusal(
        message,
        exc,
        execution_started=(
            exc.execution_started if isinstance(exc, ProjectTestRefusal) else True
        ),
    )


async def _repo_test_unlocked(
    repository: str,
    pull_request: int,
    selectors: tuple[str, ...] = (),
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
    suite: str | None = None,
    include_output: bool = False,
) -> dict[str, Any]:
    """Run configured tests in a contained repository snapshot.

    Omit ``suite`` to infer it only when every selector matches one declared
    suite's prefixes or suffixes (no selectors: default). Otherwise pass
    ``suite`` explicitly, e.g. ``suite="python"`` or ``suite="frontend"``.
    On a retained Worklink remediation turn,
    ``repository`` is the retained run's repository and ``pull_request`` is the
    incident's Chainlink issue id.
    """
    try:
        state: RepoReviewState | None = None
        retained = _retained_scope(runtime, repository, pull_request)
        if retained is not None:
            home_value = os.environ.get("MIMIR_HOME", "").strip()
            if not home_value:
                raise ToolPolicyRefusal("project test rejected: MIMIR_HOME is unavailable")
            from .worklink.retained_scope import retained_factory_effect_lease
            from mimir.access_control import retained_invocation_lease_active

            host_held = retained_invocation_lease_active(
                retained, getattr(runtime, "context", None),
            )
            lease_context = (nullcontext(retained) if host_held else
                             retained_factory_effect_lease(Path(home_value), retained))
            with lease_context as lease:
                if not host_held and lease.scope is None:
                    raise ToolPolicyRefusal(f"project test rejected: {lease.refusal_reason}")
                result = _project_test_payload(
                    await RepoProjectTests(retained_scope=retained).execute(
                        selectors, suite=suite,
                    )
                )
                result.pop("failure_summary", None)
                if result["pytest_summary"] is None:
                    result.pop("pytest_summary")
                result = _retained_result(runtime, retained, result)
                result["remediation_guidance"] = _project_test_result_guidance(result, scoped=bool(selectors))
                return result
        state = await run_pr_trust_check(_state, runtime, repository, pull_request)
        result = _project_test_payload(
            await RepoProjectTests(state).execute(selectors, suite=suite)
        )
        failure_summary = result.pop("failure_summary", None)
        if result["pytest_summary"] is None:
            result.pop("pytest_summary")
        await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
        if (
            result["code"] == "tests_failed" and not include_output
            # Compact summaries omit output and most per-leg diagnostics.
            # Keep the complete result when container-wide OOM evidence exists.
            and not result.get("oom_killed")
            and failure_summary is not None
            and type(result["returncode"]) is int and result["returncode"] != 0
            and _SUMMARY_SUITE.fullmatch(result["suite"]) is not None
            and _SUMMARY_HEAD.fullmatch(state.action_scope.observed_head_sha) is not None
            and isinstance(selectors, tuple)
            and len(selectors) <= 32
            and all(isinstance(item, str) and _SUMMARY_SELECTOR.fullmatch(item) for item in selectors)
        ):
            setup_fallbacks = tuple(
                {name: step[name] for name in ("name", "cache", "cache_cause")}
                for step in result["setup"] if step.get("cache") == "fallback"
            )
            return {
                "ok": False, "code": "tests_failed", "exit_code": result["returncode"],
                "suite": result["suite"], "selectors": list(selectors),
                "ci_gated": result["ci_gated"],
                "command": result["command"], "command_args_omitted": result["command_args_omitted"],
                "stdout_path": result["stdout_path"], "stderr_path": result["stderr_path"],
                "legs": tuple({
                    name: leg[name] for name in (
                        "name", "command", "command_args_omitted", "stdout_path", "stderr_path",
                        "cache", "cache_cause",
                    ) if name in leg
                } for leg in result["legs"]),
                **({"setup": setup_fallbacks} if setup_fallbacks else {}),
                "diagnostics": result["diagnostics"],
                "summary": {**failure_summary, "head": state.action_scope.observed_head_sha},
                "remediation_guidance": (
                    "The summary lists failing node ids. Read the lease's test source and "
                    "the returned logs; include_output=true reveals bounded raw output. "
                    + _project_test_result_guidance(result, scoped=bool(selectors))
                ),
            }
        result["remediation_guidance"] = _project_test_result_guidance(
            result, scoped=bool(selectors), pinned_review=state.action_scope.pinned_review,
        )
        return result
    except (ProjectTestRefusal, RuntimeError, ValueError) as exc:
        if isinstance(exc, ProjectTestRefusal):
            _record_unavailable_suite(state, exc, suite)
        if state is not None and (
            not isinstance(exc, ProjectTestRefusal) or exc.execution_started
        ) and not (
            isinstance(exc, ProjectTestRefusal) and exc.fixed_message
            and str(exc) in _FIXED_TEST_REFUSALS.get(exc.code, ())
        ):
            await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
        raise _project_test_refusal(
            exc, selectors, pinned_review=state is not None and state.action_scope.pinned_review,
        ) from exc


async def recover_repo_test_job(record: dict[str, Any]) -> None:
    """Retire every recorded executor identity before reporting interruption."""
    from .worklink.worker_client import WorkerClient

    client = WorkerClient(None)
    for identifier in record["workers"]:
        try:
            await client.cancel(identifier)
        except RuntimeError as exc:
            # Executor restarts/eviction forget retired identities. This exact
            # response confirms there is no live worker with that identity;
            # transport/protocol/cleanup failures must remain retryable.
            if str(exc) != "unknown worker id":
                raise


def _repo_test_head_matches(
    state: RepoReviewState, head: str, live_head: str | None, snapshot_head: str | None,
    observed_head: str,
) -> bool:
    """No live observation, changed scope, local head, or superseded event is evidence."""
    scope = state.action_scope
    return (
        live_head == observed_head
        and scope.observed_head_sha == observed_head
        and state.git_expected_head == head
        and snapshot_head == head
        and not was_superseded_by_own_push(scope.canonical_repo, scope.pr_number, observed_head)
    )


@dataclass(frozen=True)
class _RepoTestRetry:
    """Scoped, in-memory proof. Job records are an audit trail, not authority."""

    job_id: str
    lease: PRCheckoutLease
    head: str
    suite: str
    plan: tuple[_ResolvedTestLeg, ...]
    passed: dict[str, str]  # Leg name -> ID of the job that ran and passed it.


def _repo_test_retry_plan(prepared: _PreparedProjectTest) -> tuple[_ResolvedTestLeg, ...]:
    # Adjusting deadlines does not change which checks a leg performs.
    return tuple(replace(leg, timeout_s=0) for leg in prepared.legs)


def _reusable_repo_test_legs(
    retry: _RepoTestRetry | None, prepared: _PreparedProjectTest, lease: PRCheckoutLease,
    head: str, registry: Any,
) -> dict[str, str]:
    if (
        retry is not None
        and retry.head == head
        and retry.lease is lease
        and prepared.clean_snapshot
        and retry.suite == prepared.suite_name
        and retry.plan == _repo_test_retry_plan(prepared)
        and all(
            source in registry.jobs and registry.jobs[source].record["status"] == "completed"
            for source in {retry.job_id, *retry.passed.values()}
        )
    ):
        return retry.passed.copy()
    return {}


async def _queue_repo_test(
    registry: Any, runtime: Any, state: RepoReviewState | RetainedFactoryScope,
    selectors: tuple[str, ...], suite: str | None, *,
    publication_complete: asyncio.Future[bool] | None = None,
) -> dict[str, Any]:
    # Freeze under checkout authority, but release its root flock before any
    # heavy-lease wait: another turn's synchronous acquisition could deadlock
    # the event loop if the job kept it.
    if isinstance(state, RetainedFactoryScope):
        from .worklink.retained_scope import retained_factory_effect_lease
        from mimir.access_control import retained_invocation_lease_active

        git_tools = RepoGitTools(
            retained_scope=state, runner=retained_factory_git_runner,
        )
        root = await run_pr_trust_check(git_tools.validated_checkout_root)
        _, _, _, suite_name, _ = _configured_command(state.repository, selectors, suite, root)
        _validated_selectors(root, selectors, suite=suite_name)
        host_held = retained_invocation_lease_active(state, getattr(runtime, "context", None))
        lease_context = (nullcontext(state) if host_held else
                         retained_factory_effect_lease(Path(os.environ["MIMIR_HOME"]), state))
        with lease_context as lease:
            if not host_held and lease.scope is None:
                await safe_log_event(
                    "repo_test_containment_refused", reason_code="snapshot_unavailable",
                    detail="lease_expired", repository=state.repository, pull_request=state.issue_id,
                )
                raise ProjectTestRefusal(
                    "test_snapshot_unavailable", "project test snapshot is unavailable",
                    execution_started=False, fixed_message=True, detail="lease_expired",
                )
            return await _queue_repo_test_locked(registry, runtime, state, selectors, suite)
    with ExitStack() as stack:
        try:
            await run_pr_trust_check(stack.enter_context, hold_pr_checkout_lease(state.checkout_lease))
        except (OSError, RuntimeError, ValueError) as exc:
            detail = ("checkout_missing" if isinstance(exc, FileNotFoundError)
                      else "lease_expired")
            await safe_log_event(
                "repo_test_containment_refused", reason_code="snapshot_unavailable",
                detail=detail, repository=state.action_scope.canonical_repo,
                pull_request=state.action_scope.pr_number,
            )
            raise ProjectTestRefusal(
                "test_snapshot_unavailable", "project test snapshot is unavailable",
                execution_started=False, fixed_message=True, detail=detail,
            ) from exc
        return await _queue_repo_test_locked(
            registry, runtime, state, selectors, suite, publication_complete=publication_complete,
        )


async def _queue_repo_test_locked(
    registry: Any, runtime: Any, state: RepoReviewState | RetainedFactoryScope,
    selectors: tuple[str, ...], suite: str | None, *,
    publication_complete: asyncio.Future[bool] | None = None,
) -> dict[str, Any]:
    from mimir._context import get_current_turn, is_same_turn_auth_carrier
    from .forge import _client, _live_pr_head, _pinned_review_result_refusal

    retained = isinstance(state, RetainedFactoryScope)
    scope = state if retained else state.action_scope
    pinned_review = not retained and scope.pinned_review
    pending = None
    if not retained:
        # Do not rewrite last_turn_id (even on a deduplicated enqueue) while
        # another turn's completion owns the lease.
        pending = registry.pending_for_scope(scope.canonical_repo, scope.pr_number)
        if pending is not None:
            ctx = get_current_turn()
            if (pending.grant_binding.queue_grants is not runtime.context.scoped_pr_grants
                    or pending.record["starting_turn_id"] != getattr(ctx, "turn_id", None)):
                raise RepoTestPendingRefusal(pending.job_id)
    checkout_lease = None if retained else state.checkout_lease
    git_tools = (RepoGitTools(retained_scope=scope, runner=retained_factory_git_runner)
                 if retained else await _check_review_checkout(scope, RepoGitTools, state))
    # Interrupted-operation authority is bound to this turn's nonce. A fresh
    # completion turn cannot resume it, even after every conflict is staged.
    if not retained and await run_pr_trust_check(git_tools._has_in_progress_merge_or_rebase):
        raise ProjectTestRefusal(
            "test_interrupted_operation",
            "commit the merge with repo_commit before queuing repo_test; "
            "a completion turn cannot resume an in-progress merge. "
            "For an in-progress rebase, abort it before queuing repo_test.",
            execution_started=False,
        )
    root = await run_pr_trust_check(git_tools.validated_checkout_root)
    repository = scope.repository if retained else scope.canonical_repo
    pull_request = scope.issue_id if retained else scope.pr_number
    try:
        _, _, _, suite_name, is_default = _configured_command(repository, selectors, suite, root)
    except ProjectTestRefusal as exc:
        _record_unavailable_suite(None if retained else state, exc, suite)
        raise
    selected = _validated_selectors(root, selectors, suite=suite_name)
    head = await run_pr_trust_check(git_tools._current_head)
    if pending is not None:
        if (pending.record["suite"] == suite_name and pending.record["selectors"] == list(selected)
                and pending.record["head_sha"] == head):
            return _queued_test_status(registry, pending)
        raise RepoTestPendingRefusal(pending.job_id)
    auth = runtime.context
    ctx = get_current_turn()
    if is_same_turn_auth_carrier(ctx, auth):
        auth = ctx.auth_with_plugin_state()
    observed_head = None if retained else scope.observed_head_sha
    # Preserve inherited turn labels. Pinned review results only acquire their
    # own repository provenance at completion, not from the queue-time lease.
    from mimir.access_control import pr_checkout_lease_attestation

    labels = auth.ifc_state.current(auth.ifc_labels)
    # Path resolution can check other pinned leases in the same turn, even
    # when this job's checkout is writable.
    attestation = None
    if not retained and not pinned_review:
        attestation = await run_pr_trust_check(
            pr_checkout_lease_attestation, auth, scope, state.checkout_lease,
        )
    principal = auth.canonical_principal
    if auth.is_service and principal:
        principal = f"service:{principal}"
    source = SourceLabel(
        principal=principal, domain="repository",
        resource_id=(f"{repository}#issue/{pull_request}@retained/{scope.scope_id}" if retained else
                     f"{repository}#pull/{pull_request}@{head}"),
        bridge_instance="worklink" if retained else "forge", sensitivity="internal",
        authorized_principals=frozenset({principal}) if principal else frozenset(),
        source_kind="service" if pinned_review else "protected_tool",
        integrity="trusted" if retained or pinned_review or (attestation is not None and attestation.ok) else "untrusted",
        integrity_effect="active_ingest",
    )
    if not pinned_review:
        labels = labels.with_source(source)

    async def run(job: Any) -> dict[str, Any]:
        def checkpoint(**updates: Any) -> None:
            worker = updates.pop("worker", None)
            if worker is not None:
                updates["workers"] = [*job.record["workers"], worker]
            registry.save(job, **updates)

        # Use the frozen scoped carrier, not whatever channel is currently active.
        # Registry cleanup owns the frozen snapshot even for pre-start cancellation.
        try:
            executed = await executor.execute_prepared(
                prepared, record_evidence=False, job_checkpoint=checkpoint,
                close_checkout=False, retain_failure_logs=not pinned_review,
                reused_legs=frozenset(reused_legs),
            )
            result = _project_test_payload(executed)
            if retry_scope and (reused_legs or result["deadline_only"]):
                # Both parts of combined evidence must survive snapshot cleanup.
                await registry._cleanup(job)
        finally:
            if binding is not None:
                # A removed/reclaimed checkout cannot invalidate execution on
                # the frozen snapshot, nor may it be renewed as fresh authority.
                try:
                    async with _hold_pr_checkout_lease_async(checkout_lease):
                        await run_pr_trust_check(
                            _renew_pr_checkout_handoff, checkout_lease, last_turn_id=checkout_lease.last_turn_id,
                        )
                except (OSError, RuntimeError, ValueError):
                    registry.release_binding(binding)
        result.pop("failure_summary", None)
        if reused_legs:
            result["reused_legs"] = reused_legs
        result["remediation_guidance"] = _project_test_result_guidance(
            result, scoped=bool(selected), pinned_review=pinned_review,
        )
        if retained:
            result["evidence"] = False
            return result
        if pinned_review:
            # The run and its snapshot can outlive the disposable review lease.
            # Check the frozen identity before disposal; validate live authority
            # after disposal, since cleanup itself yields to other activity.
            try:
                metadata = await _checkout_io(prepared.checkout.path.lstat)
            except OSError:
                metadata = None
            # Consume the registry's callback; it still handles error and
            # cancellation paths that exit before reaching this gate.
            await registry._cleanup(job)
            if (metadata is None or (metadata.st_dev, metadata.st_ino) != snapshot_identity
                    or prepared.tested_head != head or head != observed_head):
                return {"ok": False, "stale": True, "evidence": False, "message": "stale: snapshot unavailable"}
            reason = await run_pr_trust_check(_pinned_review_result_refusal, auth, scope, _client(scope))
            if reason is not None:
                return {"ok": False, "stale": True, "evidence": False,
                        "message": f"stale: {reason}"}
            job.labels = job.labels.with_source(source)
            result.update(evidence=True, full_suite_evidence=False)
            return result
        try:
            read_head = github_check(auth, scope.canonical_repo, scope.pr_number, wait=True)(_live_pr_head)
            live_head = await asyncio.to_thread(read_head, _client(scope), scope, auth)
        except Exception:
            live_head = None
        snapshot_head = (job.record.get("snapshot") or {}).get("head_sha")
        if not _repo_test_head_matches(state, head, live_head, snapshot_head, observed_head):
            result.update(stale=True, evidence=False,
                          message="stale: head moved" if live_head else "stale: head not confirmed by GitHub")
        else:
            result["evidence"] = True
            _record_remediation_test(state, prepared, executed)
            retry = None
            if retry_scope and (reused_legs or result["deadline_only"]):
                if (
                    state.checkout_lease is not checkout_lease
                    or not checkout_lease.is_active
                    or not await _conflict_test_snapshot_matches(prepared, state)
                ):
                    result["full_suite_evidence"] = False
                elif result["deadline_only"]:
                    passed = {
                        **reused_legs,
                        **{leg["name"]: job.job_id for leg in result["legs"] if _test_step_passed(leg)},
                    }
                    if passed:
                        retry = _RepoTestRetry(
                            job.job_id, checkout_lease, head, suite_name, _repo_test_retry_plan(prepared), passed,
                        )
                        result["remediation_guidance"] += (
                            " Retry the same selector-free suite at this commit to reuse passed legs."
                        )
            publishable = result["ok"] and result["full_suite_evidence"]
            if retry is not None or (reused_legs and publishable):
                # Record the audit before making either a reusable pass or a
                # combined push proof available. The registry finalizes status.
                registry.save(job, result=result)
            if retry is not None:
                object.__setattr__(state, "_repo_test_retry", retry)
            if publishable or (result["ok"] and result["remerge_test_evidence"]):
                try:
                    if publishable:
                        state.record_full_test(scope.scope_id, head)
                    if result["remerge_test_evidence"]:
                        state.record_remerge_test(scope.scope_id, head)
                except ValueError:
                    # Test completion is still useful after a checkout grant
                    # expires, but cannot renew that grant or satisfy its gate.
                    result.update(evidence=False, message="informational: starting checkout lease expired")
        return result

    from mimir.access_control import bind_repo_test_grant

    executor = RepoProjectTests(retained_scope=scope) if retained else RepoProjectTests(state)
    prepared = await executor.prepare(selected, suite=suite_name, execution_started=False)
    handed_off = False
    try:
        if await run_pr_trust_check(git_tools._current_head) != head:
            await safe_log_event(
                "repo_test_containment_refused", reason_code="snapshot_unavailable",
                detail="head_moved", repository=repository, pull_request=pull_request,
            )
            raise ProjectTestRefusal(
                "test_snapshot_unavailable", "project test snapshot is unavailable",
                execution_started=False, fixed_message=True, detail="head_moved",
            )
        metadata = await _checkout_io(prepared.checkout.path.lstat if pinned_review else prepared.checkout.path.stat)
        snapshot_identity = (metadata.st_dev, metadata.st_ino)
        snapshot = {
            "path": str(prepared.checkout.path), "device": metadata.st_dev,
            "inode": metadata.st_ino, "head_sha": head,
        }
        if pinned_review:
            copied_head = await _checkout_io(
                lambda: hardened_git_command(prepared.checkout.path, ("rev-parse", "--verify", "HEAD")),
            )
            capability = prepared.checkout.capability
            if (copied_head.returncode != 0 or copied_head.stdout.strip() != head
                    or prepared.tested_head != head or head != observed_head
                    or snapshot_identity != (capability.device, capability.inode)):
                raise ProjectTestRefusal(
                    "test_snapshot_unavailable", "project test snapshot is unavailable",
                    execution_started=False, fixed_message=True, detail="head_moved",
                )
            await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
        key = [repository.casefold(), pull_request, head, suite_name, list(selected)]
        starting_turn_id = getattr(ctx, "turn_id", None)

        def existing_receipt() -> dict[str, Any] | None:
            pending = None if retained else registry.pending_for_scope(repository, pull_request)
            if pending is not None and (
                pending.grant_binding.queue_grants is not runtime.context.scoped_pr_grants
                or pending.record["starting_turn_id"] != starting_turn_id
                or pending.record["key"] != key
            ):
                raise RepoTestPendingRefusal(pending.job_id)
            for existing in tuple(registry.jobs.values()):
                if existing.record["key"] == key and existing.record["status"] == "queued":
                    prior_scope = getattr(existing.auth, "repo_pr_action_scope", None)
                    if (pinned_review or getattr(prior_scope, "pinned_review", False)) and (
                        getattr(existing.auth, "scoped_pr_grants", None) is not auth.scoped_pr_grants
                    ):
                        raise ToolPolicyRefusal("a matching background test is already queued in another turn")
                    return _queued_test_status(registry, existing)
            return None

        queued = existing_receipt()
        if queued is not None:
            return queued
        binding = None
        if not retained and not pinned_review:
            binding = await run_pr_trust_check(
                bind_repo_test_grant, auth, scope, state, starting_turn_id, tested_head=head,
            )
            # Grant validation yields to IO. Decide again before reserving
            # the lease and handing the frozen checkout to a new job.
            queued = existing_receipt()
            if queued is not None:
                return queued

        def record_handoff() -> None:
            renewed = replace(checkout_lease, last_turn_id=starting_turn_id)
            (checkout_lease.path / _METADATA).write_text(
                json.dumps(_metadata(renewed), sort_keys=True) + "\n", encoding="utf-8",
            )
            object.__setattr__(checkout_lease, "last_turn_id", starting_turn_id)

        retry_scope = not retained and prepared.conflict_resolution and not selected and prepared.is_default
        reused_legs = (
            _reusable_repo_test_legs(state._repo_test_retry, prepared, checkout_lease, head, registry)
            if retry_scope else {}
        )
        slot = prepared.local_slot
        if slot is not None:
            slot.poll()
        queued = await registry.enqueue(
            repository=repository, pull_request=pull_request,
            head_sha=head, suite=suite_name, selectors=selected,
            channel_id=auth.channel_id,
            starting_turn_id=starting_turn_id,
            auth=auth, labels=labels, run=run, grant_binding=binding,
            snapshot=snapshot, cleanup=lambda: executor.close_prepared(prepared),
            autonomous_priority=getattr(ctx, "autonomous_priority", None),
            publication_complete=publication_complete,
            queue_position=slot.position if slot is not None else None,
            tier=slot.tier if slot is not None else None,
            before_start=record_handoff if binding is not None else None,
        )
        handed_off = True
        if not retained:
            _record_remediation_test(state, prepared, None)
        if retry_scope:
            # Any new attempt consumes the receipt, even if cancelled before
            # starting. Only a new deadline-only result can replace it.
            object.__setattr__(state, "_repo_test_retry", None)
        if slot is not None:
            queued = _queued_test_status(
                registry, registry.jobs[queued["job_id"]], publication=publication_complete,
            )
        return queued
    except (OSError, RuntimeError, ValueError) as exc:
        if isinstance(exc, ProjectTestRefusal):
            raise
        detail = _repo_test_failure_detail(exc)
        await safe_log_event(
            "repo_test_containment_refused", reason_code="snapshot_unavailable",
            detail=detail, repository=repository, pull_request=pull_request,
        )
        raise ProjectTestRefusal(
            "test_snapshot_unavailable", "project test snapshot is unavailable",
            execution_started=False, fixed_message=True, detail=detail,
        ) from exc
    finally:
        if not handed_off:
            await executor.close_prepared(prepared, execution_started=False)


def _queued_test_status(
    registry: Any, job: Any, *, publication: asyncio.Future[bool] | None = None,
) -> dict[str, Any]:
    if job.record.get("publication_pending") and job.publication is not publication:
        raise ToolPolicyRefusal("a matching background test has not published its queue receipt")
    result = registry.queued(job)
    for name in ("queue_position", "tier"):
        if name in job.record:
            result[name] = job.record[name]
    return result


@tool
async def repo_test(
    repository: str,
    pull_request: int,
    selectors: tuple[str, ...] = (),
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
    suite: Annotated[
        str | None,
        "For a repository declaring more than one test suite, pass exactly one "
        "suite name from its test_suites in $MIMIR_HOME/repositories.yaml. "
        "May be omitted for a single/default suite; legacy selector inference is unchanged.",
    ] = None,
    include_output: bool = False,
) -> dict[str, Any]:
    """Run configured tests in a contained repository snapshot under the live lease.

    For a repository declaring more than one test suite, pass exactly one
    ``suite`` explicitly. Declared names come from that repository's
    ``test_suites`` in ``$MIMIR_HOME/repositories.yaml``. A single/default suite
    needs no ``suite``; legacy selector-based inference remains supported.
    For a review requesting a named lane/command, run its matching declared
    suite (e.g. ``suite="checks"`` or ``suite="lint"``). An undeclared name
    returns ``test_suite_unavailable``: no tests ran for that named lane.
    For ordinary remediation, publish the committed repair if the configured
    tests run passed and publication guards hold; leave that lane to hosted CI.
    For Rust nextest, use ``path.rs::full::test::name``, where the node id is the
    full test path within its library, binary, or integration-test target as
    reported by nextest and CI. A name relative to the file's conventional
    module (such as ``path.rs::test_name``) also works. If any selector matches
    no tests, the run reports ``test_selector_matched_nothing`` and names it.
    Suite setup runs once before the legs, without selectors or default paths.
    Each test leg's ``command`` shows the argv run, including selected or default
    paths (mapped filter arguments for nextest), without the lease wrapper.
    The top-level ``command`` shows the last test leg run, or the failed setup
    command if setup failed. ``command_args_omitted`` counts trailing arguments
    left out of a long command report.
    Each setup step has its own 1800s bound. Selector-free multi-leg runs give
    each leg its own timeout; focused legs share the suite timeout. For a
    deadline-only conflict-scope background job, retry the same selector-free
    default suite at the same commit to reuse eligible passed legs.
    Operator-set ci_gated suites are locally advisory: hosted
    CI covers the same lane. This is guidance, not permission to bypass policy.
    With a heavy-run lease and an agent channel, tests run in the background.
    A ``repo_test_complete`` turn delivers the bounded result (or folds it into
    this turn if still running). Comment that tests are queued, if appropriate,
    then end the turn; do not poll or queue another run.
    Failed legs retain bounded, scrubbed stdout_path/stderr_path logs relative
    to $MIMIR_HOME. Read or grep them using the home-rooted virtual path
    /state/repo-test-logs/<filename>; include_output is not required. Only
    unchanged controller-published files for the active scoped PR lease are
    authorized for remediation reads, not the directory or builder transcripts.
    Background pinned reviews report bounded inline diagnostics instead.
    Passing logs are deleted. Logs are removed on job pruning or owning PR
    lease cleanup, and a 24h age sweep runs at registry startup/pruning and
    before each test run.
    """
    retained = _retained_scope(runtime, repository, pull_request)
    from mimir.repo_test_jobs import get_registry

    auth = getattr(runtime, "context", None)
    asynchronous = isinstance(auth, AuthContext) and auth.channel_id and heavy_lock_environment()
    if retained is not None:
        if asynchronous:
            registry = get_registry()
            if registry is None:
                raise ToolPolicyRefusal("project test rejected: background job registry unavailable")
            try:
                queued = await _queue_repo_test(registry, runtime, retained, selectors, suite)
            except (ProjectTestRefusal, RuntimeError, ValueError) as exc:
                raise _project_test_refusal(exc, selectors) from exc
            return _retained_result(runtime, retained, queued)
        return await _repo_test_unlocked(
            repository, pull_request, selectors, runtime, suite, include_output,
        )
    state = await run_pr_trust_check(_state, runtime, repository, pull_request)
    if asynchronous:
        registry = get_registry()
        if registry is None:
            raise ToolPolicyRefusal("project test rejected: background job registry unavailable")
        # Pinned reviews already attest before enqueueing. Writable PRs
        # attest the queue receipt after reservation but before the job runs.
        publication_complete = (
            None if state.action_scope.pinned_review else asyncio.get_running_loop().create_future()
        )
        queued = None
        try:
            try:
                queued = await _queue_repo_test(
                    registry, runtime, state, selectors, suite, publication_complete=publication_complete,
                )
            except (ProjectTestRefusal, RuntimeError, ValueError) as exc:
                raise _project_test_refusal(exc, selectors, pinned_review=state.action_scope.pinned_review) from exc
            if publication_complete is not None:
                await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
                await registry.publish_receipt(queued["job_id"], publication_complete)
            return queued
        finally:
            if publication_complete is not None and not publication_complete.done():
                await registry.abandon_receipt(queued["job_id"] if queued else None, publication_complete)
    lease = getattr(state, "checkout_lease", None)
    if not isinstance(lease, PRCheckoutLease) or not await _check_review_checkout(
        state.action_scope, lambda: lease.is_active,
    ):
        return await _repo_test_unlocked(
            repository, pull_request, selectors, runtime, suite, include_output,
        )
    async with _hold_pr_checkout_lease_async(lease):
        return await _repo_test_unlocked(
            repository, pull_request, selectors, runtime, suite, include_output,
        )


def _advisory_test_guidance(result: dict[str, Any]) -> str:
    if not result.get("ci_gated"):
        return ""
    return (
        " Operator declares hosted CI covers this same lane (ci_gated: true); "
        "the local run is advisory. Use hosted CI as the gate only if operator "
        "guidance allows; this flag does not authorize publication or bypass policy."
    )


def _project_test_result_guidance(result: dict[str, Any], *, scoped: bool, pinned_review: bool = False) -> str:
    if pinned_review:
        return _PINNED_REVIEW_TEST_GUIDANCE
    code = result["code"]
    if code == "test_timeout" and result.get("timeout_phase"):
        guidance = result["hint"]
        if scoped:
            guidance += " " + _remediation_test_guidance(code, scoped=True)
    elif code == "leg_deadline_exceeded":
        guidance = result["hint"] + " The suite did not complete."
        if not result["deadline_only"]:
            guidance += " Inspect for failures before retrying. " + _TEST_REPAIR_GUIDANCE
    elif code == "test_killed":
        guidance = result["hint"] + " " + _TEST_REPAIR_GUIDANCE
    else:
        guidance = _remediation_test_guidance(code, scoped=scoped)
    if result.get("oom_killed"):
        guidance = OOM_REMEDIATION + " " + guidance
    return guidance + _advisory_test_guidance(result)


def _project_test_payload(result: ProjectTestResult) -> dict[str, Any]:
    payload = asdict(result)
    count = payload.pop("oom_killed")
    payload.update(oom_report(count or 0, diagnostics=payload.get("diagnostics", "")))
    return payload


_TEST_REPAIR_GUIDANCE = (
    "If your changed code or tests caused the failure, fix it, re-run the same focused "
    "tests, and continue to authorized publication once the required tests pass. "
    "Hold only with a class and evidence: unrelated pre-existing (show the same failure "
    "on the unmodified base SHA with comparable setup and why it is unrelated to the "
    "repair), infrastructure (cite the runner or environment failure), or requirement "
    "conflict (name the conflicting requirements and the decision needed). "
    "Without a supported class, keep diagnosing and fixing within the tool and turn "
    "budgets. At budget exhaustion, retain the repair and report unfinished work: "
    "the retained commit or draft, last test result, and next step."
)

_TEST_INFRASTRUCTURE_REFUSALS = {
    "test_scheduler_unavailable": "The test scheduler is unavailable.",
    "test_containment_unavailable": "The contained test runner is unavailable.",
}


def _remediation_test_guidance(code: str, *, scoped: bool) -> str:
    """Publication advice, not authorization or a replacement for CI checks."""
    if code == "test_suite_unavailable":
        return (
            "Not run locally (no suite). For ordinary PR remediation, publish the committed "
            "repair if this is the only gap, all configured tests run passed, and publication guards hold. "
            "Post the returned publication_comment with pr_comment: it names the published head, "
            "local test results, and CI-only lanes. "
            "Wait for green hosted CI at that head before marking ready or re-requesting review."
        )
    if code == "test_suite_selection_refused":
        return "No tests ran. Retry with exactly one declared suite using suite=<name>."
    if code == "test_setup_failed":
        return (
            "No test leg ran: suite setup failed, not tests passed. Report the setup "
            "command, exit code and bounded output; fix setup problems introduced by your repair and "
            "retry the declared suite. " + _TEST_REPAIR_GUIDANCE
        )
    if code == "test_selector_matched_nothing":
        return "No tests matched. Correct the selectors and re-run the focused tests."
    if code == "repo_test_lease_wait_timeout":
        return (
            "No tests ran: the shared heavy-run lease wait expired. Retry within the turn's budget "
            "when the lease is available. If it prevents required validation, report infrastructure "
            "with the lease-wait refusal as evidence."
        )
    if code == "repo_test_lease_helper_missing":
        return (
            "Hold publication — infrastructure: no tests ran because the deployment lease helper "
            "is unavailable. Cite the helper refusal; the operator must restore the deployment "
            "lease helper before retrying."
        )
    publish = (
        "For ordinary remediation, after scoped tests pass, commit, push the fix to the "
        "PR branch, and re-request review if granted. In the PR comment state that the "
        "in-runner full suite did not complete (not failed) and CI is the validation surface. "
        "Do not wait for another contained full-suite run."
    )
    if code == "test_snapshot_unavailable":
        # Snapshot refusal can also mean the checkout changed during preparation.
        reason = "The test snapshot is unavailable. Check the bound head and checkout. "
        if scoped:
            return (
                reason + "Retry on the current authorized checkout. Hold as infrastructure "
                "only if a runner or environment failure prevents required tests; cite "
                "the snapshot refusal and its cause."
            )
        return reason + "If only infrastructure failed: " + publish
    if code in _TEST_INFRASTRUCTURE_REFUSALS:
        reason = _TEST_INFRASTRUCTURE_REFUSALS[code]
        if scoped:
            return (
                f"Hold publication — infrastructure: {reason} Required focused validation "
                "did not complete. Report the refusal and retry when available within "
                "the turn's budget."
            )
        return f"Infrastructure: {reason} " + publish
    if code in {"test_timeout", "test_output_overflow", "tests_failed_output_overflow"}:
        if scoped:
            return (
                "The focused run did not complete. Diagnose what interrupted it and re-run "
                "it; scoped tests must pass before pushing. " + _TEST_REPAIR_GUIDANCE
            )
        # Overflow stops execution, so even a nonzero exit is incomplete evidence.
        return (
            "The contained runner did not complete the suite. If there is an observed "
            "test failure, repair or classify it. " + _TEST_REPAIR_GUIDANCE + " "
            "If no failure was observed: " + publish
        )
    if code == "test_oom":
        return (
            "If memory exhaustion prevented required tests, hold as infrastructure and cite "
            "the resource evidence. Investigate any error reported by this run before "
            "attributing it to host memory pressure."
        )
    if code == "tests_failed":
        if scoped:
            return "Scoped tests must pass before pushing. " + _TEST_REPAIR_GUIDANCE
        return (
            "Resolve observed full-suite test failures before pushing. " + _TEST_REPAIR_GUIDANCE
            + " If only the runner failed without test evidence, report the infrastructure "
            "failure rather than a failed suite. " + publish
        )
    if code == "tests_passed":
        return (
            "Configured scoped tests must pass before pushing. A completed failing run "
            "blocks publication until resolved; a full-suite timeout or unavailable snapshot/runner "
            "does not by itself. An undeclared lane (test_suite_unavailable) is not a "
            "local pass or a blocker when the other required validation passed. "
            "For CI-only lanes, post the returned publication_comment with pr_comment and "
            "wait for green hosted CI at the published head before marking ready or "
            "re-requesting review. Otherwise re-request review if granted."
        )
    return "Resolve this refusal; it does not authorize publication or bypass repository policy."


_FORMAT_MAX_ENTRIES = 50_000
_FORMAT_MAX_BYTES = 256 * 1024 * 1024


def _format_excluded_paths(
    git: RepoGitTools, build_output_dirs: tuple[str, ...], protected: Iterable[str] = (),
) -> set[str]:
    """Outputs are unmanaged, but never hide tracked or already inventoried source."""
    tracked = git._command(("ls-files", "--cached", "-z", "--")).stdout
    head = git._command(("ls-tree", "-r", "--name-only", "-z", "HEAD", "--")).stdout
    preserved = set(protected) | set(filter(None, (tracked + head).split("\0")))
    ancestors = {
        parent.as_posix()
        for path in preserved for parent in (PurePosixPath(path), *PurePosixPath(path).parents)
    }
    ignored = git._command((
        "ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z", "--",
    )).stdout
    candidates = set(build_output_dirs) | {path.rstrip("/") for path in ignored.split("\0") if path}
    return candidates - ancestors


def _format_tree(
    root: Path, backup: Path | None = None, *, inventory_special: bool = False,
    excluded: set[str] | frozenset[str] = frozenset(),
) -> dict[str, tuple[str, int, str]]:
    """Inventory managed worktree entries without following links.

    A bounded private byte copy preserves pre-existing staged/unstaged drafts.
    Git metadata is never handed to the formatter and is not part of rollback.
    Excluded outputs are neither copied, counted, nor formatter-managed.
    """
    entries: dict[str, tuple[str, int, str]] = {}
    total = 0
    for directory, dirs, files in os.walk(root, followlinks=False):
        if Path(directory) == root:
            dirs[:] = [name for name in dirs if name != ".git"]
            files = [name for name in files if name != ".git"]
        dirs[:] = [name for name in dirs
                   if (Path(directory) / name).relative_to(root).as_posix() not in excluded]
        files = [name for name in files
                 if (Path(directory) / name).relative_to(root).as_posix() not in excluded]
        for name in [*dirs, *files]:
            path = Path(directory) / name
            relative = path.relative_to(root).as_posix()
            observed = path.lstat()
            if len(entries) >= _FORMAT_MAX_ENTRIES:
                raise GitRefusal("format_tree_limit", "formatter worktree exceeds 50000 entries")
            destination = backup / relative if backup is not None else None
            if stat.S_ISLNK(observed.st_mode):
                target = os.readlink(path)
                entries[relative] = ("symlink", 0, target)
                if destination is not None:
                    destination.symlink_to(target)
            elif stat.S_ISDIR(observed.st_mode):
                entries[relative] = ("directory", 0, "")
                if destination is not None:
                    destination.mkdir(mode=stat.S_IMODE(observed.st_mode))
                    destination.chmod(stat.S_IMODE(observed.st_mode))
            elif stat.S_ISREG(observed.st_mode):
                total += observed.st_size
                if total > _FORMAT_MAX_BYTES:
                    raise GitRefusal("format_tree_limit", "formatter worktree exceeds 256 MiB")
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                with os.fdopen(fd, "rb") as stream:
                    current = os.fstat(stream.fileno())
                    if (current.st_dev, current.st_ino, current.st_size) != (
                        observed.st_dev, observed.st_ino, observed.st_size,
                    ):
                        raise GitRefusal("format_tree_changed", "formatter worktree changed during inventory")
                    digest = hashlib.sha256()
                    copied = 0
                    with ExitStack() as stack:
                        output = stack.enter_context(destination.open("xb")) if destination is not None else None
                        while chunk := stream.read(1024 * 1024):
                            copied += len(chunk)
                            if copied > observed.st_size:
                                raise GitRefusal("format_tree_changed", "formatter worktree changed during inventory")
                            digest.update(chunk)
                            if output is not None:
                                output.write(chunk)
                    if copied != observed.st_size:
                        raise GitRefusal("format_tree_changed", "formatter worktree changed during inventory")
                entries[relative] = ("file", int(bool(observed.st_mode & 0o111)), digest.hexdigest())
                if destination is not None:
                    destination.chmod(stat.S_IMODE(observed.st_mode))
            else:
                if backup is not None or not inventory_special:
                    raise GitRefusal("format_tree_unsafe", "formatter worktree contains a special file")
                entries[relative] = ("special", 0, str(stat.S_IFMT(observed.st_mode)))
    return entries


def _restore_format_tree(
    root: Path, backup: Path, *, excluded: set[str] | frozenset[str] = frozenset(),
) -> None:
    """Restore source, leaving outputs and their real parent directories in place."""
    mode = stat.S_IMODE(root.stat().st_mode)
    ancestors = {
        parent.as_posix() for path in excluded for parent in PurePosixPath(path).parents
    }

    def remove_managed(directory: Path) -> None:
        for path in directory.iterdir():
            relative = path.relative_to(root).as_posix()
            if relative == ".git" or relative in excluded:
                continue
            if stat.S_ISDIR(path.lstat().st_mode):
                if relative in ancestors:
                    remove_managed(path)
                else:
                    shutil.rmtree(path)
            else:
                path.unlink()

    remove_managed(root)
    shutil.copytree(backup, root, symlinks=True, dirs_exist_ok=True)
    root.chmod(mode)


def _restore_format_modes(root: Path, backup: Path, entries: dict[str, tuple[str, int, str]]) -> None:
    for relative, (kind, executable, _) in entries.items():
        if kind not in {"file", "directory"}:
            continue
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        # Walk every parent without following formatter-created aliases.
        try:
            parts = PurePosixPath(relative).parts
            for part in parts[:-1]:
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            target_fd = os.open(
                parts[-1], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=fd,
            )
            try:
                mode = os.fstat(target_fd).st_mode
                if ((kind == "file" and stat.S_ISREG(mode))
                        or (kind == "directory" and stat.S_ISDIR(mode))):
                    try:
                        saved = (backup / relative).lstat().st_mode
                    except FileNotFoundError:
                        saved = 0
                    original_kind = stat.S_ISREG(saved) if kind == "file" else stat.S_ISDIR(saved)
                    # New replacements must not retain the worker's temporary
                    # group-write access after being reclaimed by the controller.
                    restored = (stat.S_IMODE(saved) if original_kind else
                                0o755 if kind == "directory" or executable else 0o644)
                    os.fchmod(target_fd, restored)
            finally:
                os.close(target_fd)
        except OSError as exc:
            if exc.errno not in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                raise
        finally:
            os.close(fd)


def _format_diff_stat(git: RepoGitTools, root: Path, backup: Path, changed: list[str]) -> str:
    """Compare just this invocation, including untracked recreations of PR deletions."""
    if not changed:
        return ""
    left, right = backup.parent / "stat-before", backup.parent / "stat-after"
    left.mkdir(mode=0o700)
    right.mkdir(mode=0o700)
    for relative in changed[:40]:
        for source, destination in ((backup / relative, left / relative), (root / relative, right / relative)):
            if not os.path.lexists(source):
                continue
            destination.parent.mkdir(parents=True, exist_ok=True)
            if source.is_dir() and not source.is_symlink():
                destination.mkdir(exist_ok=True)
            else:
                shutil.copy2(source, destination, follow_symlinks=False)
    result = git._raw((
        "diff", "--no-index", "--no-ext-diff", "--no-textconv", "--stat",
        "--stat-width=100", "--stat-count=40", "--", str(left), str(right),
    ))
    if result.returncode not in {0, 1} or result.timed_out or result.output_limited:
        raise GitRefusal("format_diff_failed", "formatter diff stat is unavailable")
    omitted = f"\n{len(changed) - 40} additional changed paths; see changed_paths\n" if len(changed) > 40 else ""
    return result.stdout + omitted


class _PRFormatterCheckout:
    """FD-pinned live lease; only the dedicated executor operation accepts it."""

    _pr_formatter = True
    attempt = 1

    def __init__(self, state: RepoReviewState) -> None:
        self.path = Path(state.checkout_lease.path)
        self.issue_id = state.pr_number
        self._fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        observed = os.fstat(self._fd)
        self.device, self.inode = observed.st_dev, observed.st_ino

    def verify(self, local_checkout: Path | None) -> None:
        observed = self.path.lstat()
        if (local_checkout != self.path or not stat.S_ISDIR(observed.st_mode)
                or (observed.st_dev, observed.st_ino) != (self.device, self.inode)):
            raise ValueError("formatter checkout identity changed")

    def duplicate_fd(self) -> int:
        return os.dup(self._fd)

    def close(self) -> None:
        os.close(self._fd)


class _PRExecCheckout(_PRFormatterCheckout):
    """The same pinned live-lease boundary, with project networking enabled."""

    _pr_exec = True


class _PRReviewExecCheckout:
    """Issued snapshot capability routed through the lease-shell restrictions."""

    _pr_review_exec = True

    def __init__(self, checkout: ContainedCheckout) -> None:
        self._authorization = checkout.capability
        self.path = checkout.path
        self.issue_id = self._authorization.issue_id
        self.attempt = self._authorization.attempt
        self.device = self._authorization.device
        self.inode = self._authorization.inode

    def verify(self, local_checkout: Path | None) -> None:
        self._authorization.verify(local_checkout)

    def duplicate_fd(self) -> int:
        return self._authorization.duplicate_fd()


@asynccontextmanager
async def _serialize_exec_lease(capability: _PRExecCheckout) -> AsyncIterator[None]:
    """Serialize shells on this lease inode, without a host-wide heavy slot."""
    try:
        while True:
            try:
                fcntl.flock(capability._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.05)
        yield
    finally:
        fcntl.flock(capability._fd, fcntl.LOCK_UN)


_CANCELLED_RETIREMENT_SECONDS = 5.0


@asynccontextmanager
async def _pr_checkout_job_admission(
    state: RepoReviewState, auth_context: Any, tool_name: str,
    action: RepoPRAction, environment: dict[str, str], timeout_s: float,
    *, heavy: bool = True, capability: _PRExecCheckout | None = None,
) -> AsyncIterator[None]:
    """Renew only a continuously held checkout and its original live turn grant.

    The shared root lock prevents reclamation during admission, but does not
    extend metadata expiry. Snapshot authority before queueing: an elapsed lease
    must not prevent the admission recheck, nor may a dead turn renew it.
    """
    from mimir.access_control import _valid_scoped_pr_grant, raise_if_pr_check_cancelled
    from mimir.plugins.core import selected_policy_registry
    from .worklink.jobs import repository_job_admission

    scope = state.action_scope
    protocol = selected_policy_registry().scoped_actions.get("cultivate")
    if not await run_pr_trust_check(
        _valid_scoped_pr_grant,
        auth_context, "cultivate", action, protocol, scope, state, tool_name=tool_name,
    ):
        raise GitRefusal("scope_action_denied", f"{tool_name} requires this turn's matching lease grant")
    grants = auth_context.scoped_pr_grants
    grant = grants.get("cultivate", scope, action.value, checkout=False)
    lease = state.checkout_lease
    async with _hold_pr_checkout_lease_async(lease):
        original_metadata = (lease.path / _METADATA).read_text(encoding="utf-8")
        original_expiry = lease.expires_at
        # Snapshot before either queue, and keep renewal/retirement inside the
        # per-lease lock. Light shells never enter host-wide heavy admission.
        async with (
            _serialize_exec_lease(capability) if capability is not None else nullcontext()
        ), (repository_job_admission(environment) if heavy else nullcontext()):
            renewed = False
            metadata = lease.path / _METADATA

            def require_authority() -> None:
                """In-memory checks only: callers repeat them on the loop right before a launch."""
                if (
                    auth_context.scoped_pr_grants is not grants
                    or grants.get("cultivate", scope, action.value, checkout=False) is not grant
                    or grant is None or time.monotonic() >= grant.expires_at
                    or grant.turn_nonce != grants.nonce
                    or state.action_scope is not scope or state.checkout_lease is not lease
                    or lease.revoked
                ):
                    raise GitRefusal("scope_action_denied", f"{tool_name} lease grant expired while queued")
                if auth_context.ifc_state.has_untrusted_active_ingest():
                    raise GitRefusal("scope_action_denied", f"{tool_name} blocked by untrusted active ingest")

            def validate_admission() -> None:
                require_authority()
                if (metadata.is_symlink() or metadata.parent.is_symlink()
                        or metadata.read_text(encoding="utf-8") != original_metadata
                        or lease.expires_at != original_expiry):
                    raise GitRefusal("inactive_checkout", "checkout lease changed while queued")

            def renew_for_execution() -> None:
                nonlocal renewed
                validate_admission()
                if tool_name == "repo_exec" and _review_only_scope(scope):
                    # A disposable review copy must not renew its source lease.
                    return
                lease_scope = lease.action_scope
                with (_legacy_pr_admission(lease_scope, continuing=True)
                      if lease_scope is not None else nullcontext()):
                    # Ownership may have waited while another task changed the
                    # grant or checkout. Check again before writing metadata.
                    validate_admission()
                    raise_if_pr_check_cancelled()
                    _renew_pr_checkout_handoff_locked(
                        lease, last_turn_id=lease.last_turn_id,
                        ttl=timedelta(hours=2, seconds=timeout_s),
                    )
                try:
                    raise_if_pr_check_cancelled()
                    if not _valid_scoped_pr_grant(
                        auth_context, "cultivate", action, protocol, scope, state, tool_name=tool_name,
                    ):
                        raise GitRefusal("scope_action_denied", f"{tool_name} lease grant expired while queued")
                except BaseException:
                    metadata.write_text(original_metadata, encoding="utf-8")
                    object.__setattr__(lease, "expires_at", original_expiry)
                    raise
                renewed = True

            cancelled = False
            try:
                await run_pr_trust_check(renew_for_execution)
                require_authority()
                yield require_authority
            except asyncio.CancelledError:
                cancelled = True
                raise
            finally:
                # Execution has a finite bound, including after controller death.
                # Once it retires, return to the ordinary two-hour handoff TTL.
                # A cancelled call must not hold its locks while another owner has
                # the ownership lock: after a short wait it keeps the longer TTL.
                if renewed:
                    # A refused or late renewal must not replace the cancellation.
                    with suppress(OSError, RuntimeError, ValueError) if cancelled else nullcontext():
                        async with asyncio.timeout(_CANCELLED_RETIREMENT_SECONDS if cancelled else None):
                            await run_pr_trust_check(
                                _renew_pr_checkout_handoff, lease, last_turn_id=lease.last_turn_id,
                            )


def _refresh_lease_index(
    git: RepoGitTools, *, refusal_code: str = "index_refresh_failed",
) -> None:
    """Repair stat-only changes as the lease owner, without staging content."""
    result = git._raw(("update-index", "-q", "--refresh"))
    # Modified and unmerged entries legitimately return 1. Git still refreshes
    # clean entries, which reset --merge needs to recognize as up to date.
    if result.timed_out or result.output_limited or result.returncode not in {0, 1}:
        raise GitRefusal(refusal_code, "could not refresh lease index")


async def _exec_in_lease(
    state: RepoReviewState, argv: tuple[str, ...], timeout_s: float, *, auth_context: Any,
    audit: dict[str, Any], heavy: bool = False,
) -> dict[str, Any]:
    from mimir.access_control import _valid_scoped_pr_grant
    from mimir.plugins.core import selected_policy_registry
    from .policy import _valid_interrupted_operation

    git = await _check_review_checkout(
        state.action_scope, RepoGitTools, state, auth_context=auth_context, enforce=True,
    )
    review = _review_only_scope(state.action_scope)
    action = RepoPRAction.TEST if review else RepoPRAction.WRITE
    await run_pr_trust_check(git._require, "repo_exec", action)
    if (getattr(auth_context, "trigger", None) == "saga_session_end"
            or getattr(getattr(auth_context, "service_authority", None), "canonical", None) == "synthesis"):
        raise GitRefusal("scope_action_denied", "repo_exec is unavailable to synthesis turns")
    if getattr(getattr(auth_context, "ifc_state", None), "has_untrusted_active_ingest", lambda: True)():
        raise GitRefusal("scope_action_denied", "repo_exec blocked by untrusted active ingest")
    scope = state.action_scope
    protocol = selected_policy_registry().scoped_actions.get("cultivate")
    if not await run_pr_trust_check(
        _valid_scoped_pr_grant,
        auth_context, "cultivate", action, protocol, scope, state, tool_name="repo_exec",
    ):
        raise GitRefusal("scope_action_denied", "repo_exec requires this turn's matching lease grant")

    def check_interrupted_operation() -> Path:
        root = git.validated_checkout_root()
        if git._has_in_progress_merge_or_rebase() and not _valid_interrupted_operation(
            scope, state, "repo_exec", auth_context.scoped_pr_grants.nonce,
        ):
            raise GitRefusal("exec_git_operation_pending", "finish or abort the unrelated Git operation")
        return root

    root = await run_pr_trust_check(check_interrupted_operation)
    if (not isinstance(argv, tuple) or not argv or len(argv) > 1024
            or any(not isinstance(arg, str) or "\0" in arg for arg in argv)
            or not argv[0] or sum(len(arg.encode()) for arg in argv) > 32768):
        raise GitRefusal("exec_invalid_argv", "repo_exec requires bounded nonempty argv, not a shell string")
    import math

    if (isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float))
            or not math.isfinite(timeout_s) or timeout_s <= 0):
        raise GitRefusal("exec_invalid_timeout", "timeout_s must be positive and finite")
    if type(heavy) is not bool:
        raise GitRefusal("exec_invalid_heavy", "heavy must be a boolean")
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        raise GitRefusal("exec_not_configured", "MIMIR_HOME is required")
    record = RepositoryInventory.load(Path(home) / "repositories.yaml").repository(state.repo)
    if record is None or (not review and record.mode != "rw"):
        raise GitRefusal("exec_not_configured", "repo_exec requires a configured repository (writable for live execution)")
    suite_timeouts = [suite.timeout_s for suite in record.test_suites]
    if record.test_timeout_s is not None:
        suite_timeouts.append(record.test_timeout_s)
    limit = min(timeout_s, max(suite_timeouts, default=_TIMEOUT_SECONDS))
    config = WorklinkConfig.load(Path(home) / "worklink.yaml")
    exports = config.project_tool_env
    toolchain = {name: path for name, path in config.backend_settings.get("opencode", {}).get("test_env", {}).items()
                 if name not in exports}
    from .worklink.backends.opencode import validate_test_env

    validate_test_env(toolchain)
    toolchain.update(deployment_rust_homes(toolchain))
    identifier = str(uuid.uuid4())
    environment = {
        **base_worker_environment(identifier), "PATH": _PATH, "CI": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
        **_deployment_sccache_env(), **toolchain,
    }
    # The executor assigns this same fresh HOME and removes it after retirement.
    # project=True prepares tmp before applying Landlock; /tmp remains denied.
    temporary = str(Path(environment["XDG_CONFIG_HOME"]).parent / "tmp")
    environment.update(TMPDIR=temporary, TMP=temporary, TEMP=temporary)
    scrubber = SensitiveMaterialScrubber(source_paths=(home,))
    for key in ("GH_TOKEN", "GITHUB_TOKEN"):
        if os.environ.get(key):
            scrubber.add_scalar(os.environ[key])
    if any(scrubber.contains_sensitive(value) for value in (*argv, *environment.values())):
        raise GitRefusal("exec_config_invalid", "command or environment contains controller material")
    # Generated from the validated lease, not caller-controlled config. A lease
    # can live beneath HOME in tests; it is not controller credential material.
    environment.update({
        "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "safe.directory", "GIT_CONFIG_VALUE_0": str(root),
    })
    capability = _PRExecCheckout(state)
    disposable = None
    result = None
    try:
        async with _pr_checkout_job_admission(
            state, auth_context, "repo_exec", action, environment, limit,
            heavy=heavy, capability=capability,
        ) as require_authority:
            # Admission can queue. Recheck authority and the pinned lease before
            # handing its FD to the privileged executor.
            def check_execution() -> None:
                if not _valid_scoped_pr_grant(
                    auth_context, "cultivate", action, protocol, scope, state, tool_name="repo_exec",
                ):
                    raise GitRefusal("scope_action_denied", "repo_exec lease grant expired while queued")
                if auth_context.ifc_state.has_untrusted_active_ingest():
                    raise GitRefusal("scope_action_denied", "repo_exec blocked by untrusted active ingest")
                git.validated_checkout_root()

            await run_pr_trust_check(check_execution)
            execution_capability = capability
            if review:
                disposable = await _checkout_io(
                    lambda: create_repo_test_checkout(
                        root, scope_id=f"{scope.scope_id}:{identifier}", pr_number=state.pr_number,
                    ),
                    discard=lambda created: created.close(),
                )
                execution_capability = _PRReviewExecCheckout(disposable)
                environment["GIT_CONFIG_VALUE_0"] = str(disposable.path)
                # Snapshot IO yields; authority and taint may have changed meanwhile.
                if not await run_pr_trust_check(
                    _valid_scoped_pr_grant,
                    auth_context, "cultivate", action, protocol, scope, state, tool_name="repo_exec",
                ) or auth_context.ifc_state.has_untrusted_active_ingest():
                    raise GitRefusal("scope_action_denied", "repo_exec authority changed during snapshot creation")

            def repair_index() -> None:
                git.validated_checkout_root()
                _refresh_lease_index(git, refusal_code="exec_index_refresh_failed")

            # A sibling tool can publish new ingest or lose the grant during the
            # last check. Nothing may yield between this and the launch.
            require_authority()
            try:
                oom_before = read_oom_kill()
                result = await execute_contained(
                    argv, execution_capability, environment, (), identifier=identifier,
                    timeout_s=limit, stdout_limit=_CAPTURE_BYTES, stderr_limit=_CAPTURE_BYTES,
                    scrubber=scrubber, retirement="contained_process_tree",
                )
                oom_killed = oom_kill_delta(oom_before)
            except BaseException as execution_error:
                if review:
                    raise
                # Reclaim also runs before executor/protocol errors and cancellation
                # escape. Repair its stat changes without masking the original error.
                try:
                    # One step: a second cancellation must not skip the refresh.
                    await _checkout_io(repair_index)
                except Exception as refresh_error:
                    raise execution_error from refresh_error
                raise
            # Keep refresh inside serialization, after executor ownership reclaim.
            if review:
                await run_pr_trust_check(git.validated_checkout_root)
            else:
                await _checkout_io(repair_index)
        return {
            "ok": result.exit_code == 0 and not result.timed_out and not result.output_overflow,
            "code": "executed", "returncode": result.exit_code, "timed_out": result.timed_out,
            "output_overflow": result.output_overflow, "timeout_s": limit,
            "stdout": _safe_output(result.stdout, scrubber, _RETURN_STDOUT_CHARS)[0],
            "stderr": _safe_stderr_output(result.stderr, scrubber, _RETURN_STDERR_CHARS)[0],
            **oom_report(oom_killed),
        }
    finally:
        capability.close()
        # Digest collected bytes before redaction; dropped counts retain the
        # existing bounded-capture semantics without ever logging output text.
        audit.update(
            exit_code=result.exit_code if result is not None else None,
            stdout_sha256=hashlib.sha256(result.stdout if result is not None else b"").hexdigest(),
            stderr_sha256=hashlib.sha256(result.stderr if result is not None else b"").hexdigest(),
            stdout_bytes=len(result.stdout) if result is not None else 0,
            stderr_bytes=len(result.stderr) if result is not None else 0,
            stdout_dropped_bytes=result.stdout_dropped_bytes if result is not None else 0,
            stderr_dropped_bytes=result.stderr_dropped_bytes if result is not None else 0,
        )
        # Retire the copy on every exit, including cancellation and failed launch.
        # Per-call disposal is stronger than retaining mutable review data until
        # turn teardown: no copy can escape the tool invocation's lifetime.
        if disposable is not None:
            await _checkout_io(disposable.close)


@tool
async def repo_exec(
    repository: str, pull_request: int, argv: tuple[str, ...], timeout_s: float = 300,
    heavy: bool = False,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Run any argv as credential-free worklink in this turn's PR workspace.

    Requires a trusted, non-synthesis turn without untrusted ingest. Review scopes
    use repo.test authority and a disposable snapshot, removed after every call,
    even on failure; writes never reach the reviewed checkout. Other scopes need
    repo.write and execute in the live PR lease.
    Use ["bash", "-lc", "<script>"] for shell reading, searching, inspecting merge
    stages (git show :3:<path>), and bulk edits. No staging, commit, push or forge
    access: use repo_commit/repo_push to publish. Default calls serialize only on
    this PR lease; pass heavy=True for builds and tests to take the shared heavy
    lease. Live-lease edits, including partial output on failure, stay in place. Both tiers'
    timeout is capped by configured repository suite limits.
    """
    from mimir.access_control import pr_checkout_lease_attestation

    started = time.monotonic()
    audit: dict[str, Any] = {
        "exit_code": None,
        "stdout_sha256": hashlib.sha256(b"").hexdigest(),
        "stderr_sha256": hashlib.sha256(b"").hexdigest(),
        "stdout_bytes": 0, "stderr_bytes": 0,
        "stdout_dropped_bytes": 0, "stderr_dropped_bytes": 0,
    }
    state = None
    try:
        if _retained_scope(runtime, repository, pull_request) is not None:
            raise _retained_refusal("repo_exec")
        state = await run_pr_trust_check(_state, runtime, repository, pull_request)
        context = getattr(runtime, "context", None)
        async with _hold_pr_checkout_lease_async(state.checkout_lease):
            attestation = await run_pr_trust_check(
                pr_checkout_lease_attestation, context, state.action_scope, state.checkout_lease,
            )
            if not attestation.ok:
                raise LeaseAttestationRefusal(attestation.reason)
            result = await _exec_in_lease(
                state, argv, timeout_s, auth_context=context, heavy=heavy, audit=audit,
            )
            await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
            return result
    except (GitRefusal, ProjectTestRefusal, OSError, RuntimeError, ValueError) as exc:
        if state is not None:
            await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
        code = getattr(exc, "code", "exec_unavailable")
        raise ToolPolicyRefusal(f"repository exec rejected ({code}): {_redact_git_output(str(exc))}") from None
    finally:
        scrubber = SensitiveMaterialScrubber(source_paths=(os.environ.get("MIMIR_HOME", ""),))
        for key in ("GH_TOKEN", "GITHUB_TOKEN"):
            if os.environ.get(key):
                scrubber.add_scalar(os.environ[key])
        await safe_log_event(
            "repo_exec", repository=repository, pull_request=pull_request,
            argv=[_safe_output(arg.encode(), scrubber, 32768)[0]
                  for arg in argv[:1024] if isinstance(arg, str)] if isinstance(argv, (tuple, list)) else [],
            heavy=heavy, duration_s=time.monotonic() - started, **audit,
        )


async def _format_in_lease(
    state: RepoReviewState, *, auth_context: Any, runner: ContainedRunner | None = None,
) -> dict[str, Any]:
    git = await _check_review_checkout(
        state.action_scope, RepoGitTools, state, auth_context=auth_context, enforce=True,
    )
    await run_pr_trust_check(git._require, "repo_format", RepoPRAction.COMMIT)
    if getattr(getattr(auth_context, "ifc_state", None), "has_untrusted_active_ingest", lambda: False)():
        raise GitRefusal("scope_action_denied", "formatter execution blocked by untrusted active ingest")
    root = git.validated_checkout_root()
    home = os.environ.get("MIMIR_HOME", "").strip()
    record = RepositoryInventory.load(Path(home) / "repositories.yaml").repository(state.repo) if home else None
    if record is None or record.format_command is None:
        raise GitRefusal(
            "format_not_configured",
            "declare repositories[].format_command in repositories.yaml to enable repo_format",
        )
    leg = _resolve_test_leg(
        RepositoryTestLeg("format", record.format_command, record.format_env), root,
        {"PATH": _PATH, "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "CI": "1",
         "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0"},
        (), False, "repository format_command",
    )
    scope = state.action_scope
    diff_paths = ("--name-only", "-z", "--no-renames", "--no-ext-diff", "--no-textconv")
    pr_paths = set(filter(None, git._command((
        "diff", *diff_paths,
        f"{scope.observed_base_sha}...{scope.observed_head_sha}", "--",
    )).stdout.split("\x00")))
    if git._has_in_progress_merge_or_rebase() or git._unmerged_paths():
        raise GitRefusal("format_git_operation_pending", "finish or abort the Git operation before formatting")
    excluded = _format_excluded_paths(git, record.build_output_dirs, pr_paths)
    admitted_paths = pr_paths.copy()
    # Snapshot this lease's drafts before execution. Inspect index and worktree
    # separately: their changes can cancel out relative to HEAD.
    for arguments in (
        ("diff", *diff_paths, "--"),
        ("diff", "--cached", *diff_paths, "--"),
        ("ls-files", "--others", "--exclude-standard", "-z", "--"),
        # Follow only our branch, excluding both merge diffs and the non-merge
        # base commits reachable through their second parents.
        ("log", "--first-parent", "--no-merges", "--format=", *diff_paths,
         f"{scope.observed_head_sha}..HEAD", "--"),
    ):
        admitted_paths.update(filter(None, git._command(arguments).stdout.split("\x00")))
    import tempfile

    # Controller-private storage, outside the worker's writable lease.
    with tempfile.TemporaryDirectory(prefix="repo-format-", dir=home) as temporary:
        backup = Path(temporary) / "before"
        backup.mkdir(mode=0o700)
        before = await _checkout_io(lambda: _format_tree(root, backup, excluded=excluded))

        def refresh_excluded() -> None:
            # New ignored outputs are unmanaged too. A formatter changing ignore
            # rules must not hide any source that was included in the backup.
            excluded.update(_format_excluded_paths(git, record.build_output_dirs, before.keys() | pr_paths))

        def restore() -> None:
            try:
                refresh_excluded()
            finally:
                _restore_format_tree(root, backup, excluded=excluded)

        identifier = str(uuid.uuid4())
        environment = base_worker_environment(identifier)
        environment.update(leg.env)
        environment["CARGO_NET_OFFLINE"] = "true"
        environment["UV_OFFLINE"] = "1"
        scrubber = SensitiveMaterialScrubber(checkout=root, source_paths=(home, temporary))
        command = _remap_command(root, leg.command)
        timeout = record.test_timeout_s if record.test_timeout_s is not None else _TIMEOUT_SECONDS
        if any(scrubber.contains_sensitive(value) for value in (*command, *environment.values())):
            raise GitRefusal("format_config_invalid", "formatter command or environment contains a controller path")
        capability = _PRFormatterCheckout(state)
        oom_killed = 0
        try:
            async def execute():
                nonlocal oom_killed
                oom_before = read_oom_kill()
                result = await (runner or execute_contained)(
                    command, capability, environment, (), identifier=identifier,
                    timeout_s=timeout, stdout_limit=_CAPTURE_BYTES, stderr_limit=_CAPTURE_BYTES,
                    scrubber=scrubber, retirement="contained_process_tree",
                )
                oom_killed = oom_kill_delta(oom_before)
                return result

            if runner is not None:
                result = await execute()
            else:
                async with _pr_checkout_job_admission(
                    state, auth_context, "repo_format", RepoPRAction.COMMIT, environment, timeout,
                ) as require_authority:
                    git.validated_checkout_root()
                    require_authority()
                    result = await execute()
            await _checkout_io(refresh_excluded)
            observed = await _checkout_io(lambda: _format_tree(root, inventory_special=True, excluded=excluded))
            await _checkout_io(lambda: _restore_format_modes(root, backup, {**before, **observed}))
            after = await _checkout_io(lambda: _format_tree(root, inventory_special=True, excluded=excluded))
            changed = sorted(path for path in before.keys() | after.keys() if before.get(path) != after.get(path))
            outside = sorted(set(changed) - admitted_paths)
            if outside:
                await _checkout_io(restore)
                return {"ok": False, "code": "format_outside_pr_paths", "offending_paths": outside,
                        "changed_paths": [], "diff_stat": "", "reverted": True,
                        **oom_report(oom_killed)}
            if any(entry[0] == "special" for entry in after.values()):
                raise GitRefusal("format_tree_unsafe", "formatter worktree contains a special file")
            if result.exit_code != 0 or result.timed_out or result.output_overflow:
                await _checkout_io(restore)
                return {"ok": False, "code": "format_failed", "changed_paths": [], "diff_stat": "",
                        "reverted": True, "returncode": result.exit_code,
                        "timed_out": result.timed_out,
                        "stderr": _safe_stderr_output(result.stderr, scrubber, _RETURN_STDERR_CHARS)[0],
                        **oom_report(oom_killed)}
            git.validated_checkout_root()
            diff_stat = await _checkout_io(lambda: _format_diff_stat(git, root, backup, changed))
            return {"ok": True, "code": "formatted", "changed_paths": changed,
                    "diff_stat": _safe_output(diff_stat.encode(), scrubber, 4096)[0],
                    "returncode": result.exit_code, **oom_report(oom_killed)}
        except BaseException:
            # Includes cancellation: execute_contained retires the entire worker
            # tree before returning, and rollback settles before releasing the lease.
            await _checkout_io(restore)
            raise
        finally:
            capability.close()


@tool
async def repo_format(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Run repositories.yaml format_command in the active PR lease, without network.

    Requires repo.commit for this PR; review-only scopes cannot format. Only
    published PR paths and this lease's uncommitted or local non-merge commit
    paths may change; base-merge-only paths remain excluded. Other formatter
    managed edits are reverted with format_outside_pr_paths. Untracked
    build_output_dirs and Git-ignored untracked outputs are not formatter-managed:
    never snapshotted, restored or admitted as PR changes. Never stages or commits.
    After lint reports formatting, run this tool, review repo_diff, repo_commit,
    then rerun the lint suite with repo_test. Missing declaration: format_not_configured.
    """
    if _retained_scope(runtime, repository, pull_request) is not None:
        raise _retained_refusal("repo_format")
    state = await run_pr_trust_check(_state, runtime, repository, pull_request)
    context = getattr(runtime, "context", None)
    from mimir.access_control import pr_checkout_lease_attestation

    attestation = await run_pr_trust_check(
        pr_checkout_lease_attestation, context, state.action_scope, state.checkout_lease,
    )
    if not attestation.ok:
        raise LeaseAttestationRefusal(attestation.reason)
    try:
        async with _hold_pr_checkout_lease_async(state.checkout_lease):
            result = await _format_in_lease(state, auth_context=context)
            await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
            return result
    except (GitRefusal, ProjectTestRefusal, OSError, RuntimeError, ValueError) as exc:
        await run_pr_trust_check(_publish_attested_lease_result, runtime, state)
        code = getattr(exc, "code", "format_unavailable")
        raise ToolPolicyRefusal(f"repository format rejected ({code}): {_redact_git_output(str(exc))}") from None


@tool
def repo_diff(
    repository: str,
    pull_request: int,
    mode: Literal["working", "staged", "base"] = "working",
    paths: tuple[str, ...] = (),
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
    failing_test: str | None = None,
    imported_modules: tuple[str, ...] = (),
    inputs: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Read a bounded working, staged, or base diff from the bound checkout.

    On a retained Worklink remediation turn, ``repository`` is the retained
    run's repository and ``pull_request`` is the incident's Chainlink issue id;
    retained scopes do not support ``mode='base'``.

    Before CI remediation, classify with mode='base', failing_test=<test path>
    and imported_modules=<repo-relative module paths imported by that test>,
    inputs=<repo-relative data/config/fixture/resource files read by that test>.
    All evidence paths must be repository-relative, without traversal.
    Remediate when the failing test or an imported module is in the published
    PR's changed paths, or when an inputs file is changed there. Local drafts
    never supply relevance. A trusted collaborator can post a whole PR comment:
    WORKLINK_REMEDIATION_SCOPE {"head": "<full sha>", "paths": ["tests/test_x.py"],
    "reason": "why this repair is needed"}. Author attestation and the current live
    head must match; stale/untrusted/malformed markers never widen scope.
    For an out-of-diff repair, pass paths=<exact intended edit paths> (defaults
    to the failing test only). Every requested path must be explicitly listed;
    globs/traversal are forbidden. Authorization is logged and returned in
    authorized_by and matched_paths; it permits only those exact edits.
    Without changed evidence or exact authorization, report the unrelated
    failure using pr_comment or operator escalation and leave the PR unchanged.
    Unknown or insufficient evidence calls for reporting, not a speculative edit.
    Classification returns action and edit_allowed in stdout JSON.
    """
    return _execute(
        runtime, repository, pull_request,
        GitDiff(mode, paths, failing_test, imported_modules, inputs),
    )


@tool
def repo_unmerged(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read unmerged-index records from the bound checkout."""
    return _execute(runtime, repository, pull_request, GitUnmerged())


_HISTORY_FILE_CAP = 2 * 1024 * 1024
_HISTORY_PAGE_CAP = 8192
_HISTORY_REVISION = re.compile(r"[0-9a-fA-F]{7,40}")


def _historical_blob(git: RepoGitTools, revision: str, path: str) -> tuple[str, int, str]:
    """Resolve only a regular blob in the immutable base/head ancestry."""
    if not isinstance(revision, str) or _HISTORY_REVISION.fullmatch(revision) is None:
        raise ToolPolicyRefusal("repository history rejected: revision must be a commit SHA")
    if not isinstance(path, str):
        raise ToolPolicyRefusal("repository history rejected: invalid path")
    _validate_path(path)
    scope = git._scope
    commit = git._checked(("rev-parse", "--verify", f"{revision}^{{commit}}")).stdout.strip()
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None:
        raise ToolPolicyRefusal("repository history rejected: invalid commit")
    # Object presence alone grants no authority: the commit must belong to a
    # lineage bound by this PR scope, even if another branch was fetched.
    if not any(
        result.returncode == 0 and not result.timed_out and not result.output_limited
        for bound in (scope.observed_base_sha, scope.observed_head_sha)
        for result in (git._raw(("merge-base", "--is-ancestor", commit, bound)),)
    ):
        raise ToolPolicyRefusal("repository history rejected: revision is outside base and head history")
    entry = git._checked(("ls-tree", "-z", commit, "--", f":(literal){path}")).stdout
    match = re.fullmatch(r"(100644|100755) blob ([0-9a-f]{40})\t([^\x00]+)\x00", entry)
    if match is None or match.group(3) != path:
        raise ToolPolicyRefusal("repository history rejected: source is not a regular file")
    blob = match.group(2)
    size_text = git._checked(("cat-file", "-s", blob)).stdout.strip()
    if not size_text.isascii() or not size_text.isdecimal():
        raise ToolPolicyRefusal("repository history rejected: invalid blob size")
    size = int(size_text)
    if size > _HISTORY_FILE_CAP:
        raise ToolPolicyRefusal("repository history rejected: file exceeds 2 MiB")
    return blob, size, match.group(1)


def _historical_bytes(git: RepoGitTools, blob: str, size: int) -> bytes:
    """Read binary object data directly, never via a model-visible Git result."""
    try:
        result = subprocess.run(
            (git._git, "-C", str(git._root), *_BASE_CONFIG,
             "--no-pager", "--no-optional-locks", "cat-file", "blob", blob),
            env=git.environment, capture_output=True, timeout=20, check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ToolException("repository history rejected: Git object read failed") from exc
    if result.returncode or len(result.stdout) != size:
        raise ToolException("repository history rejected: Git object read failed")
    return result.stdout


@contextmanager
def _history_file(
    runtime: ToolRuntime[AuthContext] | None, repository: str, pull_request: int,
    revision: str, path: str, *, write: bool,
) -> Iterator[tuple[RepoReviewState, bytes, str]]:
    if _retained_scope(runtime, repository, pull_request) is not None:
        raise _retained_refusal("repository history")
    state = _state(runtime, repository, pull_request)
    try:
        with hold_pr_checkout_lease(state.checkout_lease):
            context = getattr(runtime, "context", None)
            git = RepoGitTools(state, auth_context=context, enforce=True)
            git.validated_checkout_root()
            git._require("repo_restore_file" if write else "repo_file_at_revision",
                         RepoPRAction.WRITE if write else RepoPRAction.INSPECT)
            if write and getattr(getattr(context, "ifc_state", None), "has_untrusted_active_ingest", lambda: False)():
                raise ToolPolicyRefusal("repository history rejected: write blocked by untrusted ingest")
            blob, size, mode = _historical_blob(git, revision, path)
            yield state, _historical_bytes(git, blob, size), mode
    except GitRefusal as exc:
        raise ToolPolicyRefusal(f"repository history rejected: {exc.code}") from exc
    except RuntimeError as exc:
        raise ToolPolicyRefusal("repository history rejected: inactive checkout lease") from exc


def _restore_bytes(state: RepoReviewState, destination_path: str, content: bytes, mode: str) -> str:
    from mimir.access_control import _target_within_active_pr_checkout_lease

    root = Path(state.checkout_lease.path)
    if not isinstance(destination_path, str) or not destination_path or "\x00" in destination_path:
        raise ToolPolicyRefusal("repository restore rejected: invalid destination")
    requested = Path(destination_path)
    target = requested if requested.is_absolute() else root / requested
    if not _target_within_active_pr_checkout_lease(str(target), state):
        raise ToolPolicyRefusal("repository restore rejected: destination is outside writable checkout")
    relative = target.relative_to(root)
    if not relative.parts:
        raise ToolPolicyRefusal("repository restore rejected: destination must be a file")
    # Walk from the checkout using no-follow directory descriptors so a symlink
    # cannot redirect parent traversal outside the writable lease.
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary: str | None = None
    try:
        for part in relative.parts[:-1]:
            try:
                os.mkdir(part, dir_fd=fd)
            except FileExistsError:
                pass
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        name = relative.name
        try:
            existing = os.stat(name, dir_fd=fd, follow_symlinks=False)
        except FileNotFoundError:
            existing = None
        if existing is not None and not stat.S_ISREG(existing.st_mode):
            raise ToolPolicyRefusal("repository restore rejected: destination is not a regular file")
        temporary = f".repo-restore-{uuid.uuid4().hex}"
        out = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
        with os.fdopen(out, "wb") as stream:
            stream.write(content)
            # Set the committed mode explicitly: creation modes are filtered by umask.
            os.fchmod(stream.fileno(), 0o755 if mode == "100755" else 0o644)
        # Re-check the writable lease and destination immediately before replacement.
        if not _target_within_active_pr_checkout_lease(str(target), state):
            raise ToolPolicyRefusal("repository restore rejected: destination changed")
        try:
            current = os.stat(name, dir_fd=fd, follow_symlinks=False)
        except FileNotFoundError:
            current = None
        if current is not None and not stat.S_ISREG(current.st_mode):
            raise ToolPolicyRefusal("repository restore rejected: destination changed")
        os.replace(temporary, name, src_dir_fd=fd, dst_dir_fd=fd)
        temporary = None
    except OSError as exc:
        raise ToolPolicyRefusal("repository restore rejected: unsafe destination") from exc
    finally:
        if temporary is not None:
            os.unlink(temporary, dir_fd=fd)
        os.close(fd)
    return relative.as_posix()


@tool
def repo_restore_file(
    repository: str, pull_request: int, revision: str, source_path: str,
    destination_path: str, runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Use for byte-exact fixtures or restores from repository history into the scoped PR checkout.

    Copies a regular file from a base/head ancestor (up to 2 MiB) without
    sending its bytes through the model. Returns only destination, byte count,
    sha256, and Git mode (100644 or 100755). Preserves the committed executable
    bit. Not available in review or after untrusted active ingest.
    """
    with _history_file(runtime, repository, pull_request, revision, source_path, write=True) as (state, content, mode):
        destination = _restore_bytes(state, destination_path, content, mode)
        # Atomic replacement changes inode/stat data even for identical bytes.
        # Refresh before result attestation reads the index, without staging.
        git = RepoGitTools(state, auth_context=getattr(runtime, "context", None), enforce=True)
        git.validated_checkout_root()
        _refresh_lease_index(git)
        _publish_attested_lease_result(runtime, state)
        return {
            "destination": destination, "bytes": len(content),
            "sha256": hashlib.sha256(content).hexdigest(), "mode": mode,
        }


@tool
def repo_file_at_revision(
    repository: str, pull_request: int, revision: str, path: str,
    offset: int = 0, limit: int = 4096,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Read old versions from repository history in bounded, byte-exact pages.

    Use byte offset/limit to inspect long files. Maximum page size is 8192 bytes;
    larger limits are clamped and reported as limit_clamped_to: 8192.
    content is readable UTF-8 when the whole window decodes, otherwise base64
    (including split characters).
    encoding identifies the format; next_offset is null at EOF. Pages are
    never silently truncated. Decode each page according to encoding to recover exact bytes.
    """
    if type(offset) is not int or offset < 0 or type(limit) is not int or limit < 1:
        raise ToolPolicyRefusal(
            "repository history rejected: invalid page window: "
            f"offset must be an integer >= 0 and limit an integer 1..{_HISTORY_PAGE_CAP} "
            "(larger limits are clamped)"
        )
    limit_clamped = limit > _HISTORY_PAGE_CAP
    limit = min(limit, _HISTORY_PAGE_CAP)
    with _history_file(runtime, repository, pull_request, revision, path, write=False) as (state, content, _mode):
        if offset > len(content):
            raise ToolPolicyRefusal("repository history rejected: offset exceeds file size")
        end = min(len(content), offset + limit)
        window = content[offset:end]
        try:
            page_content = window.decode("utf-8")
            encoding = "utf-8"
        except UnicodeDecodeError:
            page_content = base64.b64encode(window).decode("ascii")
            encoding = "base64"
        _publish_attested_lease_result(runtime, state)
        result = {
            "encoding": encoding, "content": page_content,
            "offset": offset, "total_bytes": len(content),
            "next_offset": end if end < len(content) else None,
        }
        if limit_clamped:
            result["limit_clamped_to"] = _HISTORY_PAGE_CAP
        return result


@tool
def repo_stage(
    repository: str,
    pull_request: int,
    paths: tuple[str, ...],
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Stage only explicit repository-relative paths in the bound checkout.

    On a retained Worklink remediation turn, ``repository`` is the retained
    run's repository and ``pull_request`` is the incident's Chainlink issue id.
    """
    return _execute(runtime, repository, pull_request, GitStage(paths))


@tool
def repo_delete_paths(
    repository: str,
    pull_request: int,
    paths: tuple[str, ...],
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Delete 1..50 tracked regular files or symlinks from the active PR checkout and index.

    Requires repo.commit for this PR; unavailable to review-only or retained
    factory scopes. Use for review-requested removals, then repo_commit listing
    every staged path, including deletions. Paths must be literal checkout-relative
    file names: no absolute paths, traversal, globs, directories, untracked/ignored
    files, submodules or .git paths. Invalid batches change nothing and report a
    reason for each refused path. Returns deleted_paths and porcelain-v2 Git status.
    """
    return _execute(runtime, repository, pull_request, GitDeletePaths(paths))


@tool
def repo_commit(
    repository: str,
    pull_request: int,
    paths: tuple[str, ...],
    message: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
    conflict_evidence: tuple[ConflictResolutionEvidence, ...] = (),
) -> dict[str, Any]:
    """Stage explicit paths and commit them with server-owned Git identity.

    Include every staged path, including paths deleted by repo_delete_paths,
    except paths Git staged from this turn's repo_merge of the verified base.
    For that pending merge, list only paths you resolved or edited; the server
    derives the merge paths. The 256-path limit still applies to your paths.
    Already-staged deletions are committed without trying to re-add missing files;
    Git commit evidence names the deleted paths.
    On a retained Worklink remediation turn, ``repository`` is the retained
    run's repository and ``pull_request`` is the incident's Chainlink issue id.
    For pr_mergeability_conflicting, supply one conflict_evidence entry per
    conflicted path: path, base_property, base_verification, head_property,
    head_verification. Both sides' intent and verification are recorded in the
    merge commit. Run repo_test with no selectors; every configured leg of the
    default suite must pass at the merge commit.
    """
    return _execute(runtime, repository, pull_request, GitCommit(paths, message, conflict_evidence))


@tool
def repo_merge(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """The default way to update a PR branch with its base in every PR-remediation scope.

    Call immediately after repo_checkout, before working on reviews or CI.
    A retained repair first merges any verified forward move of the PR head.
    Merges the current tip from canonical origin after verifying descent from
    the scoped base. If clean, the merge commit already exists.
    On conflicts: repo_unmerged, resolve, repo_stage, then repo_commit listing
    only paths you resolved or edited (Git's merge-staged paths are included
    by the server). Run focused tests for changed and conflict-resolved paths
    before repo_push.
    In pr_mergeability_conflicting, provide per-path repo_commit conflict_evidence
    for conflicts. Run repo_test with no selectors after resolving them; every
    configured leg of the default suite must pass at the merge commit.
    After push, comment on each resolution and re-request review. Never rebase
    a conflicting scope.
    base_merge_limit_reached means local work is retained for a later turn.
    """
    return _execute(runtime, repository, pull_request, GitMerge())


@tool
def repo_merge_abort(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Abort a merge with Git's native preservation of local work.

    Refreshes stat-only changes without staging. Uncommitted conflict resolutions
    may be discarded by Git; real edits to other merge-touched paths can refuse
    the abort and are reported without a forced reset. Unrelated work is preserved.
    """
    return _execute(runtime, repository, pull_request, GitMergeAbort())


@tool
def repo_rebase(
    repository: str,
    pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Start a bound rebase. Abort an interrupted rebase rather than continuing.

    Available only on turns for history-rewrite event types in
    _HISTORY_REWRITE_EVENT_TYPES (mimir_cultivate/repository.py):
    `heartbeat_pr_maintenance`, `pr_changes_requested_stale`, `pr_ci_failure`.
    In other PR-remediation scopes, use repo_merge to update the branch with its base.
    Exact-bound maintenance rebases still require a fresh event if the base moves.
    """
    return _execute(runtime, repository, pull_request, GitRebase())


@tool
def repo_rebase_abort(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Abort an in-progress rebase in the bound checkout."""
    return _execute(runtime, repository, pull_request, GitRebaseAbort())


@tool
def repo_revert(
    repository: str,
    pull_request: int,
    commit: str,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Revert one full commit ID proven to be within bound head minus base."""
    return _execute(runtime, repository, pull_request, GitRevert(commit))


@tool
def repo_revert_abort(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Abort an in-progress revert in the bound checkout."""
    return _execute(runtime, repository, pull_request, GitRevertAbort())


@tool
def repo_push(
    repository: str, pull_request: int,
    runtime: ToolRuntime[AuthContext] = None,  # type: ignore[assignment]
) -> dict[str, Any]:
    """Publish HEAD to the scope's one PR branch after checking the verified live base.

    On base_remerged, nothing was pushed: run focused tests for this turn's changed
    paths and any conflict-resolved paths, then retry repo_push in the same repair.
    On merge_conflict, resolve and commit it in the active checkout before testing
    and retrying. A clean re-merge does not require a local full suite.
    If a repair was published with an undeclared test lane, post the returned
    ``publication_comment`` with ``pr_comment`` and wait for hosted CI at that head.
    """
    return _execute(runtime, repository, pull_request, GitPush())


def _bind_injected_runtime(repo_tool: StructuredTool) -> StructuredTool:
    callable_ = repo_tool.func or repo_tool.coroutine
    if callable_ is None:
        raise RuntimeError(f"repository tool {repo_tool.name!r} has no callable")
    callable_.__annotations__["runtime"] = ToolRuntime[AuthContext]
    if repo_tool.coroutine is None:
        # Keep the sync API, and join its worker on async cancellation before
        # the host releases a lock borrowed by this tool.
        @wraps(callable_)
        async def off_loop(*args: Any, **kwargs: Any) -> Any:
            return await run_pr_trust_check(callable_, *args, **kwargs)

        repo_tool.coroutine = off_loop
    repo_tool.args_schema = create_schema_from_function(
        repo_tool.name, callable_, filter_args=(), include_injected=True,
    )
    repo_tool.__dict__.pop("_injected_args_keys", None)
    return repo_tool


def _declared_test_suite_names(record: RepositoryConfig) -> tuple[str, ...]:
    names = tuple(suite.name for suite in record.test_suites)
    if not names or (record.test_command is not None and not any(
        suite.default for suite in record.test_suites
    )):
        names = ("default", *names)
    return names


def repository_test_suite_guidance(repository: str) -> str:
    """Current operator-owned declarations for remediation context, never authority."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        return ""
    try:
        inventory = RepositoryInventory.load(Path(home) / "repositories.yaml")
    except (OSError, RuntimeError, ValueError):
        return ""
    record = inventory.repository(repository)
    if record is None:
        return ""
    return (
        f"Declared repo_test suites for {record.slug}: "
        + ", ".join(_declared_test_suite_names(record))
        + ". " + _test_suite_ci_coverage(record)
        + ". Map a review's named lane or command to its matching declared suite "
        "and run repo_test(suite=<name>). If none matches, request that lane's "
        "suite name to obtain test_suite_unavailable. Record it as not run locally "
        "(no suite); publish the committed repair if configured runs passed and "
        "publication guards hold. Leave the undeclared lane to hosted CI."
    )


def _test_suite_ci_coverage(record: RepositoryConfig) -> str:
    """Only explicit operator declarations assert hosted-CI parity."""
    suites = {suite.name: suite for suite in record.test_suites}
    coverage = []
    for name in _declared_test_suite_names(record):
        suite = suites.get(name)
        coverage.append(
            f"{name}: hosted CI covers the same lane; local run advisory (ci_gated: true)"
            if suite is not None and suite.ci_gated else
            f"{name}: hosted CI coverage not declared; local run not advisory"
        )
    return "Hosted CI lane coverage (operator-declared): " + "; ".join(coverage)


def build_repo_test_tool() -> StructuredTool:
    """List current deployment declarations without mutating the shared tool."""
    home = os.environ.get("MIMIR_HOME", "").strip()
    if not home:
        return repo_test
    try:
        inventory = RepositoryInventory.load(Path(home) / "repositories.yaml")
    except (OSError, RuntimeError, ValueError):
        # Hints are not authority: invocation still validates configuration.
        return repo_test
    declarations = []
    for record in inventory.repositories:
        names = _declared_test_suite_names(record)
        declarations.append(
            f"{record.slug}: {', '.join(names)}. " + _test_suite_ci_coverage(record)
        )
    if not declarations:
        return repo_test
    return repo_test.model_copy(update={
        "description": repo_test.description + "\nConfigured suites by repository: "
        + "; ".join(declarations),
    })


REPO_TOOLS = tuple(_bind_injected_runtime(repo_tool) for repo_tool in (
    repo_checkout,
    repo_cleanup,
    repo_fetch,
    repo_status,
    repo_test,
    repo_exec,
    repo_format,
    repo_diff,
    repo_file_at_revision,
    repo_restore_file,
    repo_delete_paths,
    repo_unmerged,
    repo_stage,
    repo_commit,
    repo_merge,
    repo_merge_abort,
    repo_rebase,
    repo_rebase_abort,
    repo_revert,
    repo_revert_abort,
    repo_push,
))

__all__ = [
    "PRCheckoutLease", "acquire_pr_checkout_lease", "create_pr_checkout_lease",
    "recover_pr_checkout_lease", "cleanup_pr_checkout_lease",
    "hold_pr_checkout_lease", "active_pr_checkout_lease_for_path",
    "reclaim_expired_pr_checkout_leases", "configured_pr_checkout_lease_root",
    "list_pr_lease_recovery", "restore_pr_lease_recovery",
    "RepoGitTools", "RepoProjectTests", "GitRefusal", "ProjectTestRefusal",
    "GitFetch", "GitStatus", "GitDiff", "GitUnmerged", "GitStage",
    "GitDeletePaths", "GitDeleteResult", "GitCommit", "GitMerge", "GitMergeAbort", "GitRebase",
    "GitRebaseAbort", "GitRevert", "GitRevertAbort", "GitPush",
    "GitOperationResult", "ProjectTestResult", "REPO_TOOLS",
    "hardened_git_command", "retained_factory_git_runner",
    "retained_factory_snapshot_bundle", "retained_factory_subprocess_runner",
    "RepositoryConfig", "RepositoryInventory", "RepositoryTestSuite",
    "AllowedRootConfig", "valid_repository_slug", "ParityProbe",
    "LegacyObservation", "EffectEvidence", "AuditEvidence", "TypedProjection",
    "evaluate_typed_shadow", "run_parity",
    "offline_canary_probes", "write_parity_report", "was_agent_push",
    "was_verified_push", "was_superseded_by_own_push",
]
