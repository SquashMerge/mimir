"""Operator-side, provenance-pinned Cultivate Docker installer.

No credential is placed on a command line or in a generated build context.
The Docker and GitHub boundaries are deliberately injectable for offline tests.
"""

from __future__ import annotations

import argparse
import base64
from collections.abc import Collection, Iterable
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import getpass
import hashlib
from importlib import metadata, resources
import json
from urllib.parse import quote, urlsplit
import os
import platform
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.error
import urllib.request

import yaml

from mimir._reasoning_effort import validate_effort
from mimir.otel_credentials import sensitive_otlp_endpoint
from mimir.scaffold_docker import DEFAULT_BASE_IMAGE

from .release_resolver import ReleaseError, resolve_release
from .project_tools import (
    PROJECT_TOOLS_CONTEXT_FILES, ProjectToolsError, ResolvedProjectTools, RustupComponentTool, UvTool,
    _project_tools_command, is_project_tool_asset_file, project_tools_context, read_project_tools,
    render_project_tools_layer, resolve_project_tools, resolve_repository_snapshot,
    stage_project_tool_assets,
)
from .worklink.browser_environment import PLAYWRIGHT_CACHE_DIR, PLAYWRIGHT_ENV, browser_environment


# Saved deployments use this stdlib-only program, never the operator's current
# Mimir installation. The script is checked against its setup-time digest before
# execution; its input inventory is restricted to the two pinned wheel archives.
_BUILD_CONTEXT_HELPER = '''\
from pathlib import Path
import hashlib
import re
import shutil
import sys
import zipfile

destination = Path(sys.argv[1])
version, agent_hash, cultivate_hash = sys.argv[4:7]
inputs = (("mimir_agent", Path(sys.argv[2]), agent_hash),
          ("mimir_cultivate", Path(sys.argv[3]), cultivate_hash))
s6 = ("mimir/type", "mimir/run", "watchdog/type", "watchdog/run",
      "worklink-execd/type", "worklink-execd/run", "worklink-execd/dependencies.d/base",
      "user/contents.d/mimir", "user/contents.d/watchdog", "user/contents.d/worklink-execd",
      "worklink-opencode/type", "worklink-opencode/run", "worklink-opencode/dependencies.d/base",
      "user/contents.d/worklink-opencode")
scripts = ("base.sh", "users.sh", "executor.sh", "controller.sh", "bootstrap.sh",
           "service.sh", "verify_wheels.py", "worklink-opencode-service",
           "worklink-daemon-gate", "worklink-opencode-login")
if not version or destination.exists() and any(destination.iterdir()):
    raise SystemExit("invalid Docker context destination or version")
opened = {}
try:
    for name, path, digest in inputs:
        if (not path.is_file() or path.is_symlink() or
                not re.fullmatch(r"[0-9a-f]{64}", digest) or
                not re.fullmatch(re.escape(name) + "-" + re.escape(version) + r"-[A-Za-z0-9_.-]+\\.whl", path.name) or
                hashlib.sha256(path.read_bytes()).hexdigest() != digest):
            raise ValueError("wheel identity mismatch: " + name)
        opened[name] = zipfile.ZipFile(path)
    resources = [("mimir_agent", "mimir/docker_context/Dockerfile", "Dockerfile")]
    resources += [("mimir_agent", "mimir/docker_context/deploy/s6-overlay/s6-rc.d/" + name,
                   "deploy/s6-overlay/s6-rc.d/" + name) for name in s6]
    resources += [("mimir_cultivate", "mimir_cultivate/docker/" + name,
                   "plugins/cultivate/mimir_cultivate/docker/" + name) for name in scripts]
    for package, member, _ in resources:
        info = opened[package].getinfo(member)
        if info.is_dir() or (info.external_attr >> 16) & 0o170000 == 0o120000:
            raise ValueError("unsafe Docker context resource: " + member)
    destination.mkdir(parents=True, exist_ok=True)
    for package, member, target in resources:
        output = destination / target
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(opened[package].read(member))
        output.chmod((opened[package].getinfo(member).external_attr >> 16) & 0o777)
    wheels = destination / "plugins/cultivate/mimir_cultivate/docker/wheels"
    wheels.mkdir()
    for _, path, _ in inputs:
        shutil.copyfile(path, wheels / path.name)
finally:
    for archive in opened.values():
        archive.close()
'''


def _build_context_helper(host: str = "opencode") -> str:
    if host == "opencode":
        return _BUILD_CONTEXT_HELPER
    if host != "claude_code":
        raise ValueError("Worklink host must be opencode or claude_code")
    return _BUILD_CONTEXT_HELPER.replace(
        "if not version or destination.exists()", "scripts = tuple(n for n in scripts if n not in "
        "('worklink-opencode-service', 'worklink-daemon-gate', 'worklink-opencode-login'))\n"
        "s6 = tuple(n for n in s6 if 'worklink-opencode' not in n)\n"
        "if not version or destination.exists()")


# Tool defaults are explicit; repository declarations take precedence.
# GHSA-vc25-qg58-w57c affects cargo-nextest 0.9.125 through 0.9.149.
DEFAULT_NEXTEST_VERSION = "0.9.150"
DEFAULT_UV_VERSION = "0.11.0"
# https://github.com/astral-sh/uv/releases/download/<version>/sha256.sum,
# matched against the immutable GitHub release asset digests. Version overrides
# require a reviewed checksum pair here; never download trust data at build time.
UV_SHA256 = {
    "0.11.0": {
        "amd64": "cc0fbb42b3642125f600a55b0b095bea65cddaadb94c6ea2b6ba5d79c5825089",
        "arm64": "8e179ca110343a17f801444ff9ef117dba56ef5fc9f6a4c9bb77b318ddba5f24",
    },
    "0.11.1": {
        "amd64": "7c0c8069053e6e99e5911ff32b916be571f3419cd8e11bd28fb7da2c7dcaa553",
        "arm64": "1340e62da1ee3c1109764340e1247e8a1a232c30dde4a0f0548976dcaa90f06d",
    },
}
DEFAULT_SCCACHE_VERSION = "0.20.1"
DEFAULT_SCCACHE_CACHE_SIZE = "20G"
SCCACHE_DIR = "/var/cache/mimir-sccache"
SCCACHE_MIMIR_DIR = f"{SCCACHE_DIR}-mimir"
# Upstream release .tar.gz.sha256 files, also matched against GitHub asset digests.
# Version overrides never fetch trust data at build time: add reviewed pins here.
SCCACHE_SHA256 = {
    "0.20.1": {
        "amd64": "c9f6c5a3ae84d9da0956b28c357a365827bda33f3383647fc0b67484c74a5ea9",
        "arm64": "505324daad5fcbb1a3cab5d57d26ef42baf4d10b236df7de93a008196f1f2230",
    },
    "0.12.0": {
        "amd64": "b0e89ead6899224a4ba2b90e9073bf1ce036d95bab30f3dc33c1e1468bc4ad44",
        "arm64": "111ddd28fb108cb3e17edb69ab62cefe1dcc97b02e5006ff9c1330f4f2e78368",
    },
}
_MAX_TOOL_PIN_FILES = 64
_MAX_TOOL_PIN_FILE_BYTES = 64 * 1024
DEFAULT_SAGA_MODELS = {"openai": "gpt-6-luna", "anthropic": "claude-haiku-5-5",
                       "codex-plus": "gpt-5.6-luna", "claude-code": "sonnet"}
DEFAULT_SAGA_EFFORT = "low"
LOCAL_MODEL = "voyageai/voyage-4-nano"
EMBEDDING_MODELS = {"local": ("local", LOCAL_MODEL, 1024, None),
                    "openai": ("openai", "text-embedding-3-small", 1536, "OPENAI_API_KEY"),
                    "voyage": ("voyage", "voyage-4-lite", 1024, "VOYAGE_API_KEY")}

PAT_HELP = (
    "Create a fine-grained PAT at https://github.com/settings/personal-access-tokens/new: "
    "resource owner = the owner of the target repository (the organization for an org repo; "
    "the org may require approval under Settings, Personal access tokens); "
    "repository access = only the target repository; Contents, Pull requests, Issues: Read and write; "
    "Actions, Commit statuses, Metadata: Read-only; optional Workflows: Read and write "
    "to push changes under .github/workflows/. Invite the bot as a Write collaborator on the repository "
    "and have the bot accept the invitation before continuing."
)
DISCORD_BOT_SETUP = """Discord bot setup:
1. Create an application and bot in the Discord Developer Portal at https://discord.com/developers/applications.
2. Under Bot, enable Message Content Intent (and Server Members Intent if your server requires member-role admission). The bridge also uses default message and reaction gateway intents.
3. Copy the bot token; enter it at the hidden DISCORD_TOKEN prompt.
4. In OAuth2, use the bot scope and View Channels, Send Messages, Read Message History, Add Reactions and Attach Files permissions. Invite via https://discord.com/oauth2/authorize?client_id=<application-id>&scope=bot&permissions=101440
5. Enable Developer Mode in Discord, right-click the alert text channel and copy its numeric channel ID.
"""
SLACK_BOT_SETUP = """Slack bot setup:
1. Create an app at https://api.slack.com/apps for your workspace.
2. Enable Socket Mode; create an app-level token (xapp-...) with connections:write.
3. Under OAuth & Permissions add bot scopes: chat:write, channels:history, groups:history, im:history, im:write, mpim:history, reactions:write, users:read, users:read.email, files:write. Subscribe to message.channels, message.groups, message.im, message.mpim, app_mention and reaction_added events used by the bridge.
4. Install the app to the workspace and copy the bot token (xoxb-...).
5. Invite the bot to the alert channel and copy its channel ID (starts with C or G).
"""
_PUSH_PROBE_FAILED = "CULTIVATE_PUSH_PROBE_FAILED"
_PUSH_PROBE_HELP = (
    "Token cannot push to the target repository. Recreate the fine-grained PAT with "
    "resource owner = the repository owner (the organization for an org repo), "
    "repository access = only the target repository, and Contents: Read and write; "
    "get organization approval if required."
)
_PUSH_PROBE_UNREACHABLE = "CULTIVATE_PUSH_PROBE_UNREACHABLE"
_PUSH_PROBE_UNREACHABLE_HELP = (
    "Push probe could not reach the remote (network or GitHub error); retry setup."
)
_CULTIVATE_DEFAULT_SKILLS = ("github-poller", "github-ci-watch", "github", "review", "tracker-poller")
_TRACKER_CHOICES = ("github-issues", "linear", "jira")
_TRACKER_ADAPTERS = {"github-issues": "github_issues", "linear": "linear", "jira": "jira"}
_JIRA_PROJECT_KEY = re.compile(r"[A-Z][A-Z0-9_]{1,9}")
_JIRA_SITE = re.compile(r"[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+")
_JIRA_SITE_ADAPTER = re.compile(r"[a-z0-9.-]{1,253}")
_JIRA_ACCOUNT_ID = re.compile(r"[A-Za-z0-9:_-]{1,128}")
_WORKLINK_EDITED = "CULTIVATE_WORKLINK_EDITED"
_WORKLINK_EDITED_HELP = ("worklink.yaml was edited by hand and differs from what setup would write; "
                         "review it, or rerun setup with --force to replace it.")
_JIRA_PERMISSION_HELP = (
    "Jira service account id (accountId). The service account needs Browse Projects on each "
    "--jira-project, Add Comments, and Transition Issues when transitions or close_on_merge are set. "
    "The adapter also calls the user, group and project-role endpoints, GET /rest/api/3/user, "
    "GET /rest/api/3/user/groups (for --jira-trusted-group), GET /rest/api/3/project/{key}/role and "
    "GET /rest/api/3/project/{key}/role/{id} (for --jira-trusted-role), alongside "
    "POST /rest/api/3/search/jql, GET /rest/api/3/issue/{key}, POST /rest/api/3/issue/{key}/comment and "
    "GET/POST /rest/api/3/issue/{key}/transitions. Grant the service account read access to the "
    "configured groups and roles (Jira may require the \"Browse users and groups\" global permission or "
    "project administration) and verify that each endpoint returns 200 for it. A 401 or 403 fails closed: "
    "no Jira issue is delivered, and the poller writes the stderr code adapter_unavailable:jira:http_403."
)
_LINEAR_KEY_HELP = (
    "Read the Linear access token from a mode-600 file (never from argv). Use the access token of a Linear "
    "OAuth app installed with actor=app and the app:assignable scope; the bot is set as the issue's delegate."
)
_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_.-]*")
_BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*")
_EMAIL = re.compile(r"[^\s@]+@[^\s@]+\.[^\s@]+")
_DEBIAN_PACKAGE = re.compile(r"[a-z0-9][a-z0-9+.-]+(?:=[0-9][A-Za-z0-9.+:~-]*)?")
_ALERT_ENV_KEYS = frozenset({"MIMIR_OPERATOR_ALERT_CHANNEL", "DISCORD_TOKEN", "SLACK_BOT_TOKEN",
                            "SLACK_APP_TOKEN", "MIMIR_DISCORD_ALLOWED_CHANNELS",
                            "MIMIR_DISCORD_REQUIRE_MENTION", "MIMIR_SLACK_ALLOWED_CHANNELS",
                            "MIMIR_SLACK_REQUIRE_MENTION"})
_TRACING_ENV_KEYS = frozenset({"MIMIR_TRACING_ENABLED", "MIMIR_OTLP_ENDPOINT",
                              "MIMIR_OTEL_SERVICE_NAME", "MIMIR_TRACING_CAPTURE_CONTENT",
                              "OTEL_EXPORTER_OTLP_HEADERS"})
_DOCKER_ARCHITECTURES = {"linux/amd64": "x86_64", "linux/arm64": "aarch64"}
# Cultivate deployments share the root Dockerfile's pinned base, so saved
# Debian package names and wheel tags stay valid across setups (#2121).
_PYTHON_BASE_IMAGE = DEFAULT_BASE_IMAGE


class SetupError(Exception):
    """Actionable error; never include an untrusted response body or a secret."""


class _CodexLoginRequired(SetupError):
    """The probe ran successfully and found missing or invalid subscription auth."""


class _CommandFailed(SetupError):
    """A failed command; only a caller that redacts may relay its output."""

    def __init__(self, message: str, output: str, *, stdout: str = "") -> None:
        super().__init__(message)
        self.output = output
        self.stdout = stdout


class _CommandTimedOut(SetupError):
    """A timeout diagnostic built only from the setup step and its time limit."""

    def __init__(self, step: str, seconds: float) -> None:
        if seconds >= 3600 and seconds % 3600 == 0:
            limit = f"{seconds / 3600:g} hours"
        elif seconds >= 60 and seconds % 60 == 0:
            limit = f"{seconds / 60:g} minutes"
        else:
            limit = f"{seconds:g} seconds"
        super().__init__(f"{step} timed out after {limit}. Finished image layers are cached, "
                         "so retrying setup will continue from there.")


_SECRET_ENV_NAME = re.compile(r"KEY|TOKEN|SECRET|PASSWORD|PAT\b|OTLP_HEADERS", re.IGNORECASE)
_SECRET_PATTERNS = (
    re.compile(r"\b(?:gh[pousr]_|github_pat_)[A-Za-z0-9_]{16,}"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"),
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"(?i)\b([A-Z0-9_]*(?:KEY|TOKEN|SECRET|PASSWORD))=\S+"),
)
_BUILD_TAIL_LINES = 40


def _redacted_tail(output: str, known: Iterable[str], *, lines: int = _BUILD_TAIL_LINES) -> str:
    """The last ``lines`` lines of build output with every known secret removed.

    Redact each complete line before bounding it: a secret that crosses the
    length limit would otherwise no longer match its known value, and its
    prefix would be printed.
    """
    secrets = sorted({value for value in known if isinstance(value, str) and len(value) >= 8},
                     key=len, reverse=True)
    tail = [line for line in output.replace("\r", "\n").splitlines() if line.strip()][-lines:]
    rendered = []
    for line in tail:
        for secret in secrets:
            line = line.replace(secret, "<redacted>")
        for pattern in _SECRET_PATTERNS:
            line = pattern.sub(
                lambda match: (match.group(1) + "=<redacted>") if match.groups() else "<redacted>", line,
            )
        rendered.append(line[:300])
    return "\n".join(rendered)


def _deployment_secrets(deploy: Path, values: dict[str, str]) -> list[str]:
    """Secret-named values setup holds or the deployment's compose.env stores."""
    found = [value for name, value in values.items() if _SECRET_ENV_NAME.search(name)]
    try:
        for line in (deploy / "compose.env").read_text().splitlines():
            name, separator, value = line.partition("=")
            if separator and _SECRET_ENV_NAME.search(name):
                found.append(value.strip())
    except OSError:
        pass
    return found


def _installed_license() -> tuple[bytes, str]:
    """Read the wheel resource (or its editable-distribution source), never cwd."""
    dist = metadata.distribution("mimir-cultivate")
    resource = resources.files("mimir_cultivate").joinpath("LICENSE")
    if resource.is_file():
        return resource.read_bytes(), dist.version
    # Hatch editable installs expose the source package, with LICENSE beside it.
    source_license = Path(__file__).resolve().parent.parent / "LICENSE"
    if source_license.is_file():
        return source_license.read_bytes(), dist.version
    raise SetupError("Installed Cultivate license is missing; reinstall mimir-cultivate before setup.")


def _license_gate(args: argparse.Namespace) -> None:
    license_bytes, version = _installed_license()
    digest = hashlib.sha256(license_bytes).hexdigest()
    config = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    record = config / "mimir" / "cultivate-license-accepted.json"
    try:
        prior = json.loads(record.read_text())
    except (OSError, ValueError):
        prior = {}
    if isinstance(prior, dict) and prior.get("sha256") == digest:
        return
    print("Cultivate uses the Business Source License 1.1 (BSL 1.1), NOT core Mimir's MIT license.")
    print(license_bytes.decode("utf-8"))
    if not getattr(args, "accept_license", False):
        if not sys.stdin.isatty():
            raise SetupError("Review the license above, then pass --accept-license for non-interactive setup.")
        try:
            accepted = input("Accept this license? Type yes or accept: ").strip().lower()
        except EOFError:
            accepted = ""
        if accepted not in {"yes", "accept"}:
            raise SetupError("Cultivate license not accepted; nothing was written.")
    record.parent.mkdir(parents=True, exist_ok=True)
    _write(record, json.dumps({"sha256": digest, "version": version,
                              "accepted_at": datetime.now(timezone.utc).isoformat()}, indent=2) + "\n",
           mode=0o600, replace=True)


def validate(name: str, value: str) -> str:
    """Validate fields before any side effect or command interpolation."""
    if (name in {"model_spec", "saga_model_spec"} and value.lstrip().startswith("claude-code:")
            and any(ord(char) < 32 or ord(char) == 127 for char in value)):
        raise SetupError("Invalid Claude model specification; control characters are not allowed.")
    value = value.strip()
    if name == "repo":
        from .repository import valid_repository_slug

        ok = valid_repository_slug(value) and all(p not in {".", ".."} for p in value.split("/"))
    elif name in {"bot_login", "owner", "display_name"}:
        ok = bool(_NAME.fullmatch(value)) if name != "display_name" else bool(value) and "\n" not in value
    elif name in {"bot_email", "owner_email"}:
        ok = bool(_EMAIL.fullmatch(value))
    elif name == "branch":
        ok = bool(_BRANCH.fullmatch(value)) and ".." not in value and "//" not in value and not value.endswith("/")
    elif name == "model_spec":
        ok = bool(re.fullmatch(r"(openai|anthropic|codex-plus):[A-Za-z0-9_.-]+", value)
                  or re.fullmatch(r"claude-code:[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}", value))
    elif name == "saga_model_spec":
        ok = bool(re.fullmatch(r"(openai|anthropic|codex-plus):[A-Za-z0-9_.-]+(?::[A-Za-z0-9_.-]+)?", value)
                  or re.fullmatch(r"claude-code:[A-Za-z0-9][A-Za-z0-9._/-]{0,255}(?::[A-Za-z0-9_.-]+)?", value))
        if ok and value.count(":") == 2:
            provider, _, effort = value.split(":")
            try:
                validate_effort(provider, effort)
            except ValueError as exc:
                raise SetupError(f"Invalid saga model spec: {exc}") from None
    elif name == "embedding":
        ok = value == "local" or bool(re.fullmatch(r"(openai|voyage):[A-Za-z0-9_.-]+", value))
    elif name == "review_tests":
        ok = value in {"targeted", "full", "none"}
    elif name == "auto_review":
        ok = value in {"all", "requested-only"}
    elif name == "worklink_gate":
        ok = value in {"local", "ci"}
    elif name in {"test_command", "quick_gate_command"}:
        ok = bool(value) and "\n" not in value and "\r" not in value
    elif name == "port":
        ok = value.isdigit() and 1 <= int(value) <= 65535
    else:
        ok = bool(value) and not any(c in value for c in "\r\n\0")
    if not ok:
        raise SetupError(f"Invalid {name.replace('_', ' ')}; supply a valid {name.replace('_', ' ')} (see --help).")
    return value


def _tracker_settings(args: argparse.Namespace, previous: dict) -> tuple[list[str], dict[str, object]]:
    """Resolve the tracker set and its non-secret settings; flags override, saved values persist."""
    requested = getattr(args, "tracker", None)
    if requested is None:
        saved = previous.get("trackers", [])
        if not isinstance(saved, list) or any(t not in _TRACKER_CHOICES for t in saved):
            raise SetupError("Invalid trackers in manifest.json; reconcile it before retrying.")
        trackers = sorted(set(saved))
    elif "none" in requested:
        if set(requested) != {"none"}:
            raise SetupError("--tracker none cannot be combined with another tracker.")
        trackers = []
    else:
        trackers = sorted(set(requested))
    saved_settings = previous.get("tracker_settings", {})
    if not isinstance(saved_settings, dict):
        raise SetupError("Invalid tracker settings in manifest.json; reconcile it before retrying.")
    settings: dict[str, object] = {}
    for key in ("jira_site", "jira_account_id"):
        value = getattr(args, key, None)
        value = saved_settings.get(key) if value is None else value
        if value is not None:
            if not isinstance(value, str):
                raise SetupError(f"Invalid {key.replace('_', ' ')} in manifest.json; reconcile it before retrying.")
            settings[key] = value.strip().lower() if key == "jira_site" else value.strip()
    for key in ("jira_projects", "jira_trusted_groups", "jira_trusted_roles"):
        value = getattr(args, key, None)
        value = saved_settings.get(key, []) if value is None else value
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise SetupError(f"Invalid {key.replace('_', ' ')} in manifest.json; reconcile it before retrying.")
        settings[key] = sorted({v.strip() for v in value})
    if "jira" in trackers:
        site = settings.get("jira_site")
        if not site or not (_JIRA_SITE_ADAPTER.fullmatch(site) and _JIRA_SITE.fullmatch(site)):
            raise SetupError("Invalid Jira site; pass --jira-site as a host without scheme, such as example.atlassian.net.")
        account = settings.get("jira_account_id")
        if not account or not _JIRA_ACCOUNT_ID.fullmatch(account):
            raise SetupError("Invalid Jira account id; pass --jira-account-id (see --help for the required permissions).")
        if not settings["jira_projects"] or any(not _JIRA_PROJECT_KEY.fullmatch(k) for k in settings["jira_projects"]):
            raise SetupError("Invalid Jira projects; pass at least one --jira-project key such as PROJ.")
        trusted = settings["jira_trusted_groups"] + settings["jira_trusted_roles"]
        if not trusted or any(not v or not v.isprintable() for v in trusted):
            raise SetupError("Invalid Jira trust settings; pass --jira-trusted-group or --jira-trusted-role.")
    return trackers, settings


def _tracker_config(trackers: list[str], settings: dict[str, object]) -> dict[str, object] | None:
    """The setup-owned ``tracker:`` section of worklink.yaml, or None when no tracker is selected."""
    if not trackers:
        return None
    adapters: dict[str, object] = {}
    for name in trackers:
        if name == "jira":
            adapter: dict[str, object] = {"account_id": settings["jira_account_id"],
                                          "projects": settings["jira_projects"]}
            if settings["jira_trusted_groups"]:
                adapter["trusted_groups"] = settings["jira_trusted_groups"]
            if settings["jira_trusted_roles"]:
                adapter["trusted_project_roles"] = settings["jira_trusted_roles"]
            adapters["jira"] = adapter
        else:
            adapters[_TRACKER_ADAPTERS[name]] = {}
    return {"close_on_merge": False, "adapters": adapters}


def validate_system_packages(packages: list[str]) -> list[str]:
    """Validate apt arguments, including any values loaded from a previous manifest."""
    normalized = []
    for entry in packages:
        package = entry.strip() if isinstance(entry, str) else entry
        if not isinstance(package, str) or not _DEBIAN_PACKAGE.fullmatch(package):
            raise SetupError(f"Invalid system package {entry!r}; use comma-separated Debian package names, optionally =version.")
        normalized.append(package)
    return normalized


def _field(args: argparse.Namespace, name: str, explanation: str, *, default: str | None = None) -> str:
    value = getattr(args, name, None) or os.environ.get("MIMIR_CULTIVATE_" + name.upper())
    if value is None:
        if not sys.stdin.isatty():
            if default is None:
                raise SetupError(f"Missing {name.replace('_', ' ')}; pass --{name.replace('_', '-')} or MIMIR_CULTIVATE_{name.upper()}.")
            value = default
        else:
            print(explanation)
            value = input(f"{name.replace('_', ' ').title()} [{default or 'required'}]: ").strip() or default
    return validate(name, value or "")


def _secret(args: argparse.Namespace, name: str, explanation: str, *, previous: str | None = None,
            optional_clear: bool = False) -> str:
    sources = [getattr(args, name + "_file", None), getattr(args, name + "_stdin", False)]
    if sources[0] is not None and sources[1]:
        raise SetupError(f"Choose only one source for {name.replace('_', ' ')}.")
    if sources[0] is not None:
        path = Path(sources[0])
        if not path.is_file() or path.stat().st_mode & 0o077:
            raise SetupError(f"{name.replace('_', ' ')} file must exist and have mode 600 (chmod 600 <file>); no key was read.")
        value = path.read_text(encoding="utf-8").strip()
    elif sources[1]:
        value = sys.stdin.readline().strip()
    else:
        value = os.environ.get("MIMIR_CULTIVATE_" + name.upper())
        if value is None or (not value and not optional_clear):
            value = previous
        if value is None:
            if not sys.stdin.isatty():
                raise SetupError(f"Missing {name.replace('_', ' ')}; use --{name.replace('_', '-')}-file, --{name.replace('_', '-')}-stdin or MIMIR_CULTIVATE_{name.upper()}.")
            print(explanation)
            value = getpass.getpass(f"{name.replace('_', ' ').title()}: ")
    if (not value and not optional_clear) or any(c in value for c in "\r\n\0"):
        raise SetupError(f"Invalid {name.replace('_', ' ')}; provide a single non-empty line.")
    return value


def _claude_token(args: argparse.Namespace, *, previous: str | None = None) -> str:
    """Subscription credentials come only from explicit input or the saved env."""
    file = getattr(args, "claude_token_file", None)
    stdin = getattr(args, "claude_token_stdin", False)
    if file is not None and stdin:
        raise SetupError("Choose only one source for claude token.")
    guidance = "Run claude setup-token with the official CLI, then supply its OAuth token"
    if file is not None or stdin:
        return _secret(args, "claude_token", guidance + " (input hidden).")
    if previous is not None:
        value = previous.strip()
    else:
        if not sys.stdin.isatty():
            raise SetupError(guidance + " using --claude-token-file or --claude-token-stdin.")
        print(guidance + "; input is hidden.")
        value = getpass.getpass("Claude OAuth token: ").strip()
    if not value or any(c in value for c in "\r\n\0"):
        raise SetupError("Invalid claude token; provide a single non-empty OAuth token from claude setup-token.")
    return value


_CLAUDE_CLI = {"@anthropic-ai/claude-code": "2.1.326"}


def _worklink_toolchain() -> dict:
    return {"host": "claude_code", "packages": {
        **_CLAUDE_CLI,
        "claude-code-feature-factory": "0.15.1", "feature-factory": "0.15.1",
    }}


def _agent_toolchain() -> dict:
    """What a Claude agent adds to an image with OpenCode builders."""
    return {"packages": _CLAUDE_CLI}


def _worklink_host(previous: dict, spec: str) -> str:
    """The builders' host: a new deployment follows its model, an existing one keeps its host."""
    selected = previous.get("worklink_toolchain")
    if selected is not None and selected != _worklink_toolchain():
        raise SetupError("Invalid Worklink toolchain in manifest.json; use a fresh deployment directory.")
    claude = spec.startswith("claude-code:")
    if selected is not None and not claude:
        raise SetupError("This deployment's builders run on Claude Code, so its agent needs a claude-code:* model, "
                         "even with --force; use a fresh --deploy directory for another provider.")
    return "claude_code" if selected is not None or (claude and not previous) else "opencode"


def _compose_value(env: dict[str, str], name: str) -> str:
    """A compose.env value as Compose reads it: what the quotes hold, or the text before a comment."""
    value = env.get(name, "").strip()
    quoted = re.match(r"""(["'])(.*?)\1""", value)
    return quoted.group(2) if quoted else value.partition(" #")[0].rstrip()


def _deployment_env(deploy: Path) -> tuple[str, dict[str, str]]:
    path = deploy / "compose.env"
    text = path.read_text() if path.is_file() else ""
    return text, dict(line.split("=", 1) for line in text.splitlines() if re.match(r"^[A-Z_][A-Z0-9_]*=", line))


def _kept_builder_model(previous: dict, env: dict[str, str]) -> str:
    """The model that OpenCode builders keep under a Claude agent; refuse what cannot work."""
    agent = _compose_value(env, "MIMIR_MODEL_SPEC")
    builders = (_compose_value(env, "MIMIR_WORKLINK_MODEL_SPEC")
                or str(previous.get("worklink_model_spec") or agent))
    # Provider API keys would be dropped, and the way back would be refused.
    other = agent.split(":")[0] not in {"", "codex-plus", "claude-code"}
    if other or not re.fullmatch(r"codex-plus:[A-Za-z0-9_.-]+(#[a-z]+)?", builders):
        raise SetupError(
            "Nothing was changed. A Claude agent with OpenCode builders needs builders on a codex-plus:* model and "
            f"the deployment's Codex login. In compose.env MIMIR_MODEL_SPEC is {agent!r}, and the builders' model is "
            f"{builders!r}. " + ("Only a codex-plus:* agent can switch, not one with an API key." if other else
                                 "If the builders do use the Codex login, set MIMIR_WORKLINK_MODEL_SPEC="
                                 "codex-plus:<model> there before retrying."))
    effort = _compose_value(env, "MIMIR_MODEL_REASONING_EFFORT")
    if effort != "none":
        # The agent refuses to start with a level its provider does not know.
        try:
            validate_effort("claude-code", effort)
        except ValueError as exc:
            raise SetupError(f"Nothing was changed. MIMIR_MODEL_REASONING_EFFORT in compose.env: {exc}. OpenCode "
                             "builders use it too; keep their level with MIMIR_WORKLINK_REASONING_EFFORT.") from None
    return builders


def _route_preflight(args: argparse.Namespace) -> tuple[Path, dict, str | None]:
    """Resolve the selected target and refuse switches before any persistence."""
    deploy = Path(_field(
        args, "deploy", "Deployment directory: choose a private local directory for Docker files and web key.",
        default=str(Path.cwd() / "cultivate-agent"),
    )).expanduser().resolve()
    manifest = deploy / "manifest.json"
    if not manifest.exists():
        return deploy, {}, None
    try:
        previous = json.loads(manifest.read_text())
    except (OSError, ValueError):
        raise SetupError("Cannot read previous settings from manifest.json; reconcile it before retrying.") from None
    if not isinstance(previous, dict):
        raise SetupError("Invalid manifest.json; reconcile it before retrying.")
    spec = _field(args, "model_spec", "Model spec: claude-code:model, codex-plus:model, openai:model or anthropic:model.")
    if _worklink_host(previous, spec) == "opencode" and spec.startswith("claude-code:"):
        _kept_builder_model(previous, _deployment_env(deploy)[1])
    return deploy, previous, spec


def _tracing_settings(args: argparse.Namespace, previous: dict, prior: dict[str, str], slug: str
                      ) -> tuple[dict[str, str], dict[str, object]]:
    """Resolve setup-owned tracing settings without exposing collector credentials."""
    endpoint = getattr(args, "otlp_endpoint", None)
    if endpoint is None:
        endpoint = os.environ.get("MIMIR_CULTIVATE_OTLP_ENDPOINT")
    if endpoint is None:
        endpoint = prior.get("MIMIR_OTLP_ENDPOINT")
    if endpoint is None and not previous and sys.stdin.isatty():
        endpoint = input("OTLP collector base URL (optional; leave blank to disable): ").strip()
    if endpoint == "none" or endpoint == "":
        endpoint = None
    if endpoint is not None:
        if sensitive_otlp_endpoint(endpoint):
            raise SetupError("Invalid OTLP endpoint; use an http(s) base URL without credentials or userinfo.")
        if urlsplit(endpoint).path.rstrip("/").endswith("/v1/traces"):
            raise SetupError("OTLP endpoint must be a base URL; remove the trailing /v1/traces (Mimir appends it).")

    service = getattr(args, "otel_service_name", None)
    service = service if service is not None else os.environ.get("MIMIR_CULTIVATE_OTEL_SERVICE_NAME")
    service = service if service is not None else prior.get("MIMIR_OTEL_SERVICE_NAME")
    capture = getattr(args, "tracing_capture_content", None)
    capture = capture if capture is not None else os.environ.get("MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT")
    capture = capture if capture is not None else prior.get("MIMIR_TRACING_CAPTURE_CONTENT")
    headers_requested = (getattr(args, "otlp_headers_file", None) is not None or
                         getattr(args, "otlp_headers_stdin", False) or
                         os.environ.get("MIMIR_CULTIVATE_OTLP_HEADERS") is not None)
    if endpoint is None:
        if service is not None and (getattr(args, "otel_service_name", None) is not None or
                                    os.environ.get("MIMIR_CULTIVATE_OTEL_SERVICE_NAME") is not None):
            raise SetupError("OTLP endpoint is required when setting the OTel service name.")
        if capture is not None and (getattr(args, "tracing_capture_content", None) is not None or
                                    os.environ.get("MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT") is not None):
            raise SetupError("OTLP endpoint is required when setting tracing capture content.")
        if headers_requested:
            raise SetupError("OTLP endpoint is required when setting collector headers.")
        return {}, {"tracing_enabled": False, "otlp_headers_present": False}
    if service is None and sys.stdin.isatty():
        service = input(f"OTel service name [cultivate-{slug.replace('/', '-')}]: ").strip() or None
    service = validate("otel_service_name", service or "cultivate-" + slug.replace("/", "-"))
    if capture is None and sys.stdin.isatty():
        capture = input("Capture trace content? [no]: ").strip() or "no"
    if capture is None:
        capture_enabled = False
    elif isinstance(capture, bool):
        capture_enabled = capture
    elif capture.lower() in {"1", "true", "yes", "on"}:
        capture_enabled = True
    elif capture.lower() in {"0", "false", "no", "off"}:
        capture_enabled = False
    else:
        raise SetupError("Invalid tracing capture content; use true or false.")
    headers = None
    if headers_requested:
        headers = _secret(args, "otlp_headers", "Collector headers (input hidden).", optional_clear=True) or None
    elif "OTEL_EXPORTER_OTLP_HEADERS" in prior:
        headers = prior["OTEL_EXPORTER_OTLP_HEADERS"]
    elif sys.stdin.isatty():
        headers = getpass.getpass("OTLP collector headers (optional; hidden): ").strip() or None
    if headers is not None and (not headers or any(c in headers for c in "\r\n\0")):
        raise SetupError("Invalid OTLP headers; provide a single non-empty line.")
    env = {"MIMIR_TRACING_ENABLED": "1", "MIMIR_OTLP_ENDPOINT": endpoint,
           "MIMIR_OTEL_SERVICE_NAME": service,
           "MIMIR_TRACING_CAPTURE_CONTENT": "1" if capture_enabled else "0"}
    if headers is not None:
        env["OTEL_EXPORTER_OTLP_HEADERS"] = headers
    return env, {"tracing_enabled": True, "otlp_headers_present": headers is not None}


def _alert_settings(args: argparse.Namespace, owner: str, previous: dict, prior_env: dict[str, str]):
    from mimir.web_channels import web_channel_for_identity

    adapter = getattr(args, "operator_alert_adapter", None)
    if adapter is None:
        adapter = previous.get("operator_alert_adapter") if isinstance(previous, dict) else None
    if adapter is None:
        adapter = (input("Where should operator alerts go? [web/discord/slack/none] ").strip().lower() or "none") if sys.stdin.isatty() else "none"
    if not isinstance(adapter, str) or adapter not in {"web", "discord", "slack", "none"}:
        raise SetupError("Invalid operator alert adapter; choose web, discord, slack or none.")
    channel = None
    updates = {}
    if adapter in {"discord", "slack"}:
        print(DISCORD_BOT_SETUP if adapter == "discord" else SLACK_BOT_SETUP)
        channel = getattr(args, "operator_alert_channel_id", None) or (
            previous.get("operator_alert_channel_id") if previous.get("operator_alert_adapter") == adapter else None
        )
        if channel is None:
            if not sys.stdin.isatty():
                raise SetupError("Missing operator alert channel ID; pass --operator-alert-channel-id.")
            channel = input("Operator alert channel ID: ").strip()
        pattern = r"[0-9]{15,22}" if adapter == "discord" else r"[CG][A-Z0-9]{8,}"
        if not isinstance(channel, str) or not re.fullmatch(pattern, channel):
            raise SetupError("Invalid operator alert channel ID; check the channel ID for the chosen adapter.")
        names = ("discord_token",) if adapter == "discord" else ("slack_bot_token", "slack_app_token")
        for name in names:
            key = name.upper()
            value = _secret(args, name, f"{key}: copy it from your bot setup; input is hidden.", previous=prior_env.get(key))
            if (adapter == "discord" and any(c.isspace() for c in value)) or (
                name == "slack_bot_token" and not re.fullmatch(r"xoxb-[A-Za-z0-9-]+", value)
            ) or (name == "slack_app_token" and not re.fullmatch(r"xapp-[A-Za-z0-9-]+", value)):
                raise SetupError(f"Invalid {key} format; check the bot token.")
            updates[key] = value
        prefix = adapter.upper()
        updates.update({f"MIMIR_{prefix}_ALLOWED_CHANNELS": channel,
                        f"MIMIR_{prefix}_REQUIRE_MENTION": "true"})
        updates["MIMIR_OPERATOR_ALERT_CHANNEL"] = adapter + "-" + channel
    elif adapter == "web":
        updates["MIMIR_OPERATOR_ALERT_CHANNEL"] = web_channel_for_identity(owner)
    else:
        print("Operator alerts disabled; rerun setup with --operator-alert-adapter web, discord or slack to enable them.")
    return adapter, channel, updates


def _request(url: str, token: str, *, method: str = "GET") -> tuple[int, object]:
    request = urllib.request.Request(url, headers={
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "mimir-cultivate-setup",
    }, method=method)
    if "/releases/tags/" in urlsplit(url).path:
        request.add_unredirected_header("Authorization", "Bearer " + token)
    else:
        request.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        # GitHub error bodies can reflect credentials; never include them in errors.
        return exc.code, {}
    except (OSError, ValueError) as exc:
        raise SetupError("GitHub connection failed; check network access and retry.") from None


def validate_token(token: str, bot: str, slug: str, request=_request) -> None:
    """Check identity, collaborator role and readable endpoints; push is probed after clone."""
    api = "https://api.github.com"
    status, user = request(api + "/user", token)
    if status != 200 or not isinstance(user, dict):
        raise SetupError("GitHub token authentication failed; create an unexpired fine-grained PAT. " + PAT_HELP)
    if str(user.get("login", "")).lower() != bot.lower():
        raise SetupError("GitHub token authenticates as a different login; create the PAT while signed in as the bot.")
    status, repo = request(f"{api}/repos/{slug}", token)
    if status != 200 or not isinstance(repo, dict):
        raise SetupError("Bot cannot access the target repository; invite it as a Write collaborator, accept the invitation, and select this repository on the PAT.")
    if repo.get("permissions", {}).get("push") is not True:
        raise SetupError("Bot lacks a Write collaborator role; invite the bot as a Write collaborator and accept the invitation.")
    for route, label in (("pulls?per_page=1", "Pull requests: Read and write"),
                         ("actions/runs?per_page=1", "Actions: Read-only")):
        status, _ = request(f"{api}/repos/{slug}/{route}", token)
        if status != 200:
            raise SetupError(f"Bot cannot read {label}; enable that fine-grained PAT permission and retry. " + PAT_HELP)


def _content(slug: str, branch: str, path: str, token: str, request=_request, *,
             max_bytes: int | None = None) -> str | None:
    status, data = request(f"https://api.github.com/repos/{slug}/contents/{quote(path, safe='/')}?ref={quote(branch, safe='')}", token)
    if status == 404:
        return None
    if status != 200 or not isinstance(data, dict) or data.get("encoding") != "base64":
        raise SetupError(f"Cannot read {path} on {branch}; check branch and Contents: Read and write.")
    try:
        # Bound encoded input too, before allocating the decoded file. GitHub
        # wraps base64 at 60 columns; twice the byte limit allows that overhead.
        if max_bytes is not None and len(data["content"]) > max_bytes * 2:
            raise SetupError(f"Tool pin file {path} exceeds the setup size limit.")
        content = base64.b64decode(data["content"])
        if max_bytes is not None and len(content) > max_bytes:
            raise SetupError(f"Tool pin file {path} exceeds the setup size limit.")
        return content.decode("utf-8")
    except (ValueError, KeyError, UnicodeError):
        raise SetupError(f"Cannot decode {path} from GitHub; check the repository contents.") from None


def detect_toolchain(files: dict[str, str | None]) -> tuple[str, str, str]:
    """Return (kind, exact version, suggested verification command)."""
    if files.get("rust-toolchain.toml") is not None or files.get("Cargo.toml") is not None:
        match = re.search(r'(?m)^channel\s*=\s*"([0-9]+\.[0-9]+\.[0-9]+)"', files.get("rust-toolchain.toml") or "")
        if not match:
            raise SetupError("Rust project has no exact rust-toolchain.toml channel; pin a release there.")
        return "rust", match.group(1), "cargo nextest run"
    if files.get("package.json") is not None:
        try:
            package = json.loads(files["package.json"] or "")
        except ValueError:
            raise SetupError("package.json is not valid JSON; fix it before setup.") from None
        match = re.fullmatch(r"(?:v)?([0-9]+\.[0-9]+\.[0-9]+)", str(package.get("engines", {}).get("node", "")))
        if not match:
            raise SetupError("Node project needs an exact engines.node pin in package.json (e.g. 22.16.0).")
        scripts = package.get("scripts") or {}
        command = "npm run verify" if "verify" in scripts else "npm test" if "test" in scripts else "npm run build"
        return "node", match.group(1), command
    if files.get("pyproject.toml") is not None or files.get("uv.lock") is not None:
        pin = (files.get(".python-version") or "").strip()
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", pin):
            raise SetupError("Python project needs an exact .python-version pin (e.g. 3.11.11).")
        return "python", pin, "uv run pytest -q"
    raise SetupError("No supported toolchain found; add rust-toolchain.toml, package.json or pyproject.toml.")


def _repository_tree(slug: str, branch: str, token: str, request=_request) -> list[dict]:
    status, tree = request(f"https://api.github.com/repos/{slug}/git/trees/{quote(branch, safe='')}?recursive=1", token)
    if (status != 200 or not isinstance(tree, dict) or tree.get("truncated")
            or not isinstance(tree.get("tree"), list)):
        raise SetupError("Cannot inspect repository tool pins and executable verification scripts; check Contents permission and repository tree size.")
    return tree["tree"]


def _tool_pin_files(slug: str, branch: str, token: str, tree: list[dict], request=_request) -> dict[str, str]:
    """Discover CI declarations from one tree listing, never a per-file directory walk."""
    rows = [row for row in tree if re.fullmatch(
        r"\.github/(?:workflows/[^/]+\.ya?ml|actions/[^/]+/action\.ya?ml)", row.get("path", ""))]
    if len(rows) > _MAX_TOOL_PIN_FILES:
        raise SetupError("Too many workflow/action tool pin files; reduce their count before setup.")
    # Check all metadata before fetching any file; do not silently skip pins
    # when the inventory is too large or contains non-regular files.
    for row in rows:
        if (row.get("type") != "blob" or row.get("mode") not in {"100644", "100755"}
                or type(row.get("size")) is not int or not 0 <= row["size"] <= _MAX_TOOL_PIN_FILE_BYTES):
            raise SetupError("Cannot inspect workflow/action tool pin file; expected a regular file within the setup size limit.")
    files = {}
    for row in rows:
        path = row["path"]
        text = _content(slug, branch, path, token, request, max_bytes=_MAX_TOOL_PIN_FILE_BYTES)
        if text is None:
            raise SetupError(f"Tool pin file {path} disappeared; retry setup.")
        files[path] = text
    return files


def _verify_script(slug: str, branch: str, token: str, request=_request,
                   tree: list[dict] | None = None) -> str | None:
    if tree is None:
        tree = _repository_tree(slug, branch, token, request)
    executable = {row.get("path") for row in tree
                  if row.get("type") == "blob" and row.get("mode") == "100755"}
    for path in ("tools/verify", "scripts/verify", "tools/verify.sh", "scripts/verify.sh", "verify", "verify.sh"):
        if path in executable:
            return "./" + path
    return None


def _tool_pin(files: dict[str, str | None], tool: str, default: str) -> str:
    patterns = {
        "nextest": r"cargo-nextest@([0-9]+\.[0-9]+\.[0-9]+)",
        "uv": r"uv-version:\s*['\"]?([0-9]+\.[0-9]+\.[0-9]+)",
        "sccache": r"sccache@([0-9]+\.[0-9]+\.[0-9]+)",
    }
    pins = {match for text in files.values() if text for match in re.findall(patterns[tool], text)}
    if len(pins) > 1:
        raise SetupError(f"Conflicting {tool} version pins; reconcile the repository declarations.")
    return next(iter(pins), default)


def _render_uv_install(uv_version: str) -> str:
    """Render the shared, source-pinned uv/uvx archive installation."""
    if uv_version not in UV_SHA256:
        raise SetupError(f"No verified uv checksums for {uv_version}; add reviewed pins.")
    hashes = UV_SHA256[uv_version]
    return (
        "RUN set -eu; arch=$(dpkg --print-architecture); case $arch in "
        f"amd64) triple=x86_64-unknown-linux-gnu; sha256={hashes['amd64']};; "
        f"arm64) triple=aarch64-unknown-linux-gnu; sha256={hashes['arm64']};; *) exit 2;; esac && "
        "archive=uv-$triple && "
        f"curl -fsSLo /tmp/uv.tar.gz https://github.com/astral-sh/uv/releases/download/{uv_version}/$archive.tar.gz && "
        "echo \"$sha256  /tmp/uv.tar.gz\" | sha256sum -c - && "
        "mkdir /tmp/uv-install && "
        "tar -xzf /tmp/uv.tar.gz -C /tmp/uv-install \"$archive/uv\" \"$archive/uvx\" && "
        "install -o root -g root -m 0755 \"/tmp/uv-install/$archive/uv\" "
        "\"/tmp/uv-install/$archive/uvx\" /usr/local/bin/ && "
        "rm -r /tmp/uv-install /tmp/uv.tar.gz\n"
    )


def render_layer(kind: str, version: str, root_image: str, *,
                 nextest_version: str = DEFAULT_NEXTEST_VERSION,
                 uv_version: str = DEFAULT_UV_VERSION,
                 sccache: bool = True, sccache_version: str = DEFAULT_SCCACHE_VERSION,
                 sccache_cache_size: str = DEFAULT_SCCACHE_CACHE_SIZE,
                 system_packages: list[str] | None = None,
                 project_tools: ResolvedProjectTools | None = None,
                 tools_context: dict[str, str | Path] | None = None) -> str:
    """Keep version-pinned tools on /usr/local/bin, without changing shell policy."""
    packages = validate_system_packages(system_packages or [])
    if kind == "rust":
        install = ("ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/workspace/.cargo\n"
                   "ENV CARGO_INSTALL_ROOT=/opt/cargo\n"
                   "ENV CARGO_HOME=/opt/cargo\n"
                   "RUN set -eu; arch=$(dpkg --print-architecture); case $arch in amd64) triple=x86_64-unknown-linux-gnu;; "
                   "arm64) triple=aarch64-unknown-linux-gnu;; *) exit 2;; esac && "
                   "apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev binutils pkg-config && "
                   "rm -rf /var/lib/apt/lists/* && mkdir -p /opt/rustup /opt/cargo && "
                   "curl -fsSLo /tmp/rustup-init https://static.rust-lang.org/rustup/archive/1.28.2/$triple/rustup-init && "
                   "chmod 755 /tmp/rustup-init && /tmp/rustup-init -y "
                   f"--no-modify-path --default-toolchain {version} && rm /tmp/rustup-init && "
                   "chmod -R a+rX /opt/rustup /opt/cargo && "
                   "for proxy in /opt/cargo/bin/*; do [ -e \"$proxy\" ] && "
                   "ln -s \"$proxy\" \"/usr/local/bin/${proxy##*/}\" || exit 1; done && "
                   "case $arch in amd64) platform=linux;; arm64) platform=linux-arm;; *) exit 2;; esac && "
                   f"curl -fsSLo /tmp/nextest.tar.gz https://get.nexte.st/{nextest_version}/$platform && "
                   "tar -xzf /tmp/nextest.tar.gz -C /usr/local/bin cargo-nextest && rm /tmp/nextest.tar.gz\n"
                   "RUN set -eu; install -d -o worklink -g worklink -m 0700 /var/cache/mimir-cargo\n"
                   "ENV CARGO_HOME=/var/cache/mimir-cargo\n")
        if sccache:
            env = toolchain_test_env(kind, sccache_cache_size=sccache_cache_size)
            if sccache_version not in SCCACHE_SHA256:
                raise SetupError(f"No verified sccache checksums for {sccache_version}; add reviewed pins or use --no-sccache.")
            hashes = SCCACHE_SHA256[sccache_version]
            install += (
                "RUN set -eu; arch=$(dpkg --print-architecture); case $arch in "
                f"amd64) triple=x86_64-unknown-linux-musl; sha256={hashes['amd64']};; "
                f"arm64) triple=aarch64-unknown-linux-musl; sha256={hashes['arm64']};; *) exit 2;; esac && "
                f"archive=sccache-v{sccache_version}-$triple && "
                f"curl -fsSLo /tmp/sccache.tar.gz https://github.com/mozilla/sccache/releases/download/v{sccache_version}/$archive.tar.gz && "
                "echo \"$sha256  /tmp/sccache.tar.gz\" | sha256sum -c - && "
                "mkdir /tmp/sccache-install && "
                "tar -xzf /tmp/sccache.tar.gz -C /tmp/sccache-install \"$archive/sccache\" && "
                "install -o root -g root -m 0755 \"/tmp/sccache-install/$archive/sccache\" /usr/local/bin/sccache && "
                "rm -r /tmp/sccache-install /tmp/sccache.tar.gz\n"
                f"RUN set -eu; install -d -o worklink -g worklink -m 0700 {SCCACHE_DIR}\n"
                f"RUN set -eu; install -d -o mimir -g mimir -m 0700 {SCCACHE_MIMIR_DIR}\n"
                + "ENV " + " ".join(f"{key}={env[key]}" for key in
                                    ("RUSTC_WRAPPER", "SCCACHE_DIR", "SCCACHE_CACHE_SIZE")) + "\n")
            # Leave the checksum-verified install above and all public env
            # values intact. The launcher covers every consumer of sccache,
            # including builder sessions, Rust gates and evidence commands.
            launcher = resources.files("mimir_cultivate").joinpath("docker/worklink-sccache").read_bytes()
            encoded = base64.b64encode(launcher).decode("ascii")
            install += (
                "RUN set -eu; install -d -o worklink -g worklink -m 0700 /var/tmp/mimir-sccache\n"
                "RUN set -eu; install -d -o mimir -g mimir -m 0700 /var/tmp/mimir-sccache-mimir\n"
                "RUN set -eu; install -d -o root -g root -m 0755 /usr/local/libexec && "
                "mv /usr/local/bin/sccache /usr/local/libexec/sccache && "
                f"printf %s {encoded} | base64 -d > /usr/local/bin/sccache && "
                "chown root:root /usr/local/bin/sccache && chmod 0755 /usr/local/bin/sccache\n")
    elif kind == "node":
        install = (f"RUN set -eu; arch=$(dpkg --print-architecture); case $arch in amd64) arch=x64;; arm64) ;; *) exit 2;; esac && "
                    "apt-get update && apt-get install -y --no-install-recommends g++ make python3 && "
                    "rm -rf /var/lib/apt/lists/* && "
                    f"curl -fsSLo /tmp/node.tar.xz https://nodejs.org/dist/v{version}/node-v{version}-linux-$arch.tar.xz "
                   "&& mkdir -p /opt/node && tar -xJf /tmp/node.tar.xz -C /opt/node --strip-components=1 "
                   "&& ln -sf /opt/node/bin/node /usr/local/bin/node && ln -sf /opt/node/bin/npm /usr/local/bin/npm "
                   "&& ln -sf /opt/node/bin/npx /usr/local/bin/npx && rm /tmp/node.tar.xz\n")
    else:
        install = ("ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python\n"
                   "RUN set -eu; apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && "
                   "rm -rf /var/lib/apt/lists/*\n"
                   + _render_uv_install(uv_version)
                   + f"RUN set -eu; uv python install {version} && chmod -R a+rX /opt/uv-python\n")
    extra = ("RUN set -eu; apt-get update && apt-get install -y --no-install-recommends "
             + " ".join(packages) + " && rm -rf /var/lib/apt/lists/*\n") if packages else ""
    if project_tools and any(isinstance(tool, UvTool) for tool in project_tools.tools) and kind != "python":
        install += _render_uv_install(uv_version)
    tools_layer = render_project_tools_layer(project_tools, context=tools_context) if project_tools else ""
    return f"FROM {root_image}\nUSER root\n{extra}{install}{tools_layer}RUN set -eu; mkdir -p /workspace /workspace/pr-leases /workspace/worklink && chown -R 1001:1001 /workspace\nUSER root\n"


def _verify_project_tools_image(image: str, tools: ResolvedProjectTools, *, run) -> None:
    """Probe only the disposable image, before touching deployment containers."""
    if not tools.tools:
        return
    checks = []
    environment = {}
    for tool in tools.tools:
        command = tool.version_prefix[0]
        target = (f"/opt/cargo/bin/{command}" if isinstance(tool, RustupComponentTool)
                  else f"/opt/mimir-tools/{tool.name}/bin/{command}")
        checks.append({"name": tool.name, "prefix": list(tool.version_prefix),
                       "target": target, "version_args": list(tool.version_args)})
        if isinstance(tool, RustupComponentTool):
            environment = {"RUSTUP_HOME": "/opt/rustup", "CARGO_HOME": "/opt/cargo",
                           "RUSTUP_TOOLCHAIN": tools.toolchain_version}
    command = _project_tools_command("probe", {"tools": checks, "environment": environment})
    argv = ["docker", "run", "--rm", "--network", "none", "--user", "1002:1002",
            "--workdir", "/tmp", "--entrypoint", command[0], image, *command[1:]]
    succeeded = False
    try:
        output = _run_step("Project tool image verification", run, argv)
        succeeded = True
    except _CommandTimedOut:
        raise
    except _CommandFailed as exc:
        output = exc.stdout
    except subprocess.CalledProcessError as exc:
        output = exc.stdout
    except Exception:
        output = None
    try:
        result = json.loads(output)
        if succeeded and isinstance(result, dict) and result.get("ok") is True:
            return
        name = result.get("name")
        reason = result.get("reason")
        if name not in {tool.name for tool in tools.tools} or reason not in {
            "uid", "path", "permissions", "exit", "timeout",
        }:
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        name, reason = tools.tools[0].name, "probe"
    raise SetupError(f"Project tool image verification failed: {name} ({reason}).")


HEAVY_LOCK_MOUNT = "/mimir-heavy-locks"
_HEAVY_LOCK_DIR = re.compile(r"/[A-Za-z0-9._/@+-]{1,1023}\Z")


def _heavy_lock_dir(args: argparse.Namespace, previous: dict) -> str | None:
    """Host directory shared with other agents for scripts/heavy_run.sh leases.

    Containers mount it at a fixed path: OrbStack refuses host-path mount
    targets, and the lease needs the same directory, not the same path.
    """
    value = getattr(args, "heavy_lock_dir", None)
    if value is None:
        value = previous.get("heavy_lock_dir")
        if value is not None and not isinstance(value, str):
            raise SetupError("Invalid heavy lock directory in manifest.json; reconcile it before retrying.")
    if value is None or value.strip() == "none":
        return None
    value = value.strip()
    path = Path(value)
    if (_HEAVY_LOCK_DIR.fullmatch(value) is None or os.path.normpath(value) != value
            or path.is_symlink() or not path.is_dir()):
        raise SetupError("--heavy-lock-dir must be an existing, normalized absolute directory (not a symlink), "
                         "writable by container uids 1001 and 1002; use none to clear.")
    return value


def _heavy_lock_timeout(args: argparse.Namespace, previous: dict, heavy_lock_dir: str | None) -> str | None:
    from .contained_execution import validate_heavy_lock_timeout

    value = getattr(args, "heavy_lock_timeout", None)
    if value is None:
        if heavy_lock_dir is None:
            return None
        value = previous.get("heavy_lock_timeout")
        if value is None:
            value = "14400"
    try:
        timeout = validate_heavy_lock_timeout(value)
    except ValueError as exc:
        raise SetupError(f"--heavy-lock-timeout (or heavy_lock_timeout in manifest.json): {exc}") from None
    return timeout if heavy_lock_dir is not None else None


def render_compose(template: str, layer_tag: str, kind: str, repo_name: str, *, codex: bool = False,
                   heavy_lock_dir: str | None = None, heavy_lock_timeout: str | None = "14400",
                   worklink_host: str = "opencode", claude_agent: bool = False,
                   worklink_model_spec: str | None = None, sccache: bool = True) -> str:
    """Modify the scaffold structurally; fail closed on incompatible shapes."""
    if worklink_host not in {"opencode", "claude_code"}:
        raise SetupError("Worklink host must be opencode or claude_code.")
    try:
        # Scaffold's prose header contains a shell printf example with a literal
        # newline; parse the document from its top-level services key instead.
        document = re.search(r"(?m)^services:\s*$", template)
        if document is None:
            raise KeyError("services")
        doc = yaml.safe_load(template[document.start():])
        agent = doc["services"]["agent"]
        environment = agent["environment"]
        if not isinstance(environment, dict) or not isinstance(agent["build"], (dict, str)):
            raise TypeError
        del agent["build"]
        agent["image"] = layer_tag
        passthrough = "UV_PYTHON_INSTALL_DIR" if kind == "python" else "RUSTUP_HOME,CARGO_HOME" if kind == "rust" else ""
        if kind == "rust" and sccache:
            passthrough += ",RUSTC_WRAPPER,SCCACHE_DIR,SCCACHE_CACHE_SIZE"
        passthrough = ",".join(filter(None, (passthrough, PLAYWRIGHT_ENV)))
        # Do not turn the implicit default into an operator override: runtime
        # checks the volume's worker ownership and privacy before exporting it.
        environment.update({"MIMIR_ACP_ENABLED": "1", "MIMIR_PR_CHECKOUT_LEASE_ROOT": "/workspace/pr-leases",
                            "MIMIR_SHELL_PASS_ENV": passthrough,
                            "MIMIR_ENABLE_CLAUDE_CODE": "1" if claude_agent or worklink_host == "claude_code" else "0",
                            "MIMIR_HOME": "/home/mimir/agent", "MIMIR_PLUGINS": "cultivate",
                            "XDG_CACHE_HOME": "/home/mimir/.cache",
                            "MIMIR_WORKLINK_AGENT_ID": "cultivate-worklink"})
        environment["WORKLINK_REPO"] = "/workspace/worklink/base/" + repo_name
        if worklink_model_spec:
            environment["MIMIR_WORKLINK_MODEL_SPEC"] = worklink_model_spec
        if worklink_host == "claude_code":
            environment["MIMIR_WORKLINK_HOST"] = "claude_code"
            environment["MIMIR_FACTORY_ENTRYPOINT"] = (
                "/opt/mimir-claude/lib/node_modules/claude-code-feature-factory/vendor/feature-factory/bin/factory.js")
        volumes = ["home:/home/mimir/agent", "cache:/home/mimir/.cache", "workspace:/workspace",
                   "pr-leases:/workspace/pr-leases", "worklink:/workspace/worklink",
                   "worklink-daemon:/var/lib/mimir-worklink/daemon"]
        if worklink_host == "claude_code":
            volumes.pop()
        # Browser tests are not specific to any one repository toolchain.
        volumes.append("playwright:" + PLAYWRIGHT_CACHE_DIR)
        if kind == "rust":
            volumes.append("cargo:/var/cache/mimir-cargo")
        if kind == "rust" and sccache:
            volumes.extend(("sccache:" + SCCACHE_DIR, "sccache-mimir:" + SCCACHE_MIMIR_DIR))
        if codex:
            volumes.append("./codex:/home/mimir/.codex")
            environment["CODEX_HOME"] = "/home/mimir/.codex"
        agent_volumes = list(volumes)
        if heavy_lock_dir is not None:
            # Agent only: init never chowns or chmods a directory other agents share.
            agent_volumes.append(f"{heavy_lock_dir}:{HEAVY_LOCK_MOUNT}")
            environment["MIMIR_HEAVY_LOCK_FILE"] = f"{HEAVY_LOCK_MOUNT}/heavy.lock"
            from .contained_execution import validate_heavy_lock_timeout

            environment["MIMIR_HEAVY_LOCK_TIMEOUT"] = validate_heavy_lock_timeout(heavy_lock_timeout)
        agent["volumes"] = agent_volumes
        agent.setdefault("depends_on", {})["init"] = {"condition": "service_completed_successfully"}
        doc["services"]["init"] = {
            "image": layer_tag, "user": "root", "entrypoint": ["/bin/sh", "-c"],
            # Attempt descendants belong to workers, including retained runtime
            # state. Never re-own them on upgrade, or follow workspace symlinks.
            "command": ["mkdir -p /workspace/pr-leases /workspace/worklink /workspace/.worklink /home/mimir/agent /home/mimir/.cache "
                         "&& find /workspace -path /workspace/.worklink -prune -o -exec chown -h 1001:1001 {} + "
                         "&& chown -h 1001:1001 /workspace/.worklink "
                         "&& chown -R 1001:1001 /home/mimir/agent /home/mimir/.cache "
                         "&& chmod 0755 /workspace /workspace/pr-leases /workspace/worklink "
                         "&& chmod 0755 /workspace/.worklink"
                         f" && install -d -o worklink -g worklink -m 0700 {PLAYWRIGHT_CACHE_DIR}" +
                        (" && chown -R 1001:1001 /home/mimir/.codex && chmod 0700 /home/mimir/.codex" if codex else "")],
            "volumes": volumes,
        }
        doc["volumes"] = {name: None for name in ("home", "cache", "workspace", "pr-leases", "worklink", "worklink-daemon")}
        if worklink_host == "claude_code":
            del doc["volumes"]["worklink-daemon"]
        doc["volumes"]["playwright"] = None
        if kind == "rust":
            doc["volumes"]["cargo"] = None
            # Volume roots can hide the image-layer ownership, including on upgrade.
            doc["services"]["init"]["command"][0] += (
                " && install -d -o worklink -g worklink -m 0700 /var/cache/mimir-cargo")
        if kind == "rust" and sccache:
            doc["volumes"]["sccache"] = None
            doc["volumes"]["sccache-mimir"] = None
            doc["services"]["init"]["command"][0] += (
                f" && install -d -o worklink -g worklink -m 0700 {SCCACHE_DIR}"
                f" && install -d -o mimir -g mimir -m 0700 {SCCACHE_MIMIR_DIR}")
        return yaml.safe_dump(doc, sort_keys=False)
    except (KeyError, TypeError, AttributeError, yaml.YAMLError):
        raise SetupError("Incompatible scaffold Compose template; expected agent build and environment mapping.") from None


def _check_write(path: Path, text: str | Path, *, replace: bool = False) -> None:
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise SetupError(f"Refusing non-regular deployment file {path}; move it aside and retry.")
    if path.exists() and not replace and _digest(path) != _digest(text):
        raise SetupError(f"{path} already differs; reconcile it manually before retrying.")


def _write(path: Path, text: str | Path, *, mode: int = 0o644, replace: bool = False) -> bool:
    _check_write(path, text, replace=replace)
    if isinstance(text, Path):
        if path.exists() and _digest(path) == _digest(text):
            path.chmod(mode)
            return False
        flags = os.O_TRUNC if path.exists() else os.O_CREAT | os.O_EXCL
        with text.open("rb") as source, os.fdopen(
            os.open(path, os.O_WRONLY | os.O_NOFOLLOW | flags, mode), "wb",
        ) as out:
            shutil.copyfileobj(source, out)
        path.chmod(mode)
        return True
    if path.exists():
        if path.read_bytes() == text.encode():
            path.chmod(mode)
            return False
        path.write_text(text, encoding="utf-8")
    else:
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode),
                       "w", encoding="utf-8") as out:
            out.write(text)
    path.chmod(mode)
    return True


@contextmanager
def _deployment_update(deploy: Path, paths: list[Path], directories: list[Path]):
    """Restore only setup-owned files on failure, never Docker volumes or state.

    Backups live outside the deployment and retain secret-file permissions.
    Keep this active until setup decides to retain the new files.
    """
    with tempfile.TemporaryDirectory(prefix="cultivate-rollback-") as temporary:
        backups = {}
        for index, path in enumerate(paths):
            backup = Path(temporary) / str(index) if path.exists() else None
            if backup is not None:
                shutil.copy2(path, backup)
            backups[path] = backup
        modes = {path: path.stat().st_mode & 0o777 for path in directories if path.exists()}
        try:
            yield
        except (Exception, KeyboardInterrupt) as exc:
            failure = exc
            while True:
                try:
                    unrestored = []
                    for path, backup in backups.items():
                        try:
                            if backup is not None:
                                shutil.copy2(backup, path)
                            elif path.exists():
                                path.unlink()
                        except OSError:
                            unrestored.append(str(path))
                    for path in reversed(directories):
                        try:
                            if path in modes:
                                path.chmod(modes[path])
                            elif path.exists():
                                path.rmdir()
                        except OSError:
                            unrestored.append(str(path))
                except KeyboardInterrupt as interrupted:
                    # A copy may have been interrupted midway. Reapply the
                    # restore while the backups are still available.
                    failure = interrupted
                else:
                    break
            if unrestored:
                failure.args = (str(failure) + " File rollback incomplete; could not restore: "
                                + ", ".join(unrestored), *failure.args[1:])
            if failure is not exc:
                raise failure
            raise


def _digest(text: str | Path) -> str:
    if isinstance(text, Path):
        with text.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    return hashlib.sha256(text.encode()).hexdigest()


def _image_identity(version: str, wheels: dict, architecture: str = "x86_64", *,
                    claude_toolchain: dict | None = None) -> str:
    from packaging.version import Version, InvalidVersion

    try:
        if not version or str(Version(version)) != version:
            raise ValueError
        for name in ("mimir-agent", "mimir-cultivate"):
            wheel = wheels[name]
            if (not isinstance(wheel, dict) or
                    not re.fullmatch(r"[0-9a-f]{64}", wheel["sha256"]) or
                    not re.fullmatch(r"[A-Za-z0-9_.!+\-]+\.whl", wheel["filename"])):
                raise ValueError
    except (InvalidVersion, ValueError, TypeError, KeyError):
        raise SetupError("Invalid PyPI wheel identity in manifest.json; reconcile it before retrying.") from None
    label = re.sub(r"[^A-Za-z0-9_-]", "-", version)
    identity = (label[:70] + "-" + wheels["mimir-agent"]["sha256"][:16] + "-" +
                wheels["mimir-cultivate"]["sha256"][:16] +
                ("-aarch64" if architecture == "aarch64" else ""))
    if claude_toolchain is not None:
        # Images with Claude tools must not share the tag of one without them.
        digest = _digest(identity + json.dumps(claude_toolchain, sort_keys=True))
        return label[:40] + "-claude-" + digest[:32]
    return identity


def _previous_image(deploy: Path, previous: dict) -> tuple[str, str] | None:
    """Accept only a previously recorded, immutable PyPI wheel pair."""
    build = deploy / "build.sh"
    if not build.is_file() or build.is_symlink() or previous.get("mimir_install_mode") != "pypi":
        return None
    version = previous.get("mimir_version")
    wheels = previous.get("wheels")
    tag = previous.get("layer_tag")
    docker_platform = previous.get("docker_platform")
    if docker_platform not in _DOCKER_ARCHITECTURES:
        return None
    if not isinstance(version, str) or not isinstance(wheels, dict) or not isinstance(tag, str):
        return None
    try:
        identity = _image_identity(version, wheels, _DOCKER_ARCHITECTURES[docker_platform],
                                   claude_toolchain=previous.get("worklink_toolchain", previous.get("agent_toolchain")))
    except SetupError:
        return None
    if (tag != f"mimir-cultivate-agent:{identity}-{previous.get('toolchain', '')}{str(previous.get('toolchain_version', '')).replace('.', '-')}"
            or f"MIMIR_VERSION={version}" not in build.read_text()
            or f"--platform {docker_platform}" not in build.read_text()
            or any(wheels[name]["sha256"] not in build.read_text() for name in ("mimir-agent", "mimir-cultivate"))):
        return None
    return identity, tag


def _check_generated(deploy: Path, names: Collection[str], previous: dict,
                     *, force: bool, new_files: Collection[str] = frozenset()) -> None:
    """Validate *all* owned files before replacing any of them."""
    hashes = previous.get("generated_sha256")
    if hashes is not None and (not isinstance(hashes, dict) or any(
        not isinstance(hashes.get(name), str) or not re.fullmatch(r"[0-9a-f]{64}", hashes[name])
        for name in names if name not in new_files or name in hashes
    )):
        raise SetupError("Invalid generated file hashes in manifest.json; reconcile it before retrying.")
    if hashes is None and (deploy / "compose.yml").exists():
        raise SetupError("Previous generated file hashes are missing; choose a new deployment directory.")
    for name in names:
        path = deploy / name
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise SetupError(f"Refusing non-regular deployment file {path}; move it aside and retry.")
        if hashes is not None and name not in hashes:
            # An upgrade may introduce only explicitly named, absent files.
            # Never adopt an unrecorded file already present in the deployment.
            # Hash validation above permits missing keys only for new_files.
            if not path.exists():
                continue
            raise SetupError(f"{path} has no recorded hash; move it aside before retrying.")
        if path.exists() and not force:
            trusted = hashes is None or _digest(path) == hashes[name]
            if not trusted:
                raise SetupError(f"{path} already differs; reconcile it manually before retrying.")
        elif hashes is not None and not force:
            raise SetupError(f"{path} already differs; reconcile it manually before retrying.")


_PR_LEASE_PROBE = """\
import json
from mimir_cultivate.repository import configured_pr_checkout_lease_root, active_pr_checkout_lease_for_path
root = configured_pr_checkout_lease_root()
leases = []
for path in root.iterdir():
 if path.is_dir():
  lease = active_pr_checkout_lease_for_path(path)
  if lease is not None:
   leases.append(f'{lease.canonical_repo}#{lease.pr_number}')
print(json.dumps(sorted(leases)))
"""


def _parse_worklink_status(status: str, *, json_output: bool) -> list[tuple[str, str]]:
    """Read only leaf identities/classifications; never infer idle from unknown output."""
    error = "Cannot read Worklink status; retry after inspecting the agent."
    if json_output:
        try:
            payload = json.loads(status)
        except ValueError:
            raise SetupError(error) from None
        if not isinstance(payload, list):
            raise SetupError(error)
        leaves = []
        for row in payload:
            if (not isinstance(row, dict) or type(row.get("issue_id")) is not int
                    or row["issue_id"] < 0 or not isinstance(row.get("classification"), str)
                    or not row["classification"]):
                raise SetupError(error)
            leaves.append((str(row["issue_id"]), row["classification"]))
        return leaves

    rows = status.splitlines()
    for index, row in enumerate(rows):
        if row == "No Worklink leaf runs or labeled issues." and index == len(rows) - 1:
            return []
        if row.startswith("ISSUE  STATE "):
            break
        # Older agents may print daemon health and indented annotations first.
    else:
        raise SetupError(error)
    leaves = []
    for row in rows[index + 1:]:
        # Indented rows annotate the preceding issue, not in-flight work.
        if row.startswith("  "):
            continue
        fields = row.split()
        if len(fields) < 2 or not fields[0].isdigit():
            raise SetupError(error)
        leaves.append((fields[0], fields[1]))
    return leaves


def _check_in_flight(deploy: Path, run) -> None:
    """A running agent must be idle before setup can recreate or restart it."""
    from .worklink.control import NON_BLOCKING_CLASSIFICATIONS, RETAINED_CLASSIFICATIONS

    command = ["docker", "compose", "exec", "-T", "-u", "mimir", "agent",
               "mimir", "worklink", "status"]
    json_output = True
    try:
        status = _run_step("Worklink status check", run, command + ["--json"], cwd=deploy)
    except _CommandFailed as exc:
        # Only an explicit old-parser rejection permits the legacy text path.
        # Transport/status failures and malformed JSON must never imply idle.
        if not re.search(r"(?m)(?:^|: )error: unrecognized arguments: --json\s*$", exc.output):
            raise
        json_output = False
        status = _run_step("Worklink status check", run, command, cwd=deploy)
    active = []
    for issue_id, classification in _parse_worklink_status(status, json_output=json_output):
        if classification in RETAINED_CLASSIFICATIONS:
            print(f"Retained Worklink work (not in flight): #{issue_id} ({classification})")
        if classification not in NON_BLOCKING_CLASSIFICATIONS:
            active.append(f"Worklink #{issue_id} ({classification})")
    try:
        leases = json.loads(_run_step("PR checkout lease check", run,
                                      ["docker", "compose", "exec", "-T", "-u", "mimir", "agent",
                                       "python", "-c", _PR_LEASE_PROBE], cwd=deploy))
    except ValueError:
        raise SetupError("Cannot read PR checkout leases; retry after inspecting the agent.") from None
    if not isinstance(leases, list) or any(not isinstance(lease, str) for lease in leases):
        raise SetupError("Cannot read PR checkout leases; retry after inspecting the agent.")
    active.extend(f"PR checkout lease {lease}" for lease in leases)
    if active:
        raise SetupError("Agent is busy: " + ", ".join(active) + "; retry when idle or use --force.")


def toolchain_test_env(kind: str, *, sccache: bool = True,
                        sccache_cache_size: str = DEFAULT_SCCACHE_CACHE_SIZE) -> dict[str, str]:
    """Settings persisted for both the leaf build and its evidence gate."""
    from .worklink.backends.opencode import validate_test_env

    env = {'rust': {'RUSTUP_HOME': '/opt/rustup', 'CARGO_HOME': '/var/cache/mimir-cargo'},
           'python': {'UV_PYTHON_INSTALL_DIR': '/opt/uv-python'}, 'node': {}}[kind]
    if kind == 'rust' and sccache:
        env.update(RUSTC_WRAPPER='/usr/local/bin/sccache', SCCACHE_DIR=SCCACHE_DIR,
                   SCCACHE_CACHE_SIZE=sccache_cache_size)
    validate_test_env(env)
    return env


def rust_focused_test_suites(*, sccache: bool = True,
                            sccache_cache_size: str = DEFAULT_SCCACHE_CACHE_SIZE) -> list[dict]:
    """Keep selector arguments away from the repository's full verification script."""
    return [{
        'name': 'focused',
        'selector_prefixes': ['src/', 'tests/', 'crates/'],
        'selector_suffixes': ['.rs'],
        'legs': [{
            'name': 'nextest', 'command': 'cargo nextest run --locked',
            'env': toolchain_test_env('rust', sccache=sccache,
                                      sccache_cache_size=sccache_cache_size),
        }],
    }]


def _provision_worklink(home: Path, entry: dict, *, base: Path, checkout: Path,
                        git_auth: list[str], force: bool = False,
                        toolchain: str | None = None, tracker: dict | None = None,
                        previous_tracker: dict | None = None, model_spec: str | None = None,
                        sccache: bool = True,
                        sccache_cache_size: str = DEFAULT_SCCACHE_CACHE_SIZE) -> bool:
    """Reconcile the dedicated, controller-owned base and Worklink settings."""
    from .worklink.backends.registry import BackendRegistry, WorklinkConfig, _derive_bash_allowlist

    origin = entry["origin"]
    branch = entry["base_branch"]
    if (base.resolve() == checkout.resolve() or base.resolve().is_relative_to(checkout.resolve())
            or checkout.resolve().is_relative_to(base.resolve())
            or base.resolve().is_relative_to(Path('/workspace/pr-leases'))):
        raise RuntimeError("Worklink base overlaps the live checkout or lease root; choose a dedicated base")
    if base.is_symlink() or base.parent.is_symlink():
        raise RuntimeError(f"Worklink base {base} is a symlink; move it aside and retry")
    if base.exists() and (not base.is_dir() or not (base / '.git').is_dir()):
        raise RuntimeError(f"Worklink base {base} is not a clone; move it aside and retry")

    def git(*args: str) -> str:
        result = subprocess.run(['git', '-C', str(base), *args], capture_output=True,
                                text=True, check=False)
        if result.returncode:
            raise RuntimeError(f"Worklink base {base}: git {args[0]} failed; inspect the base and retry")
        return result.stdout.strip()

    created = not base.exists()
    if created:
        base.parent.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(git_auth + ['clone', '--branch', branch, origin, str(base)],
                                capture_output=True, check=False)
        if result.returncode:
            raise RuntimeError(f"Cannot clone Worklink base {base}; check origin and base branch")
    if git('config', '--local', '--get', 'remote.origin.url') != origin:
        raise RuntimeError(f"Worklink base {base} origin disagrees with repositories.yaml; move it aside or reconcile it manually")
    if git('symbolic-ref', '--short', 'HEAD') != branch:
        raise RuntimeError(f"Worklink base {base} is not on {branch}; check out the declared base branch manually")
    if git('status', '--porcelain=v1', '--untracked-files=all'):
        raise RuntimeError(f"Worklink base {base} is dirty; clean it manually and retry setup")
    # The controller later fetches origin from this clone, including private repos.
    helper = git_auth[-1].split('=', 1)[1]
    git('config', '--local', 'credential.helper', '')
    git('config', '--local', 'credential.https://github.com.helper', helper)
    for key, env_key in (('user.name', 'GH_USER_NAME'), ('user.email', 'GH_USER_EMAIL')):
        value = os.environ.get(env_key, '').strip()
        if not value:
            raise RuntimeError(f'Worklink base identity unconfigured: {env_key}')
        current = subprocess.run(['git', '-C', str(base), 'config', '--local', '--get', key],
                                 capture_output=True, text=True, check=False)
        if current.returncode not in (0, 1):
            raise RuntimeError(f'Worklink base {base}: git config {key} failed')
        if current.stdout.strip() != value:
            git('config', '--local', key, value)
            created = True

    path = home / 'worklink.yaml'
    config = {'repository': entry['slug'], 'defaults': {
        'backend': 'opencode', 'compute_backend': 'local_subprocess',
        'allow_autonomous_local_subprocess': True,
        'base_branch': branch, 'test_command': entry['test_command'],
        'max_concurrent': 2, 'timeout_s': 5400, 'reaper_ttl_s': 86400,
    }}
    script_arguments = False
    try:
        allowlist = list(_derive_bash_allowlist(entry['test_command']))
    except ValueError:
        allowlist = ['git *', entry['test_command']]
        # A plain repository-relative script is editable by the builder already.
        # Permit its arguments, not arbitrary runners, wrappers or shell syntax.
        component = r"""[^\s\x00;&|`$<>\\(){}*?\[\]'"/]+"""
        script_arguments = bool(re.fullmatch(
            fr"\./(?:{component}/)*{component}", entry['test_command']
        )) and '..' not in entry['test_command'].split('/')
    test_env = (toolchain_test_env(toolchain, sccache=sccache, sccache_cache_size=sccache_cache_size)
                if toolchain else {})
    config['backends'] = {'opencode': {'bash_allowlist': allowlist, 'test_env': test_env}}
    if model_spec is not None and model_spec.startswith("claude-code:"):
        from .claude_code import bash_rules, resolve_model
        from .worklink.claude_factory_host import DEFAULT_ENTRYPOINT
        model = resolve_model(model_spec)
        bash_rules(entry['test_command'], allowlist)
        config['defaults']['backend'] = 'claude_code'
        config['backends'] = {
            'claude_code': {'model': model, 'bash_allowlist': allowlist,
                            'pass_env': ['CLAUDE_CODE_OAUTH_TOKEN',
                                         *test_env]},
            'feature_factory': {'host': 'claude_code', 'model': model,
                                'entrypoint': DEFAULT_ENTRYPOINT},
        }
    elif script_arguments:
        allowlist.append(entry['test_command'] + ' *')

    # Compose runs init before this one-shot provisioner. Check the cache from
    # inside the container; the image alone does not provide the private volume.
    browser_env = (browser_environment({})
                   if os.environ.get(PLAYWRIGHT_ENV) == PLAYWRIGHT_CACHE_DIR else {})

    def render(section: dict | None, *, legacy_exact_script: bool = False,
               legacy_toolchain_allowlist: bool = False, legacy_job_helper: bool = False,
               include_browser_cache: bool = True) -> str:
        rendered = dict(config)
        if legacy_exact_script and script_arguments:
            rendered['backends'] = {'opencode': {
                **config['backends']['opencode'], 'bash_allowlist': allowlist[:-1]}}
        # Add toolchain permissions only after selecting the historical script
        # shape: allowlist[:-1] must still drop the #204 script-arguments rule.
        if toolchain == 'rust' and not legacy_toolchain_allowlist:
            backend = config['defaults']['backend']
            backends = dict(rendered['backends'])
            settings = backends[backend]
            backends[backend] = {**settings, 'bash_allowlist': [
                *settings['bash_allowlist'], 'cargo nextest run *', 'cargo test *']}
            rendered['backends'] = backends
        if browser_env and include_browser_cache:
            backends = dict(rendered['backends'])
            settings = backends.get('opencode', {})
            # repo_test reads this deployment test_env even on Claude hosts.
            backends['opencode'] = {**settings, 'test_env': {**settings.get('test_env', {}), **browser_env}}
            rendered['backends'] = backends
        if section:
            rendered['tracker'] = section
        # This transport rule is installed by SessionController for every leaf,
        # including operator-managed allowlists. Keeping it out of the payload
        # policy prevents the helper from authorizing itself recursively.
        header = ("" if legacy_job_helper else
                  "# Installed OpenCode session permission: worklink-job *\n"
                  "# Job payloads must still match the bash_allowlist below.\n")
        return header + yaml.safe_dump(rendered, sort_keys=False)

    text = render(tracker)
    data = text.encode()
    # Setup records the digest of the exact bytes it last wrote. Runtime state
    # under .mimir is not operator-edited configuration, so a file matching the
    # digest is provably unedited even when provisioning stopped before this step.
    digest_path = home / '.mimir' / 'worklink-setup.sha256'
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise RuntimeError(f"Worklink config {path} must be a regular file; move it aside")
    if path.exists() and path.read_bytes() != data and not force:
        current = path.read_bytes()
        recorded = digest_path.read_text().strip() if digest_path.is_file() else None
        # Deployments that predate the digest are unedited when the file is
        # exactly the rendering of the previously saved tracker selection, or
        # the tracker-less rendering that setup wrote before trackers existed.
        # Also recognize the old exact-only custom-script allowance and the
        # pre-toolchain allowlist and the rendering before the browser cache
        # was exported, byte for byte; other digest-less edits are not generated
        # configuration.
        unedited = (hashlib.sha256(current).hexdigest() == recorded if recorded
                    else current in tuple(
                        render(section, legacy_exact_script=legacy,
                               legacy_toolchain_allowlist=old_toolchain,
                               legacy_job_helper=old_job,
                               include_browser_cache=include_browser_cache).encode()
                         for section in (previous_tracker, None)
                         for old_job in (False, True)
                         for include_browser_cache in (False, True)
                         for legacy, old_toolchain in ((False, False), (False, True), (True, True))))
        if not unedited:
            print(_WORKLINK_EDITED, flush=True)
            raise RuntimeError(f"Worklink config {path} differs; preserve operator edits or rerun with --force")
    if not path.exists() or path.read_bytes() != data:
        path.write_bytes(data)
        created = True
    digest = hashlib.sha256(data).hexdigest()
    if not digest_path.is_file() or digest_path.read_text().strip() != digest:
        digest_path.parent.mkdir(parents=True, exist_ok=True)
        digest_path.write_text(digest + '\n')
    BackendRegistry(WorklinkConfig.load(path))
    store = home / '.chainlink'
    if store.is_symlink() or (store.exists() and not store.is_dir()):
        raise RuntimeError(f"Chainlink store {store} must be a real directory; move it aside and retry")
    if not store.exists():
        try:
            result = subprocess.run(['chainlink', 'init', '-q'], cwd=home,
                                    capture_output=True, check=False)
        except OSError:
            raise RuntimeError(f"Chainlink init could not run in {home}; check the CLI and retry") from None
        if result.returncode or store.is_symlink() or not store.is_dir():
            raise RuntimeError(f"Chainlink init failed in {home}; inspect .chainlink and retry")
        created = True
    agent = store / 'agent.json'
    if agent.is_symlink() or (agent.exists() and not agent.is_file()):
        raise RuntimeError(f"Chainlink agent identity {agent} must be a regular file")
    if not agent.exists():
        result = subprocess.run(['chainlink', 'agent', 'init', 'cultivate-worklink'], cwd=home,
                                capture_output=True, check=False)
        if result.returncode or not agent.is_file():
            raise RuntimeError(f"Chainlink agent init failed in {home}; inspect .chainlink and retry")
        created = True
    return created


def _plan_env(deploy: Path, updates: dict[str, str], *, manage_alerts: bool = False,
              managed_model: bool = False, manage_tracing: bool = False,
              retired: Collection[str] = ()) -> tuple[str, str]:
    path = deploy / "compose.env"
    _check_write(path, "", replace=True)
    existing = path.read_text() if path.exists() else ""
    lines = existing.splitlines()
    current = dict(line.split("=", 1) for line in lines if re.match(r"^[A-Z_][A-Z0-9_]*=", line))
    if manage_alerts:
        lines = [line for line in lines if line.split("=", 1)[0] not in _ALERT_ENV_KEYS]
    if manage_tracing:
        lines = [line for line in lines if line.split("=", 1)[0] not in _TRACING_ENV_KEYS]
    lines = [line for line in lines if line.split("=", 1)[0] not in retired]
    if managed_model:
        # Model selection is installer-owned. Drop obsolete paid-provider keys
        # when migrating to a subscription, including duplicate stale lines.
        lines = [line for line in lines if line.split("=", 1)[0] not in
                 ({"MIMIR_MODEL_SPEC", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"} - set(updates))]
        current = {k: v for k, v in current.items() if k in updates or k not in
                   {"MIMIR_MODEL_SPEC", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"}}
    for key, value in updates.items():
        if (key in _ALERT_ENV_KEYS and manage_alerts) or (key in _TRACING_ENV_KEYS and manage_tracing):
            lines.append(f"{key}={value}")
        elif key not in current:
            lines.append(f"{key}={value}")
        elif key == "MIMIR_FACTORY_EPICS_ENABLED" or (
            current[key] != value and key == "MIMIR_MODEL_SPEC" and managed_model
        ):
            lines = [f"{key}={value}" if line.startswith(key + "=") else line for line in lines]
        elif key == "GITHUB_REPOS" and current[key].lower() == value.lower():
            pass  # GitHub slugs are case-insensitive; retain the operator's spelling.
        elif current[key] != value and key != "MIMIR_API_KEY":
            raise SetupError(f"Existing compose.env conflicts on {key}; resolve the operator setting before retrying.")
    return "\n".join(lines) + "\n", current.get("MIMIR_API_KEY") or updates["MIMIR_API_KEY"]


def _env(deploy: Path, updates: dict[str, str], *, manage_alerts: bool = False,
         managed_model: bool = False, manage_tracing: bool = False) -> str:
    text, api_key = _plan_env(deploy, updates, manage_alerts=manage_alerts,
                             managed_model=managed_model, manage_tracing=manage_tracing)
    _write(deploy / "compose.env", text, mode=0o600, replace=True)
    return api_key


_CODEX_LOGIN_COMMAND = "docker compose run --rm --no-deps --user 1001:1001 --entrypoint codex agent login --device-auth"


def _codex_login_command(deploy: Path) -> str:
    return "From " + str(deploy) + " run: " + _CODEX_LOGIN_COMMAND


def _check_codex_directory(deploy: Path) -> Path:
    directory = deploy / "codex"
    if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
        raise SetupError("Deployment Codex directory must be a real directory; move it aside and retry.")
    if directory.exists() and directory.stat().st_mode & 0o077:
        raise SetupError("Deployment Codex directory must have owner-only permissions (chmod 700); retry after fixing it.")
    return directory


def _codex_directory(deploy: Path) -> Path:
    directory = _check_codex_directory(deploy)
    if not directory.exists():
        directory.mkdir(mode=0o700)
        directory.chmod(0o700)
    return directory


def _codex_auth_valid(path: Path) -> bool:
    from mimir.codex_auth import load_codex_auth
    from .opencode import _jwt_exp

    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            return False
        auth = load_codex_auth(path)
        if (auth is None or auth.auth_mode != "chatgpt" or not auth.refresh_token
                or _jwt_exp(auth.access_token) <= 0):
            return False
    except (FileNotFoundError, ValueError, TypeError, AttributeError):
        return False
    return True


_CODEX_LOGIN_PROBE = ("import os\nfrom pathlib import Path\n"
                      "from mimir_cultivate.setup import _codex_auth_valid\n"
                      "print('ok' if _codex_auth_valid(Path(os.environ['CODEX_HOME']) / 'auth.json') else 'missing')")


def _require_codex_login(deploy: Path, run) -> None:
    try:
        result = _run_step("Codex subscription login check", run,
                           ["docker", "compose", "run", "--rm", "--no-deps", "--user", "1001:1001",
                            "--entrypoint", "python", "agent", "-c", _CODEX_LOGIN_PROBE], cwd=deploy)
    except _CommandFailed:
        raise SetupError("Codex subscription login check failed; check that codex/auth.json is readable "
                         "by the agent and retry.") from None
    if result == "missing":
        raise _CodexLoginRequired("Codex subscription login missing or invalid. " + _codex_login_command(deploy))
    if result != "ok":
        raise SetupError("Codex subscription login check returned an unexpected result; inspect the deployment and retry.")


def _saga_settings(spec: str, embedding: str) -> dict[str, dict[str, object]]:
    provider, model, *suffix = validate("saga_model_spec", spec).split(":")
    effort = suffix[0] if suffix else (DEFAULT_SAGA_EFFORT if model == DEFAULT_SAGA_MODELS[provider] else None)
    kind, _, dim, key_env = EMBEDDING_MODELS[embedding.split(":", 1)[0]]
    embed_model = LOCAL_MODEL if embedding == "local" else embedding.split(":", 1)[1]
    llm: dict[str, object] = {"provider": "codex_plus" if provider == "codex-plus" else
                              "claude_code" if provider == "claude-code" else
                              "anthropic" if provider == "anthropic" else "openai_compat", "model": model}
    if provider not in {"codex-plus", "claude-code"}:
        llm["api_key_env"] = provider.upper() + "_API_KEY"
    # Fresh installs must omit temperature regardless of model or effort.
    # Custom sampling is retained only for existing operator configurations.
    llm["sampling"] = "default"
    if effort:
        llm["reasoning_effort"] = effort
    if provider == "openai":
        llm["url"] = "https://api.openai.com/v1/chat/completions"
    emb: dict[str, object] = {"provider": kind, "model": embed_model, "dimensions": dim}
    if key_env:
        emb["api_key_env"] = key_env
        emb["url"] = f"https://api.{'voyageai' if kind == 'voyage' else 'openai'}.com/v1/embeddings"
    if kind == "voyage":
        emb["send_input_type"] = True
    return {"llm": llm, "embedding": emb}


def _provision_saga(home: Path, spec: str, embedding: str, reembed: bool = False,
                    *, previous_spec: str | None = None, prefetch=None, repair=None) -> bool:
    """Reconcile only installer-owned sections; leave all other TOML bytes intact."""
    from mimir.saga._config_io import install_saga_config
    from mimir.saga.embeddings import LocalProvider
    from mimir.saga.reembed import reembed as saga_reembed

    settings = _saga_settings(spec, embedding)
    path = home / "saga.toml"
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise RuntimeError("saga.toml must be a regular file; reconcile it manually")
    original = path.read_text() if path.exists() else ""
    existing = tomllib.loads(original)
    # Only the byte-for-byte core scaffold is known to be unedited. Its
    # claude_code default is unusable in Cultivate's SDK-disabled image.
    from mimir.commands.setup import _default_saga_toml
    core_scaffold = bool(original) and original == _default_saga_toml(home)
    marker = "# Cultivate-managed saga models\n"
    # Older installs had no LLM digest. Only replace their exact, previously
    # generated section when the saved manifest identifies that old spec.
    previous_llm = (_saga_settings(previous_spec, embedding)["llm"]
                    if previous_spec and marker in original else None)
    embedding_signature = re.search(r"(?m)^# Cultivate embedding sha256:([0-9a-f]{64})$", original)
    signed_embedding = (embedding_signature is not None and
                        embedding_signature.group(1) == hashlib.sha256(
                            json.dumps(existing.get("embedding", {}), sort_keys=True).encode()).hexdigest())
    db = home / ".mimir" / "saga.db"
    for section, fields in settings.items():
        old = existing.get(section, {})
        if old and (not isinstance(old, dict) or any(k in old and old[k] != v for k, v in fields.items())):
            if section == "embedding" and (signed_embedding or core_scaffold and db.exists()) and not reembed:
                raise RuntimeError("Changing embedding provider requires --reembed (stop the agent first), or run mimir saga-reembed offline")
            if not core_scaffold and (section != "embedding" or not reembed or not signed_embedding) and not (
                section == "llm" and old == previous_llm
            ):
                raise RuntimeError(f"existing saga.toml [{section}] conflicts; reconcile the operator setting manually")
    old_embedding = existing.get("embedding", {})
    changed_embedding = bool(old_embedding and any(old_embedding.get(k) != v for k, v in settings["embedding"].items()))
    if db.exists() and changed_embedding and not reembed:
        raise RuntimeError("Changing embedding provider requires --reembed (stop the agent first), or run mimir saga-reembed after reconciling saga.toml")
    if db.exists() and not old_embedding and not reembed:
        raise RuntimeError("Existing saga.db requires --reembed before selecting an embedding provider")

    text = original
    for section, fields in settings.items():
        replace_llm = section == "llm" and existing.get(section) == previous_llm and previous_llm != fields
        if existing.get(section) == fields or (existing.get(section) and not (
            core_scaffold or section == "embedding" and changed_embedding or replace_llm
        )):
            continue
        if existing.get(section) and (core_scaffold or section == "embedding" and changed_embedding or replace_llm):
            # Only a previously Cultivate-managed section can be replaced.
            text = re.sub(r"(?ms)^\[" + section + r"\]\n.*?(?=^\[|\Z)", "", text)
            if section == "embedding":
                text = re.sub(r"(?m)^# Cultivate embedding sha256:[0-9a-f]{64}\n", "", text)
        if section == "embedding":
            text += "# Cultivate embedding sha256:" + hashlib.sha256(
                json.dumps(fields, sort_keys=True).encode()).hexdigest() + "\n"
        text += ("\n" if text and not text.endswith("\n\n") else "") + f"[{section}]\n"
        for key, value in fields.items():
            text += f"{key} = {json.dumps(value)}\n"
    if (not original or core_scaffold) and text:
        text = marker + text
    # Download to the shared persistent cache before publishing a local config.
    if embedding == "local":
        if prefetch is None:
            prefetch = lambda: LocalProvider(model_name=LOCAL_MODEL, dimensions=1024)._load_model()
        prefetch()
    if text != original:
        path.write_text(text)
    if reembed and db.exists():
        install_saga_config(path)
        report = (repair or saga_reembed)(db, force=changed_embedding or not old_embedding, progress=lambda _: None)
        if any(value for name, value in report.items() if name.endswith("_unrepaired")):
            raise RuntimeError("Saga re-embed incomplete; restore missing summaries and run mimir saga-reembed before starting the agent")
    return text != original


def _port() -> int:
    for port in range(8090, 65536):
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise SetupError("No free loopback port found; pass --port after freeing a port.")


_COMMAND_TIMEOUT = 20 * 60
_IMAGE_BUILD_TIMEOUT = 2 * 60 * 60


def _run_step(step: str, run, *args, **kwargs):
    try:
        return run(*args, **kwargs)
    except subprocess.TimeoutExpired as exc:
        # The original exception can include argv and captured output.
        raise _CommandTimedOut(step, exc.timeout) from None


def _run_image_build(
    args: list[str], *, cwd: Path | None, env: dict[str, str] | None,
) -> subprocess.CompletedProcess[str]:
    # BuildKit can run through a Docker CLI plugin. Kill the whole local build
    # group on timeout or Ctrl-C, then let Popen close the pipes and reap the Docker CLI.
    with subprocess.Popen(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, start_new_session=True) as build:
        try:
            stdout, stderr = build.communicate(timeout=_IMAGE_BUILD_TIMEOUT)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            try:
                os.killpg(build.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                # On macOS the group leader can already be gone while a child
                # still holds a pipe, and killpg can report PermissionError.
                pass
            raise
    return subprocess.CompletedProcess(args, build.returncode, stdout, stderr)


def _run(args: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    if args[:2] == ["docker", "build"]:
        result = _run_image_build(args, cwd=cwd, env=env)
    else:
        result = subprocess.run(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=_COMMAND_TIMEOUT, check=False)
    if result.returncode:
        # Docker/gh may reflect a secret in their error output. Never relay it.
        if _PUSH_PROBE_FAILED in result.stdout.splitlines():
            raise SetupError(_PUSH_PROBE_HELP)
        if _PUSH_PROBE_UNREACHABLE in result.stdout.splitlines():
            raise SetupError(_PUSH_PROBE_UNREACHABLE_HELP)
        if _WORKLINK_EDITED in result.stdout.splitlines():
            raise SetupError(_WORKLINK_EDITED_HELP)
        for name in _CULTIVATE_DEFAULT_SKILLS:
            if "CULTIVATE_SKILL_MODIFIED:" + name in result.stdout.splitlines():
                raise SetupError(f"Modified Cultivate skill cultivate:{name}; reconcile it or run "
                                 f"mimir skills install cultivate:{name} --restore "
                                 "(or rerun setup with --force to back up and restore it).")
        raise _CommandFailed(f"{args[0]} operation failed (exit {result.returncode}); inspect the deployment without publishing secrets.",
                             (result.stdout or "") + "\n" + (result.stderr or ""),
                             stdout=result.stdout or "")
    return result.stdout.strip()


def _http(url: str, *, key: str | None = None, data: dict | None = None) -> dict:
    headers = {"X-API-Key": key} if key else {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, headers=headers,
        data=json.dumps(data).encode() if data is not None else None)
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.load(response)


def _agent_exec(deploy: Path, *argv: str) -> str:
    """Run agent-state checks with the agent's uid and HOME, not image root."""
    return _run(["docker", "compose", "exec", "-T", "-u", "mimir", "agent", *argv], cwd=deploy)


_TOOLCHAIN_WORKER_PROBE = """\
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

configured, kind, version = sys.argv[1:]
env = json.loads(configured)
runtime_home = env['HOME']
commands = {
 'rust': [('rustc', ['rustc', '--version']), ('cargo', ['cargo', '--version']),
          ('cargo-fmt', ['cargo', 'fmt', '--version']),
          ('cargo-clippy', ['cargo', 'clippy', '--version']),
          ('cargo-nextest', ['cargo', 'nextest', '--version'])],
 'node': [('node', ['node', '--version']), ('npm', ['npm', '--version']),
          ('npx', ['npx', '--version'])],
 'python': [('uv', ['uv', '--version'])],
}[kind]
with tempfile.TemporaryDirectory(prefix='mimir-toolchain-probe-') as home:
 env = {key: value.replace(runtime_home, home) for key, value in env.items()}
 if kind == 'rust':
  try:
   with tempfile.NamedTemporaryFile(dir=env['CARGO_HOME'], prefix='setup-write-'):
    pass
  except (KeyError, OSError):
   print('toolchain_missing: cargo')
   sys.exit(0)
  if kind == 'rust' and 'RUSTC_WRAPPER' in env:
   commands.append(('sccache', [env['RUSTC_WRAPPER'], '--version']))
   try:
    cache = Path(env['SCCACHE_DIR'])
    metadata = cache.stat()
    if cache.is_symlink() or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
     raise OSError('cache must be private and worker-owned')
    with tempfile.NamedTemporaryFile(dir=cache, prefix='setup-write-'):
     pass
   except (KeyError, OSError):
    print('toolchain_missing: sccache')
    sys.exit(0)
 if kind == 'python':
  commands.append(('python', ['uv', 'python', 'find', '--managed-python', '--no-python-downloads', '--no-project', version]))
 for tool, argv in commands:
  try:
   result = subprocess.run(argv, env=env, cwd='/tmp', stdin=subprocess.DEVNULL,
    capture_output=True, text=True, timeout=30)
   if result.returncode or (tool == 'rustc' and result.stdout.split()[:2] != ['rustc', version]) or (tool == 'node' and result.stdout.strip() != 'v' + version):
    print('toolchain_missing: ' + tool)
    break
   if tool == 'python':
    binary = result.stdout.strip()
    if not binary.startswith('/opt/uv-python/'):
     print('toolchain_missing: python')
     break
    result = subprocess.run([binary, '--version'], env=env, cwd='/tmp',
     stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
    if result.returncode or result.stdout.strip() != 'Python ' + version:
     print('toolchain_missing: python')
     break
  except (OSError, subprocess.TimeoutExpired, ValueError):
   print('toolchain_missing: ' + tool)
   break
 else:
  # Version checks do not exercise the native linker. Build in the disposable
  # gate HOME, with exactly the same env used above, and execute the result.
  source = Path(home) / ('main.rs' if kind == 'rust' else 'main.cc' if kind == 'node' else 'main.c')
  source.write_text('fn main() {}\\n' if kind == 'rust' else
                    'int main() { return 0; }\\n')
  compiler = {'rust': 'rustc', 'node': 'c++', 'python': 'cc'}[kind]
  binary = str(Path(home) / 'probe')
  try:
   built = subprocess.run([compiler, *(['--edition', '2021'] if kind == 'rust' else []),
                           '-o', binary, str(source)], env=env, cwd=home,
                          stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
   if built.returncode == 0:
    built = subprocess.run([binary], env=env, cwd=home,
                           stdin=subprocess.DEVNULL, capture_output=True, timeout=15)
   print('ok' if built.returncode == 0 else 'toolchain_missing: ' +
         ('cc' if kind == 'rust' else compiler))
  except (OSError, subprocess.TimeoutExpired, ValueError):
   print('toolchain_missing: ' + ('cc' if kind == 'rust' else compiler))
"""


def toolchain_probe_environment(config) -> dict[str, str]:
    """Use the gate builder and persisted settings, never probe-only tool vars."""
    from .worklink.backends.opencode import validate_test_env
    from .worklink.compute import WorkSpec, _enabled_child_env

    if 'claude_code' in config.backend_settings:
        from .worklink.execution_policy import CLAUDE_LEAF
        settings = config.backend_settings['claude_code']
        # Match the leaf's declared tool variables, without sending OAuth to a
        # compiler/version probe or synthesizing OpenCode configuration.
        tool_names = {'RUSTUP_HOME', 'CARGO_HOME', 'UV_PYTHON_INSTALL_DIR',
                      'RUSTC_WRAPPER', 'SCCACHE_DIR', 'SCCACHE_CACHE_SIZE'}
        test_env = {name: os.environ[name] for name in settings.get('pass_env', ())
                    if name in tool_names and name in os.environ}
        validate_test_env(test_env)
        spec = WorkSpec(issue_id=0, attempt=1, repo_url='', base_ref='', branch='',
                        prompt='', rules=None, test_command='', backend='claude_code', timeout_s=30,
                        env=test_env, backend_config={'pass_env': tuple(test_env)}, execution=CLAUDE_LEAF)
        return _enabled_child_env(spec, 'setup-toolchain-probe')
    settings = config.backend_settings.get('opencode', {})
    test_env = settings.get('test_env', {})
    exports = config.project_tool_env
    validate_test_env(test_env, exports)
    test_env = {**test_env, **exports}
    spec = WorkSpec(issue_id=0, attempt=1, repo_url='', base_ref='', branch='',
                    prompt='', rules=None, test_command='', backend='opencode', timeout_s=30,
                    env=dict(test_env), backend_config={'pass_env': tuple(test_env)})
    return _enabled_child_env(spec, 'setup-toolchain-probe')


_TOOLCHAIN_ENV_PROBE = """\
import json
from pathlib import Path
from mimir_cultivate.setup import toolchain_probe_environment
from mimir_cultivate.worklink.backends.registry import WorklinkConfig
print(json.dumps(toolchain_probe_environment(WorklinkConfig.load(Path('/home/mimir/agent/worklink.yaml')))))
"""


def _verify_toolchain(deploy: Path, kind: str, version: str) -> None:
    configured = _run_step("Toolchain environment check", _agent_exec,
                           deploy, '/home/mimir/venv/bin/python', '-c', _TOOLCHAIN_ENV_PROBE)
    check = _run_step("Leaf toolchain verification", _run,
                      ["docker", "compose", "exec", "-T", "-u", "worklink", "-w", "/tmp",
                       "agent", "/usr/local/bin/python", "-c", _TOOLCHAIN_WORKER_PROBE,
                       configured, kind, version], cwd=deploy)
    if check != "ok":
        tools = {"rust": {"rustc", "cargo", "cargo-fmt", "cargo-clippy", "cargo-nextest", "cc", "sccache"},
                 "node": {"node", "npm", "npx", "c++"}, "python": {"uv", "python", "cc"}}
        reason = check if check in {"toolchain_missing: " + tool for tool in tools[kind]} else "toolchain_missing: " + kind
        raise SetupError(f"Leaf toolchain verification failed ({reason}); rebuild the agent image and check its toolchain installation.")


def _verify_system_packages(deploy: Path, packages: list[str]) -> None:
    for package in validate_system_packages(packages):
        name = package.split("=", 1)[0]
        try:
            status = _run_step("System package verification", _run,
                               ["docker", "compose", "exec", "-T", "-u", "worklink", "-w", "/tmp",
                                "agent", "dpkg-query", "-W", "-f=${Status}", name], cwd=deploy)
        except _CommandTimedOut:
            raise
        except SetupError:
            status = ""
        if status != "install ok installed":
            raise SetupError(f"System package verification failed (system_package_missing: {name}); rebuild the agent image and check its package installation.")


_OPENCODE_DAEMON_PROBE = """\
import json
import os
from mimir.worklink_daemon_activation import ActivationError, resolve_activation
try:
 activation = resolve_activation(dict(os.environ))
 if not activation.enabled:
  result = {'ok': True, 'daemon_enabled': False}
 else:
  from mimir_cultivate.opencode import resolve_daemon_model
  from mimir_cultivate.worklink.daemon_gate import wait_for_daemon
  resolve_daemon_model(dict(os.environ))
  health = wait_for_daemon(dict(os.environ))
  result = {'ok': health.get('ok') is True, 'daemon_enabled': True,
            'refresh_unverified': health.get('login_state') == 'refreshable_unverified',
            'sensitive_telemetry_disabled': health.get('telemetry_state') == 'disabled_sensitive_otlp'}
except (ActivationError, ValueError, OSError):
 result = {'ok': False, 'daemon_enabled': True}
print(json.dumps(result))
"""


def _verify_opencode_daemon(deploy: Path, *, run=None) -> None:
    step = "OpenCode daemon verification"
    try:
        if run is None:
            output = _run_step(step, _agent_exec, deploy, "python", "-c", _OPENCODE_DAEMON_PROBE)
        else:
            output = _run_step(step, run, ["docker", "compose", "exec", "-T", "--user", "mimir", "agent",
                                           "python", "-c", _OPENCODE_DAEMON_PROBE], cwd=deploy)
        state = json.loads(output)
    except (ValueError, TypeError):
        state = {}
    if not isinstance(state, dict) or state.get("ok") is not True:
        raise SetupError("OpenCode daemon verification failed; inspect installation, readiness, agent Codex login and stale bot-token health. "
                         "Log in for this deployment: " + _codex_login_command(deploy))
    if state.get("refresh_unverified") is True:
        print("Native login refresh is unverified; local health does not prove provider validity.")
    if state.get("sensitive_telemetry_disabled") is True:
        print("Worklink telemetry is disabled because sensitive OTLP configuration is present.")


def _verify_alert(url: str, owner_key: str, adapter: str) -> None:
    if adapter == "none":
        return
    history_url = url + "/api/v1/chat/history"
    before = _http(history_url, key=owner_key).get("data", {}).get("messages", []) if adapter == "web" else []
    prior_ids = {m.get("message_id") for m in before}
    try:
        result = _http(url + "/api/v1/chat/operator-alert-check", key=owner_key, data={})
    except urllib.error.HTTPError as exc:
        # The server returns fixed reason codes; never relay a remote body.
        reason = "alert_bridge_unconnected" if exc.code == 409 else "alert_send_failed"
        raise SetupError(f"Operator alert verification failed ({reason}).") from None
    except (OSError, ValueError):
        raise SetupError("Operator alert verification failed (alert_send_failed).") from None
    if not result.get("ok") or result.get("data", {}).get("sent") is not True:
        raise SetupError("Operator alert verification failed (alert_send_failed).")
    if adapter == "web":
        for attempt in range(10):
            messages = _http(history_url, key=owner_key).get("data", {}).get("messages", [])
            if any(m.get("role") == "assistant" and m.get("text") == "Cultivate setup: operator alerts enabled"
                   and m.get("message_id") not in prior_ids for m in messages):
                return
            time.sleep(1)
        raise SetupError("Operator alert verification failed (alert_send_failed): web history missing.")


def _verify(deploy: Path, port: int, slug: str, owner_key: str, kind: str, version: str,
             system_packages: list[str] | None = None, alert_adapter: str = "none",
              *, trackers: tuple[str, ...] = ()) -> None:
    manifest_path = deploy / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    if manifest.get("worklink_toolchain", {}).get("host", "opencode") == "opencode":
        _verify_opencode_daemon(deploy)
    url = f"http://127.0.0.1:{port}"
    for attempt in range(60):
        try:
            if _http(url + "/health").get("ok") is True:
                break
        except (OSError, ValueError):
            pass
        time.sleep(2)
    else:
        raise SetupError("/health did not become ready; inspect docker compose logs.")
    rows = json.loads(_run_step("Cultivate plugin verification", _agent_exec,
                               deploy, "mimir", "plugins", "list", "--json"))
    if not any(row.get("name") == "cultivate" and row.get("enabled") is True for row in rows):
        raise SetupError("mimir plugins list did not show cultivate enabled; check process MIMIR_PLUGINS.")
    # Check current binding, not historical logs (a resolved alert may remain
    # in the log forever after an operator fixes the checkout).
    binding = _run_step("Repository binding verification", _agent_exec, deploy, "python", "-c",
                        "import json; from mimir_cultivate.repository import repo_binding_startup_alerts; "
                        "print(json.dumps(repo_binding_startup_alerts()))")
    if json.loads(binding):
        raise SetupError("Repository binding attention required; check checkout origin and repositories.yaml.")
    # The executor answers from its own image/service environment, never from a
    # root included in a controller request. Also detects a stale executor image.
    root_check = _run_step("Worklink executor verification", _agent_exec, deploy, "python", "-c",
        "import asyncio\n"
        "from mimir_cultivate.worklink.worker_client import (verify_executor_identity, "
        "CheckoutRootMismatchError, StaleWorkerExecutorError)\n"
        "try:\n asyncio.run(verify_executor_identity())\n print('ok')\n"
        "except CheckoutRootMismatchError:\n print('checkout_root_mismatch')\n"
        "except StaleWorkerExecutorError:\n print('executor_stale')\n"
        "except (ConnectionResetError, PermissionError):\n print('executor_peer_rejected')\n"
        "except (OSError, RuntimeError, ValueError):\n print('executor_unreachable')")
    root_errors = {
        "checkout_root_mismatch": "Worklink checkout root mismatch; align WORKLINK_CHECKOUT_ROOT in the controller and executor service environments.",
        "executor_stale": "Worklink executor is stale; rebuild the image and restart the container.",
        "executor_peer_rejected": "Worklink executor rejected the agent peer; inspect its service and socket permissions.",
        "executor_unreachable": "Worklink executor is unreachable; inspect its service and socket.",
    }
    if root_check != "ok":
        raise SetupError(root_errors.get(root_check, "Worklink executor verification returned an unexpected result; inspect the executor service."))
    identity_check = _run_step("Worklink base identity verification", _agent_exec, deploy, "python", "-c",
        "import os, subprocess\n"
        "repo = os.environ.get('WORKLINK_REPO', '')\n"
        "expected = (os.environ.get('GH_USER_NAME', '').strip(), os.environ.get('GH_USER_EMAIL', '').strip())\n"
        "def local(key):\n"
        " result = subprocess.run(['git', '-C', repo, 'config', '--local', '--get', key], capture_output=True, text=True)\n"
        " if result.returncode not in (0, 1):\n"
        "  raise RuntimeError('base_identity_unreadable')\n"
        " return result.stdout.strip() if result.returncode == 0 else ''\n"
        "try:\n"
        " if not repo:\n"
        "  raise RuntimeError('base_identity_unreadable')\n"
        " actual = (local('user.name'), local('user.email'))\n"
        " print('ok' if all(expected) and actual == expected else 'base_identity_mismatch')\n"
        "except (OSError, RuntimeError):\n"
        " print('base_identity_unreadable')")
    if identity_check == "base_identity_unreadable":
        raise SetupError("Worklink base identity unreadable (base_identity_unreadable); check that the runtime user can read the base clone's local Git config.")
    if identity_check != "ok":
        raise SetupError("Worklink base identity mismatch (base_identity_mismatch); check the base clone's local user.name/user.email and the bot identity in compose.env.")
    _verify_toolchain(deploy, kind, version)
    _verify_system_packages(deploy, system_packages or [])
    schedule = _http(url + "/api/v1/scheduler", key=owner_key)
    pollers = {row.get("name") for row in schedule.get("data", {}).get("pollers", [])
               if row.get("next_run_at")}
    for poller in ("github-activity", "github-ci-watch", "worklink-ready-queue",
                   *(("tracker-poller",) if trackers else ())):
        if poller not in pollers:
            raise SetupError(f"{poller} was not scheduled; inspect poller configuration and restart.")
    # POST only acknowledges enqueue. Confirm the assistant reply in history.
    history_url = url + "/api/v1/chat/history"
    prior = _http(history_url, key=owner_key).get("data", {}).get("messages", [])
    prior_ids = {m.get("message_id") for m in prior}
    response = _http(url + "/api/v1/chat", key=owner_key, data={"content": "Reply with a short setup canary greeting."})
    if not response.get("ok"):
        raise SetupError("Canary chat was not accepted; check owner web-key roles.")
    for attempt in range(60):
        history = _http(history_url, key=owner_key)
        messages = history.get("data", {}).get("messages", [])
        if any(m.get("role") == "assistant" and m.get("text") and m.get("message_id") not in prior_ids
               for m in messages):
            break
        time.sleep(2)
    else:
        raise SetupError("Canary chat was accepted but no assistant reply arrived; inspect model access and logs.")
    _verify_alert(url, owner_key, alert_adapter)


def add_argparse(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> argparse.ArgumentParser:
    parser = sub.add_parser("cultivate", help="Set up a Cultivate agent.")
    actions = parser.add_subparsers(dest="cultivate_action")
    setup = actions.add_parser("setup", help="Guide and verify a pinned Docker deployment.")
    recovery = actions.add_parser("pr-lease", help="Manage this home's PR checkout leases.").add_subparsers(
        dest="pr_lease_action", required=True,
    ).add_parser("recovery", help="Inspect, restore or discard retained work.")
    recovery_actions = recovery.add_subparsers(dest="recovery_action", required=True)
    recovery_actions.add_parser("list", help="List retained recovery bundles as JSON.")
    restore = recovery_actions.add_parser("restore", help="Restore retained work for its current PR.")
    restore.add_argument("bundle_id")
    restore.add_argument(
        "--unverified", action="store_true",
        help="Root operator only: show heads and restore into an untrusted operator checkout, not an agent lease.",
    )
    discard = recovery_actions.add_parser(
        "discard", help="As the lease-root owner, mark work superseded and retain it for restore.",
    )
    discard.add_argument(
        "target_id", metavar="bundle-id|lease",
        help="Bundle id or checkout lease directory name. Stop any owning turn or job before discarding a lease.",
    )
    retirement = actions.add_parser(
        "pr-retirement", help="Retire or restore the legacy PR write path (MIMIR_PR_WRITE_RETIREMENT).",
    ).add_subparsers(dest="pr_retirement_action", required=True)
    retirement.add_parser("list", help="List the legacy PR write inventory and retirement marker as JSON (read-only).")
    retirement.add_parser("migrate", help="With the flag set, preserve the inventory and retire PR writes (resumable).")
    retirement.add_parser("rollback", help="With the flag unset, restore legacy PR writes in a fresh epoch.")
    for name, help_text in (
        ("repo", "GitHub owner/name of the target repository."),
        ("branch", "Base branch on the target repository (default: saved branch or GitHub default)."),
        ("bot-login", "GitHub login of the invited bot collaborator; factory epics publish as this bot login."),
        ("bot-email", "Git commit email configured for the bot."),
        ("owner", "Canonical owner identity for authorized web chat."),
        ("display-name", "Owner's human-readable name."),
        ("owner-email", "Owner's email identity."),
        ("model-spec", "provider:model (claude-code:... or codex-plus:... subscription, openai:... or anthropic:...)."),
        ("saga-model-spec", "Memory model (claude-code:model[:effort], codex-plus:model[:effort], openai:model[:effort] or anthropic:model[:effort])."),
        ("embedding", "local, openai:model, or voyage:model (default: local)."),
        ("otlp-endpoint", "OTLP http(s) base URL (without /v1/traces); none disables saved tracing."),
        ("otel-service-name", "Tracing service name (default: cultivate-<agent slug>)."),
        ("deploy", "Absolute deployment directory (default: ./cultivate-agent)."),
        ("port", "Free loopback port (default: next free from 8090)."),
        ("test-command", "Verification command for target repo; default detected from repo."),
        ("review-tests", "Review test policy: targeted (default), full, or none; CI supplies full-suite evidence."),
        ("auto-review", "Automatic PR reviews: all (default) or requested-only; omit to preserve the saved mode."),
        ("worklink-gate", "Worklink gate mode: local (default) or ci; omit to preserve the saved mode."),
        ("quick-gate-command", "Optional quick verification command for ci mode; omit to preserve the saved command."),
        ("system-packages", "Extra Debian packages for the toolchain layer, comma-separated (optionally name=version); use none to clear, omit to preserve the saved list."),
    ):
        setup.add_argument("--" + name, help=help_text)
    setup.add_argument("--heavy-lock-dir",
                       help="Absolute host directory shared with other agents for heavy-run leases "
                            "(scripts/heavy_run.sh); mounted at " + HEAVY_LOCK_MOUNT + " with MIMIR_HEAVY_LOCK_FILE set. "
                            "none clears the directory and timeout; omit to preserve the saved directory.")
    setup.add_argument("--heavy-lock-timeout", metavar="seconds",
                       help="Heavy-run timeout covering queueing plus running: ASCII digits, 60..86400 "
                            "(default: 14400); omit to preserve the saved timeout. Only written with a shared directory.")
    setup.add_argument("--mimir-version", help="Exact common PyPI release of mimir-agent and mimir-cultivate; omit to preserve the saved version (fresh setup: latest common stable, then prerelease).")
    setup.add_argument("--sccache", action=argparse.BooleanOptionalAction, default=None,
                       help="Enable the pinned Rust compiler cache (default); --no-sccache restores the uncached layer and test environment, leaving any existing sccache volume unused.")
    setup.add_argument("--sccache-cache-size", help="Rust compiler cache size, e.g. 20G (default); preserved on re-setup.")
    setup.add_argument("--factory-epics", action=argparse.BooleanOptionalAction, default=None,
                       help="Enable factory epic dispatch (default); --no-factory-epics disables it. "
                            "Omit to preserve a saved explicit choice.")
    setup.add_argument("--platform", choices=tuple(_DOCKER_ARCHITECTURES),
                       help="Docker target platform (linux/amd64 or linux/arm64; default: host architecture, or saved platform on rerun).")
    for name in ("github-token", "model-key", "saga-model-key", "embedding-key", "otlp-headers"):
        setup.add_argument("--" + name + "-file", help="Read secret from a mode-600 file (never from argv).")
        setup.add_argument("--" + name + "-stdin", action="store_true", help="Read one secret line from stdin.")
    claude = setup.add_mutually_exclusive_group()
    claude.add_argument("--claude-token-file", help="Read the OAuth token from official claude setup-token from a mode-600 file.")
    claude.add_argument("--claude-token-stdin", action="store_true", help="Read the OAuth token from official claude setup-token from one stdin line.")
    setup.add_argument("--tracker", action="append", choices=_TRACKER_CHOICES + ("none",),
                       help="Triage issues assigned to the bot from this tracker (repeatable: github-issues, linear, jira); "
                            "installs the tracker-poller skill and writes the tracker: section of worklink.yaml. "
                            "none clears the saved set; omit to preserve it. A hand-edited worklink.yaml needs --force on a rerun.")
    setup.add_argument("--jira-site", help="Jira Cloud host without scheme, such as example.atlassian.net (written to JIRA_SITE).")
    setup.add_argument("--jira-account-id", help=_JIRA_PERMISSION_HELP)
    setup.add_argument("--jira-project", dest="jira_projects", action="append", help="Jira project key to poll (repeatable).")
    setup.add_argument("--jira-trusted-group", dest="jira_trusted_groups", action="append",
                       help="Jira group whose members are trusted (repeatable).")
    setup.add_argument("--jira-trusted-role", dest="jira_trusted_roles", action="append",
                       help="Jira project role whose members are trusted (repeatable).")
    setup.add_argument("--linear-api-key-file", help=_LINEAR_KEY_HELP)
    setup.add_argument("--linear-api-key-stdin", action="store_true", help="Read the Linear access token from one stdin line.")
    setup.add_argument("--jira-email", help="Jira service account email (basic-auth username, written to JIRA_EMAIL); "
                                            "--jira-email-file or --jira-email-stdin keep it out of argv.")
    for name, what in (("jira-email", "Jira service account email"), ("jira-api-token", "Jira service account API token")):
        setup.add_argument("--" + name + "-file", help=f"Read the {what} from a mode-600 file (never from argv).")
        setup.add_argument("--" + name + "-stdin", action="store_true", help=f"Read the {what} from one stdin line.")
    setup.add_argument("--operator-alert-adapter", choices=("web", "discord", "slack", "none"),
                       help="Alert destination (unattended default: none; saved on rerun).")
    setup.add_argument("--operator-alert-channel-id", help="Discord numeric or Slack C/G alert channel ID.")
    for name in ("discord-token", "slack-bot-token", "slack-app-token"):
        setup.add_argument("--" + name + "-file", help="Read the bot credential from a mode-600 file.")
        setup.add_argument("--" + name + "-stdin", action="store_true", help="Read the bot credential from stdin.")
    setup.add_argument("--accept-license", action="store_true", help="Explicitly accept the shipped Cultivate BSL 1.1 license for unattended setup.")
    setup.add_argument("--tracing-capture-content", action="store_true", default=None,
                       help="Capture trace content (off by default; use MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT=false to clear).")
    setup.add_argument("--rotate-web-key", action="store_true", help="Replace the owner's existing web key intentionally.")
    setup.add_argument("--reembed", action="store_true", help="Re-embed existing Saga vectors offline when changing embeddings.")
    setup.add_argument("--no-start", action="store_true", help="Build, check declared tools in the image, and provision but leave the agent stopped; live verification has not run.")
    setup.add_argument("--force", action="store_true", help="Override generated-file edits and in-flight checks; replace an edited worklink.yaml and back up/restore modified Cultivate skills.")
    return parser


def dispatch(args: argparse.Namespace) -> int:
    if getattr(args, "cultivate_action", None) == "pr-retirement":
        from . import pr_write_retirement as retirement

        home = os.environ.get("MIMIR_HOME", "").strip()
        if not home:
            print("pr-retirement: MIMIR_HOME is not set", file=sys.stderr)
            return 1
        try:
            action = {"list": retirement.inventory, "migrate": retirement.migrate,
                      "rollback": retirement.rollback}[args.pr_retirement_action]
            print(json.dumps(action(Path(home)), sort_keys=True, default=str))
            return 0
        except (OSError, retirement.PRWriteRetirementError) as exc:
            code = getattr(exc, "code", "io_error")
            print(f"pr-retirement: {code}: {exc}", file=sys.stderr)
            return 1
    if getattr(args, "cultivate_action", None) == "pr-lease":
        from .repository import (
            LeaseAttestationRefusal, RepoTestPendingRefusal, discard_pr_lease_recovery, list_pr_lease_recovery,
            restore_pr_lease_recovery,
        )

        try:
            if args.recovery_action == "list":
                result = list_pr_lease_recovery()
            elif args.recovery_action == "discard":
                result = discard_pr_lease_recovery(args.target_id)
            else:
                result = restore_pr_lease_recovery(args.bundle_id, unverified=args.unverified)
            print(json.dumps(result, sort_keys=True))
            return 0 if isinstance(result, list) or result["status"] in {"restored", "consumed", "superseded"} else 1
        except (OSError, RuntimeError, ValueError, LeaseAttestationRefusal, RepoTestPendingRefusal) as exc:
            from mimir.redaction import redact_text

            print(f"pr-lease recovery: {redact_text(str(exc))}; operator action required: "
                  "inspect `mimir cultivate pr-lease recovery list`, repair the reported "
                  "condition and restore explicitly, or rebuild", file=sys.stderr)
            return 1
    if getattr(args, "cultivate_action", None) != "setup":
        print("Use `mimir cultivate setup --help` for guided setup.")
        return 2
    try:
        setup(args)
    except subprocess.TimeoutExpired as exc:
        print(f"setup: {_CommandTimedOut('Setup command', exc.timeout)}", file=sys.stderr)
        return 1
    except (SetupError, ReleaseError, OSError) as exc:
        # Never interpolate arbitrary third-party exception text: it may contain secrets.
        message = str(exc) if isinstance(exc, (SetupError, ReleaseError)) else "I/O timed out or failed; check deployment permissions and retry."
        print(f"setup: {message}", file=sys.stderr)
        return 1
    return 0


def setup(args: argparse.Namespace, *, request=_request, run=_run, verify=_verify) -> None:
    with ExitStack() as stack:
        _setup(args, stack=stack, request=request, run=run, verify=verify)


def _setup(args: argparse.Namespace, *, stack: ExitStack, request, run, verify) -> None:
    deploy, previous, preflight_spec = _route_preflight(args)
    requested_platform = getattr(args, "platform", None)
    if requested_platform is not None and requested_platform not in _DOCKER_ARCHITECTURES:
        raise SetupError("Unsupported Docker platform; choose linux/amd64 or linux/arm64.")
    requested_packages = getattr(args, "system_packages", None)
    if requested_packages is not None:
        system_packages = ([] if requested_packages.strip() == "none"
                           else validate_system_packages(requested_packages.split(",")))
    if getattr(args, "worklink_gate", None) is not None:
        validate("worklink_gate", args.worklink_gate)
    if getattr(args, "auto_review", None) is not None:
        validate("auto_review", args.auto_review)
    if getattr(args, "quick_gate_command", None) is not None:
        validate("quick_gate_command", args.quick_gate_command)
        if getattr(args, "worklink_gate", None) == "local":
            raise SetupError("--quick-gate-command is only valid with --worklink-gate ci.")
    _license_gate(args)
    repo = _field(args, "repo", "Target owner/name: find it in the GitHub repository URL; used for clone and policy.")
    bot = _field(args, "bot_login", "Bot login: create a separate GitHub account; used to check token identity.")
    bot_email = _field(args, "bot_email", "Bot commit email: find it under the bot's GitHub email settings; used by git.")
    owner = _field(args, "owner", "Owner canonical name: choose a stable identifier for admin and chat authorization.")
    display = _field(args, "display_name", "Owner display name: choose the name shown in chat.")
    owner_email = _field(args, "owner_email", "Owner email: your email address, used for identity reconciliation.")
    print(PAT_HELP)
    if previous and previous.get("mimir_install_mode") != "pypi":
        raise SetupError("Source-era Cultivate deployments cannot be upgraded, even with --force; create a new --deploy directory and migrate operator data explicitly.")
    saved_platform = previous.get("docker_platform")
    if previous and saved_platform not in _DOCKER_ARCHITECTURES:
        raise SetupError("Missing or unsupported Docker platform in manifest.json; choose a new deployment directory.")
    if saved_platform is not None and requested_platform is not None and saved_platform != requested_platform:
        raise SetupError("Docker platform differs from the saved deployment; choose a new deployment directory.")
    if requested_platform is None and saved_platform is None:
        requested_platform = {"x86_64": "linux/amd64", "amd64": "linux/amd64",
                              "aarch64": "linux/arm64", "arm64": "linux/arm64"}.get(platform.machine().lower())
    docker_platform = requested_platform or saved_platform
    if docker_platform not in _DOCKER_ARCHITECTURES:
        raise SetupError("Unsupported host architecture; pass --platform linux/amd64 or linux/arm64.")
    architecture = _DOCKER_ARCHITECTURES[docker_platform]
    trackers, tracker_settings = _tracker_settings(args, previous)
    factory_epics = getattr(args, "factory_epics", None)
    factory_epics = previous.get("factory_epics", True) if factory_epics is None else factory_epics
    if not isinstance(factory_epics, bool):
        raise SetupError("Invalid factory epics setting in manifest.json; expected a boolean.")
    if getattr(args, "auto_review", None) is None and "auto_review" in previous:
        if not isinstance(previous["auto_review"], str):
            raise SetupError("Invalid auto review in manifest.json; reconcile it before retrying.")
        auto_review = validate("auto_review", previous["auto_review"])
    else:
        auto_review = _field(args, "auto_review", "Automatic PR reviews (all/requested-only): review collaborator PRs only when requested in requested-only mode.", default="all")
    if requested_packages is None:
        packages = previous.get("system_packages", []) if isinstance(previous, dict) else None
        if not isinstance(packages, list):
            raise SetupError("Invalid system packages in manifest.json; reconcile it before retrying.")
        system_packages = validate_system_packages(packages)
    # Provisioning has its own list, but it can be lost, or missing after an older setup.
    saga_models = [previous[key] for key in ("previous_saga_model_spec", "saga_model_spec") if previous.get(key)]
    saga_history = previous.get("saga_model_history", [])
    if not isinstance(saga_history, list) or not all(isinstance(spec, str) for spec in saga_history + saga_models):
        raise SetupError("Invalid Saga models in manifest.json; reconcile it before retrying.")
    gate = getattr(args, "worklink_gate", None)
    gate = previous.get("worklink_gate", "local") if gate is None else gate
    if not isinstance(gate, str):
        raise SetupError("Invalid worklink gate in manifest.json; reconcile it before retrying.")
    gate = validate("worklink_gate", gate)
    quick_gate_command = getattr(args, "quick_gate_command", None)
    quick_gate_command = previous.get("quick_gate_command") if quick_gate_command is None else quick_gate_command
    if quick_gate_command is not None:
        if not isinstance(quick_gate_command, str):
            raise SetupError("Invalid quick gate command in manifest.json; reconcile it before retrying.")
        quick_gate_command = validate("quick_gate_command", quick_gate_command)
        if gate != "ci":
            raise SetupError("--quick-gate-command is only valid with --worklink-gate ci.")
    heavy_lock_dir = _heavy_lock_dir(args, previous)
    heavy_lock_timeout = _heavy_lock_timeout(args, previous, heavy_lock_dir)
    spec = preflight_spec or _field(args, "model_spec", "Model spec: choose claude-code:model or codex-plus:model for a subscription, "
                                   "or API-backed openai:model or anthropic:model; used for agent turns.")
    host = _worklink_host(previous, spec)
    provider = spec.split(":", 1)[0]
    claude = provider == "claude-code"
    agent_toolchain = _agent_toolchain() if claude and host == "opencode" else None
    if deploy.exists() and (not deploy.is_dir() or deploy.is_symlink()):
        raise SetupError("Deployment directory must be a real directory; choose a new --deploy path.")
    existing_env, prior = _deployment_env(deploy)
    builder_spec = None
    if agent_toolchain:
        # The builders followed the agent's model so far; let them keep that one.
        builders = _kept_builder_model(previous, prior)
        builder_spec = None if _compose_value(prior, "MIMIR_WORKLINK_MODEL_SPEC") else builders
        print("Worklink builders keep the model " + builders)
    tracing_env, tracing_manifest = _tracing_settings(args, previous, prior, repo.lower())
    alert_adapter, alert_channel_id, alert_env = _alert_settings(args, owner, previous, prior)
    print("Operator alerts: " + alert_adapter + (" (" + alert_channel_id + ")" if alert_channel_id else ""))
    token = _secret(args, "github_token", "Bot PAT: create it with the settings above; input is hidden.", previous=prior.get("GITHUB_TOKEN"))
    validate_token(token, bot, repo, request)
    tracker_env: dict[str, str] = {}
    if "linear" in trackers:
        tracker_env["LINEAR_API_KEY"] = _secret(args, "linear_api_key", "Linear access token (input hidden).",
                                                previous=prior.get("LINEAR_API_KEY"))
    if "jira" in trackers:
        tracker_env["JIRA_SITE"] = str(tracker_settings["jira_site"])
        email = getattr(args, "jira_email", None)
        if email is not None:
            if getattr(args, "jira_email_file", None) is not None or getattr(args, "jira_email_stdin", False):
                raise SetupError("Choose only one source for jira email.")
            if not _EMAIL.fullmatch(email.strip()):
                raise SetupError("Invalid jira email; supply a valid jira email (see --help).")
            email = email.strip()
        else:
            email = _secret(args, "jira_email", "Jira service account email (input hidden).",
                            previous=prior.get("JIRA_EMAIL"))
        tracker_env["JIRA_EMAIL"] = email
        tracker_env["JIRA_API_TOKEN"] = _secret(args, "jira_api_token", "Jira service account API token (input hidden).",
                                                previous=prior.get("JIRA_API_TOKEN"))
    key_name = provider.upper() + "_API_KEY" if provider not in {"codex-plus", "claude-code"} else None
    claude_token = _claude_token(args, previous=prior.get("CLAUDE_CODE_OAUTH_TOKEN")) if claude else None
    model_key = (_secret(args, "model_key", f"Model key: obtain it in your {provider} API console; input is hidden.",
                         previous=prior.get(key_name)) if key_name else None)
    saga_spec = _field(args, "saga_model_spec",
                        "Saga makes frequent, short, latency-sensitive memory calls; a faster, cheaper model is recommended for API providers. "
                        f"Recommended: {provider}:{DEFAULT_SAGA_MODELS[provider]}:{DEFAULT_SAGA_EFFORT}. "
                        f"Your agent's {spec} is also available if you prefer it.",
                        default=provider + ":" + DEFAULT_SAGA_MODELS[provider] + ":" + DEFAULT_SAGA_EFFORT)
    saga_provider = saga_spec.split(":", 1)[0]
    saga_key_env = saga_provider.upper() + "_API_KEY" if saga_provider not in {"codex-plus", "claude-code"} else None
    if claude and saga_provider == "anthropic":
        raise SetupError("The Claude subscription route does not use ANTHROPIC_API_KEY; choose claude-code for Saga.")
    if not claude and saga_provider == "claude-code":
        raise SetupError("Claude Saga requires a claude-code:* agent model.")
    extra_keys = {}
    if saga_key_env and saga_key_env != key_name:
        extra_keys[saga_key_env] = _secret(args, "saga_model_key", "Saga model API key (input hidden).", previous=prior.get(saga_key_env))
    embedding = _field(args, "embedding", "Embedding model: local voyage-4-nano runs on CPU without a key "
                       "and shares Voyage 4's embedding space; API providers are also available.", default="local")
    embedding_key_env = EMBEDDING_MODELS[embedding.split(":", 1)[0]][3]
    if embedding_key_env and embedding_key_env == key_name:
        print(f"Reusing {key_name} for embeddings.")
    elif embedding_key_env and embedding_key_env not in extra_keys:
        extra_keys[embedding_key_env] = _secret(args, "embedding_key", "Embedding API key (input hidden).",
                                                 previous=prior.get(embedding_key_env))
    requested_version = getattr(args, "mimir_version", None)
    if requested_version is None and previous:
        requested_version = previous.get("mimir_version")
        if not isinstance(requested_version, str) or not requested_version:
            raise SetupError("Missing exact Mimir version in manifest.json; reconcile it before retrying.")
    release = resolve_release(requested_version, architecture=architecture)
    mimir_version = release.version
    wheels = {wheel.name: {"filename": wheel.filename, "sha256": wheel.sha256}
              for wheel in (release.agent, release.cultivate)}
    if previous and requested_version == previous.get("mimir_version") and wheels != previous.get("wheels"):
        raise SetupError("Resolved wheels differ from manifest.json for the saved Mimir version; refusing changed release files.")
    identity = _image_identity(mimir_version, wheels, architecture,
                               claude_toolchain=_worklink_toolchain() if host == "claude_code" else agent_toolchain)
    try:
        snapshot = resolve_repository_snapshot(
            repo, getattr(args, "branch", None),
            previous.get("branch") if str(previous.get("slug", "")).lower() == repo.lower() else None,
            token, request=request,
        )
        declaration = read_project_tools(snapshot, token, request=request)
    except ProjectToolsError as exc:
        raise SetupError(str(exc)) from None
    branch = snapshot.branch
    files = {name: _content(repo, snapshot.commit, name, token, request) for name in
             ("rust-toolchain.toml", "Cargo.toml", "package.json", "pyproject.toml", "uv.lock", ".python-version")}
    tree = [vars(entry) for entry in snapshot.tree]
    files.update(_tool_pin_files(repo, snapshot.commit, token, tree, request))
    kind, version, suggestion = detect_toolchain(files)
    sccache = getattr(args, "sccache", None)
    sccache = previous.get("sccache", True) if sccache is None else sccache
    if not isinstance(sccache, bool):
        raise SetupError("Invalid sccache setting in manifest.json; expected a boolean.")
    sccache_cache_size = getattr(args, "sccache_cache_size", None)
    if sccache_cache_size is None:
        sccache_cache_size = previous.get("sccache_cache_size", DEFAULT_SCCACHE_CACHE_SIZE)
    try:
        toolchain_test_env(kind, sccache=sccache, sccache_cache_size=sccache_cache_size)
    except ValueError as exc:
        raise SetupError(str(exc)) from None
    suggestion = _verify_script(repo, snapshot.commit, token, request, tree) or suggestion
    nextest_version = _tool_pin(files, "nextest", DEFAULT_NEXTEST_VERSION)
    uv_version = _tool_pin(files, "uv", DEFAULT_UV_VERSION)
    target = f"{architecture}-unknown-linux-gnu"
    try:
        project_tools = resolve_project_tools(
            snapshot, declaration, toolchain=kind, toolchain_version=version, uv_version=uv_version,
        )
        staging = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="cultivate-assets-")))
        assets, offline = stage_project_tool_assets(project_tools, target, token, staging, request=request)
    except ProjectToolsError as exc:
        raise SetupError(str(exc)) from None
    print(f"Project tools: {repo} branch={branch} commit={snapshot.commit} "
          f"sha256={project_tools.sha256 or 'absent'}")
    for record in project_tools.to_record()["tools"]:
        print(json.dumps({key: value for key, value in record.items() if key not in {"url", "targets"}},
                         sort_keys=True))
    sccache_version = (_tool_pin(files, "sccache", DEFAULT_SCCACHE_VERSION)
                       if kind == "rust" and sccache else DEFAULT_SCCACHE_VERSION)
    print(f"Detected {kind} {version}; suggested test command: {suggestion}")
    print("System packages: " + (", ".join(system_packages) if system_packages else "none"))
    test = _field(args, "test_command", "Test command: verify in your repo's CI/docs, then confirm this suggestion or override it.", default=suggestion)
    review_tests = _field(args, "review_tests", "Review tests (targeted/full/none): CI supplies full-suite evidence when targeted or none.", default="targeted")
    previous_port = None
    compose_path = deploy / "compose.yml"
    if compose_path.is_file():
        match = re.search(r'127\.0\.0\.1:(\d+):8080', compose_path.read_text())
        previous_port = match.group(1) if match else None
    port = int(_field(args, "port", "Port: find a free localhost port; never expose this agent directly on the network.", default=previous_port or str(_port())))
    if deploy.exists() and any(deploy.iterdir()) and not compose_path.is_file():
        raise SetupError("Deployment directory is not an existing Cultivate setup; choose an empty --deploy directory.")
    if compose_path.is_file():
        print("Existing deployment found; checking and preserving operator secrets and provisioned state.")
    old_image = _previous_image(deploy, previous) if compose_path.is_file() else None
    if compose_path.is_file() and old_image is None:
        raise SetupError("Cannot identify previous agent image from build.sh; reconcile it before retrying.")
    tag = "mimir-cultivate-root:" + identity
    layer_tag = "mimir-cultivate-agent:" + identity + "-" + kind + version.replace(".", "-")
    # OpenCode builders run on the agent's Codex login, which the codex-plus extra refreshes.
    codex = provider == "codex-plus" or saga_provider == "codex-plus" or agent_toolchain is not None
    extras = {provider, saga_provider, "mcp", "local-embeddings"}
    if codex:
        extras.add("codex-plus")
    if tracing_env:
        extras.add("otel")
    if alert_adapter in {"discord", "slack"}:
        extras.add(alert_adapter)
    build_args = ["--build-arg BASE_IMAGE=" + _PYTHON_BASE_IMAGE,
                   "--build-arg MIMIR_INSTALL_MODE=pypi", "--build-arg MIMIR_VERSION=" + mimir_version,
                  "--build-arg MIMIR_AGENT_WHEEL=" + wheels["mimir-agent"]["filename"],
                  "--build-arg MIMIR_CULTIVATE_WHEEL=" + wheels["mimir-cultivate"]["filename"],
                  "--build-arg MIMIR_AGENT_SHA256=" + release.agent.sha256,
                  "--build-arg MIMIR_CULTIVATE_SHA256=" + release.cultivate.sha256,
                  "--build-arg MIMIR_PLUGIN_SELECTION=cultivate",
                  "--build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build",
                  "--build-arg MIMIR_ENABLE_OPENCODE=1",
                  "--build-arg MIMIR_EXTRAS=" + ",".join(sorted(extras))]
    context_helper = _build_context_helper(host)
    provision = _PROVISION
    if kind == "rust":
        provision = provision.replace(
            "toolchain=m.get('toolchain'),",
            "toolchain=m.get('toolchain'), sccache=m.get('sccache', True), "
            "sccache_cache_size=m.get('sccache_cache_size', '20G'),")
    if agent_toolchain:
        build_args.append("--build-arg MIMIR_ENABLE_CLAUDE_CODE=1")
    if host == "claude_code":
        build_args = [arg for arg in build_args if arg != "--build-arg MIMIR_ENABLE_OPENCODE=1"]
        build_args.extend(["--build-arg MIMIR_WORKLINK_HOST=claude_code",
                           "--build-arg MIMIR_ENABLE_OPENCODE=0", "--build-arg MIMIR_ENABLE_CLAUDE_CODE=1"])
        provision = _PROVISION.replace("previous_tracker=m.get('previous_tracker_config'))",
                                       "previous_tracker=m.get('previous_tracker_config'), "
                                       "model_spec=os.environ['MIMIR_MODEL_SPEC'])")
    interpreter = str(Path(sys.executable).absolute())
    if not Path(interpreter).is_file():
        raise SetupError("Cannot record the setup Python interpreter for later builds.")
    build_script = ("#!/bin/sh\nset -eu\ncd \"$(dirname \"$0\")\"\n"
                     + "context=$(mktemp -d)\ntrap 'rm -rf \"$context\"' EXIT HUP INT TERM\n"
                     # Prefer the interpreter setup ran with; a later rebuild must not
                     # depend on it surviving (e.g. a removed setup venv, #2121).
                     + "interpreter=" + shlex.quote(interpreter) + "\n"
                     + "[ -x \"$interpreter\" ] || interpreter=$(command -v python3 || true)\n"
                     + "[ -n \"$interpreter\" ] || { echo 'build.sh needs python3 on PATH: the "
                     + "interpreter setup used is gone' >&2; exit 1; }\n"
                     + "\"$interpreter\" -I -S -c 'import hashlib, pathlib, sys; "
                     + "sys.exit(0 if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() == sys.argv[2] "
                     + "else \"build context helper differs from setup; refusing rebuild\")' "
                     + "build_context.py " + _digest(context_helper) + "\n"
                     + '"$interpreter" -I -S build_context.py '
                    + '"$context" ' + '"wheels/' + release.agent.filename + '" "wheels/' + release.cultivate.filename
                    + '" "' + mimir_version + '" "' + release.agent.sha256 + '" "' + release.cultivate.sha256 + '"\n'
                    + "docker build --platform " + docker_platform + " -t " + tag + " " + " ".join(build_args) + ' "$context"\n'
                    + "docker build --platform " + docker_platform + " -t " + layer_tag + " -f Dockerfile.toolchain .\n")
    from mimir.scaffold_docker import render_compose_yml

    # Start from the existing loopback-only compose renderer; use root-image
    # service/volumes rather than its pypi installation build path.
    compose = render_compose_yml(service_name="agent", web_port=port, mode="pypi")
    provenance = ("# MIMIR_INSTALL_MODE=pypi MIMIR_VERSION=" + mimir_version + " MIMIR_AGENT_SHA256="
                  + release.agent.sha256 + " MIMIR_CULTIVATE_SHA256=" + release.cultivate.sha256 + "\n")
    compose = provenance + render_compose(compose, layer_tag, kind, repo.lower().split('/')[1], codex=codex,
                                          heavy_lock_dir=heavy_lock_dir, heavy_lock_timeout=heavy_lock_timeout,
                                          worklink_host=host, claude_agent=agent_toolchain is not None,
                                          worklink_model_spec=builder_spec, sccache=sccache)
    generated = {"compose.yml": compose, ".gitignore": "*\n", "build_context.py": context_helper,
                 "provision.py": provision, "compose.provision.yml": provenance + _PROVISION_COMPOSE}
    previous_hashes = previous.get("generated_sha256")
    # Keep ownership after tools are removed so a later re-addition does not
    # encounter unrecorded stale files. Never add these files to tool-free setups.
    has_tools_context = bool(project_tools.tools) or (
        isinstance(previous_hashes, dict) and bool(PROJECT_TOOLS_CONTEXT_FILES & previous_hashes.keys()))
    tools_context = ({
        **project_tools_context(project_tools, target=target, offline=offline), **assets,
    } if has_tools_context else {})
    previous_assets = ({name for name in previous_hashes if is_project_tool_asset_file(name)}
                       if isinstance(previous_hashes, dict) else set())
    retired_assets = previous_assets - assets.keys()
    generated.update(tools_context)
    dockerignore = "*\n!Dockerfile.toolchain\n" + "".join(f"!{name}\n" for name in tools_context)
    if has_tools_context:
        generated[".dockerignore"] = dockerignore
    if previous_hashes is None:
        _check_write(deploy / ".dockerignore", dockerignore)
    # Older setups owned a fixed, deny-all context allowlist without recording
    # its hash. Accept only that exact legacy file when adding hash bookkeeping.
    generated_previous = previous
    if isinstance(previous_hashes, dict):
        generated_previous = {**previous, "generated_sha256": {
            ".dockerignore": _digest("*\n!Dockerfile.toolchain\n"),
            **previous_hashes,
        }}
    _check_generated(deploy, [*generated, *sorted(retired_assets)], generated_previous,
                     force=bool(getattr(args, "force", False)),
                     new_files=PROJECT_TOOLS_CONTEXT_FILES | assets.keys())
    # Query the old running container before publishing the new Compose image.
    was_running = False
    if old_image:
        was_running = bool(_run_step("Existing agent status check", run,
                                     ["docker", "compose", "ps", "-q", "agent"], cwd=deploy))
    if was_running and not getattr(args, "force", False):
        _check_in_flight(deploy, run)
    if old_image and previous["mimir_version"] != mimir_version:
        print(f"Upgrading {previous['mimir_version']} -> {mimir_version}")
    if codex:
        _check_codex_directory(deploy)
    wheel_dir = deploy / "wheels"
    if wheel_dir.is_symlink() or (wheel_dir.exists() and not wheel_dir.is_dir()):
        raise SetupError("Deployment wheels directory must be a real directory; move it aside and retry.")
    for wheel in (release.agent, release.cultivate):
        path = wheel_dir / wheel.filename
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise SetupError("Deployment wheel path is not a regular file; move it aside and retry.")
        if path.exists() and hashlib.sha256(path.read_bytes()).hexdigest() != wheel.sha256 and not getattr(args, "force", False):
            raise SetupError("Deployment wheel differs from the verified PyPI release; reconcile it before retrying.")
    env_updates = {
        "MIMIR_API_KEY": secrets.token_urlsafe(32), "GITHUB_TOKEN": token, "GH_TOKEN": token,
        "GH_USER_NAME": bot, "GH_USER_EMAIL": bot_email, "MIMIR_GITHUB_SELF_LOGIN": bot,
        # Default only when absent; preserve operator settings for admission to verify.
        "MIMIR_FACTORY_PUBLISHING_IDENTITY": prior.get("MIMIR_FACTORY_PUBLISHING_IDENTITY", bot),
        "GITHUB_REPOS": repo, "MIMIR_MODEL_SPEC": spec,
        "MIMIR_FACTORY_EPICS_ENABLED": "1" if factory_epics else "0",
          "MIMIR_WEB_HOST": "0.0.0.0", **extra_keys, **alert_env, **tracker_env, **tracing_env,
    }
    if key_name:
        env_updates[key_name] = model_key
    if claude_token is not None:
        env_updates["CLAUDE_CODE_OAUTH_TOKEN"] = claude_token
    env_text, api_key = _plan_env(deploy, env_updates,
                                manage_alerts=alert_adapter != "none" or "operator_alert_adapter" in previous,
                                managed_model=provider in {"codex-plus", "claude-code"}, manage_tracing=True,
                                # Only a Claude agent uses the token, whoever put it there.
                                retired={"CLAUDE_CODE_OAUTH_TOKEN"} if previous.get("agent_toolchain") and not claude else ())
    # Provisioning code is a static, non-secret program read from the selected
    # pinned image; values are passed through compose.env or a non-secret manifest.
    project_tool_env = project_tools.exported_env
    manifest = {"slug": repo.lower(), "branch": branch, "toolchain": kind, "owner": owner, "display": display,
                   "email": owner_email, "test": test, "review_tests": review_tests,
                   "project_tools": project_tools.to_record(),
                   **({"project_tool_env": project_tool_env} if project_tool_env else {}),
                   "auto_review": auto_review,
                   "factory_epics": factory_epics,
                   "worklink_gate": gate, "quick_gate_command": quick_gate_command,
                   "trackers": trackers, "tracker_settings": tracker_settings,
                   "tracker_config": _tracker_config(trackers, tracker_settings),
                   "previous_tracker_config": previous.get("tracker_config"),
                   "rotate": bool(args.rotate_web_key),
                  "force": bool(getattr(args, "force", False)),
                  "saga_model_spec": saga_spec, "embedding": embedding, "reembed": bool(args.reembed),
                   "saga_model_history": list(dict.fromkeys(saga_history + saga_models)),
                   "system_packages": system_packages, "heavy_lock_dir": heavy_lock_dir,
                   "heavy_lock_timeout": heavy_lock_timeout,
                   "operator_alert_adapter": alert_adapter, "operator_alert_channel_id": alert_channel_id,
                    "mimir_install_mode": "pypi", "mimir_version": mimir_version, "wheels": wheels,
                    "toolchain_version": version, "layer_tag": layer_tag, "docker_platform": docker_platform,
                    "generated_sha256": {name: _digest(text) for name, text in generated.items()},
                    **(tracing_manifest if tracing_env else {})}
    if host == "claude_code":
        manifest["worklink_toolchain"] = _worklink_toolchain()
    if agent_toolchain:
        manifest["agent_toolchain"] = agent_toolchain
    if builder_spec:
        manifest["worklink_model_spec"] = builder_spec
    if kind == "rust":
        manifest.update(sccache=sccache, sccache_cache_size=sccache_cache_size)
    # Plan and validate every host-side write before changing the deployment.
    writes = {
        "Dockerfile.toolchain": (render_layer(kind, version, tag, nextest_version=nextest_version,
                                             uv_version=uv_version, system_packages=system_packages,
                                             sccache=sccache, sccache_version=sccache_version,
                                             sccache_cache_size=sccache_cache_size,
                                              project_tools=project_tools, tools_context=tools_context), 0o644),
        "build.sh": (build_script, 0o755),
        **{name: (text, 0o600 if name in assets else 0o644) for name, text in generated.items()},
        ".dockerignore": (dockerignore, 0o644),
        "compose.env": (env_text, 0o600),
        "manifest.json": (json.dumps(manifest, indent=2) + "\n", 0o644),
    }
    for name, (text, mode) in writes.items():
        _check_write(deploy / name, text, replace=name != ".dockerignore" or has_tools_context)
    key_path = deploy / "owner-web-key"
    if not getattr(args, "no_start", False) and (key_path.is_symlink() or (key_path.exists() and not key_path.is_file())):
        raise SetupError("Owner web key path must be a regular file; move it aside and retry.")

    # Wheel resource validation can also reject a release. Assemble the context
    # outside the deployment, before publishing even the first wheel.
    from mimir.plugin_dockerfile import build_pypi_context
    temporary = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="cultivate-build-")))
    context = temporary / "context"
    for wheel in (release.agent, release.cultivate):
        (temporary / wheel.filename).write_bytes(wheel.data)
    try:
        build_pypi_context(context, agent_wheel=temporary / release.agent.filename,
                           cultivate_wheel=temporary / release.cultivate.filename,
                           version=mimir_version, agent_sha256=release.agent.sha256,
                           cultivate_sha256=release.cultivate.sha256,
                           **({"worklink_host": host} if host == "claude_code" else {}))
    except (ValueError, OSError):
        raise SetupError("Cannot assemble verified wheel Docker context; check released wheel resources.") from None
    if agent_toolchain and "opencode:1:1" not in (
            context / "plugins/cultivate/mimir_cultivate/docker/base.sh").read_text():
        raise SetupError(f"The deployment was not changed. Mimir {mimir_version} cannot run a Claude agent with "
                         "OpenCode builders; pass --mimir-version with a release that can.")

    rollback_stack = stack.enter_context(ExitStack())
    # Only upgrades have a prior deployment to restore, including with --force.
    if old_image:
        paths = [deploy / name for name in (*writes, *retired_assets)]
        if not getattr(args, "no_start", False):
            paths.append(key_path)
        paths.extend(wheel_dir / wheel.filename for wheel in (release.agent, release.cultivate))
        directories = [deploy, wheel_dir] + ([deploy / "codex"] if codex else [])
        rollback_stack.enter_context(_deployment_update(deploy, paths, directories))
    deploy.mkdir(parents=True, exist_ok=True)
    deploy.chmod(0o700)
    if codex:
        _codex_directory(deploy)
        print("Codex subscription login (use this deployment only): " + _codex_login_command(deploy))
    wheel_dir.mkdir(exist_ok=True)
    for wheel in (release.agent, release.cultivate):
        path = wheel_dir / wheel.filename
        if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest() != wheel.sha256:
            path.write_bytes(wheel.data)
        path.chmod(0o600)
    for name, (text, mode) in writes.items():
        _write(deploy / name, text, mode=mode, replace=name != ".dockerignore" or has_tools_context)
    for name in retired_assets:
        (deploy / name).unlink(missing_ok=True)
    # The provision script and manifest are mounted read-only for a one-shot
    # non-root container, never into the long-running agent.
    no_start = bool(getattr(args, "no_start", False))
    def docker_step(step: str, argv: list[str], *, image: str | None = None) -> str:
        try:
            label = f"Docker {step} ({image})" if image is not None else f"Docker {step}"
            return _run_step(label, run, argv, cwd=deploy)
        except _CommandTimedOut:
            raise
        except SetupError as exc:
            if str(exc) in {_PUSH_PROBE_HELP, _PUSH_PROBE_UNREACHABLE_HELP, _WORKLINK_EDITED_HELP} or str(exc).startswith("Modified Cultivate skill cultivate:"):
                raise
            if image is not None and isinstance(exc, _CommandFailed):
                # An image build's output is the only diagnosis (e.g. a system
                # package missing on the base image). Its arguments and context
                # carry no secrets; still redact every value setup or
                # compose.env holds (#2121).
                tail = _redacted_tail(exc.output, _deployment_secrets(deploy, env_updates))
                raise SetupError(
                    f"Docker {step} failed ({image}). Last build output:\n{tail}\n"
                    f"Fix the cause, for example a --system-packages name that {_PYTHON_BASE_IMAGE} "
                    "does not provide, then rerun setup.") from None
            # Do not interpolate subprocess output (including compose.env values).
            raise SetupError(f"Docker {step} failed; inspect the deployment and docker compose logs.") from None

    print(f"Building verified PyPI Mimir {mimir_version}")
    docker_step("build", ["docker", "build", "--platform", docker_platform, "-t", tag, *sum((["--build-arg", arg.removeprefix("--build-arg ")] for arg in build_args), []), str(context)],
                image="Mimir root image")
    docker_step("build", ["docker", "build", "--platform", docker_platform, "-t", layer_tag, "-f", "Dockerfile.toolchain", "."],
                image="agent toolchain layer")
    _verify_project_tools_image(layer_tag, project_tools, run=lambda argv: run(argv, cwd=deploy))
    docker_step("init", ["docker", "compose", "run", "--rm", "init"])
    if codex and not no_start:
        # Before anything stops or changes in the agent's home.
        try:
            _require_codex_login(deploy, run)
        except _CodexLoginRequired:
            # Both images are built. The login command needs the new Compose
            # file and its Codex bind mount before the operator can retry setup.
            rollback_stack.close()
            if was_running:
                print("Agent remains running on its previous image.")
            raise
    stop_agent = ["docker", "compose", "stop", "agent"]
    stopped = False
    try:
        if was_running:
            docker_step("stop", stop_agent)
            stopped = True
        provisioned = docker_step("provision", ["docker", "compose", "-f", "compose.yml", "-f", "compose.provision.yml", "run", "--rm", "--no-deps",
                                           "--user", "1001:1001", "--entrypoint", "python", "agent", "/opt/cultivate-provision.py"])
    except (Exception, KeyboardInterrupt) as exc:
        if was_running:
            failure = "Provisioning failed" if stopped else "Stopping the agent failed"
            if isinstance(exc, KeyboardInterrupt):
                failure = "Setup interrupted"
            try:
                if not stopped:
                    # Docker can keep stopping after the client exits. Wait
                    # for a bounded stop to complete before starting again.
                    docker_step("stop", stop_agent)
                # Start the existing container on its previous image.
                docker_step("start", ["docker", "compose", "start", "agent"])
            except (Exception, KeyboardInterrupt) as recovery_error:
                if isinstance(recovery_error, KeyboardInterrupt):
                    failure = "Setup interrupted"
                print(f"{failure}; the previous agent could not be restarted. Once it has stopped, "
                      "run docker compose start agent from the deployment directory.")
                if isinstance(recovery_error, KeyboardInterrupt):
                    raise
            else:
                print(f"{failure}; agent restarted on its previous image.")
        raise
    for line in provisioned.splitlines():
        if line.startswith("Upgraded skill cultivate:"):
            print(line)
    if not no_start:
        # s6 starts the agent and daemon independently; setup and daemon-backed
        # workloads seed/reconcile the agent's login before checking readiness.
        try:
            docker_step("up", ["docker", "compose", "up", "-d", "agent"])
            # The new container is running; the old files would describe the wrong image.
            rollback_stack.close()
        except (_CommandTimedOut, KeyboardInterrupt):
            # Docker may have started the new container before the CLI stopped waiting.
            rollback_stack.close()
            raise
    if old_image and old_image[1] != layer_tag:
        print("Previous agent image retained: " + old_image[1])
        if ("agent_toolchain" in previous) != (agent_toolchain is not None):
            print("It needs its old model settings: to go back, rerun setup with the previous --model-spec.")
        else:
            print("Rollback (from " + str(deploy) + "): docker compose -f compose.yml -f <(printf 'services:\\n  agent:\\n    image: "
                  + old_image[1] + "\\n') up -d --force-recreate --no-deps agent")
    if not no_start and host == "opencode":
        _verify_opencode_daemon(deploy, run=run)
    if no_start:
        if project_tools.tools:
            print("Declared project tool image checks passed as uid 1002.")
        print(f"Build and provisioning complete. To start the agent later, from {deploy} run: docker compose up -d agent")
        if codex:
            print("First log in for this deployment: " + _codex_login_command(deploy))
        print("Then re-run mimir cultivate setup with the same deployment and settings, without --no-start, "
              "to retrieve the owner web key and verify the deployment. Live verification has not run.")
        return
    # docker cp writes into a pre-created mode-600 path, without putting key in
    # stdout, argv or the subprocess exception path.
    key_path = deploy / "owner-web-key"
    if key_path.is_symlink() or (key_path.exists() and not key_path.is_file()):
        raise SetupError("Owner web key path must be a regular file; move it aside and retry.")
    if not key_path.exists() or args.rotate_web_key:
        container = _run_step("Running agent status check for owner web key retrieval", run,
                              ["docker", "compose", "ps", "-q", "agent"], cwd=deploy)
        if not re.fullmatch(r"[a-f0-9]{12,64}", container):
            raise SetupError("Cannot locate running agent for web-key retrieval.")
        with os.fdopen(os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "wb") as out:
            proc = _run_step("Owner web key retrieval", subprocess.run,
                             ["docker", "exec", "-u", "1001", container, "cat", "/home/mimir/agent/owner-web-key"],
                             stdout=out, stderr=subprocess.DEVNULL, timeout=30, check=False)
        key_path.chmod(0o600)
        if proc.returncode:
            raise SetupError("Could not retrieve owner web key; check container home volume.")
    key_path.chmod(0o600)
    verify(deploy, port, repo, key_path.read_text().strip(), kind, version, system_packages,
           alert_adapter, **({"trackers": tuple(trackers)} if trackers else {}))
    print(f"Cultivate ready: http://127.0.0.1:{port}  Owner web key: {key_path}  Next: use the key to sign in.")
    print("Issues are tracked in Chainlink in the agent home (/home/mimir/agent).")
    print('File a leaf: docker compose exec -w /home/mimir/agent agent chainlink issue create '
          '"<title>" --description "<acceptance and review criteria>" --priority medium')
    print('Arm it: docker compose exec -w /home/mimir/agent agent chainlink issue label <issue-id> worklink:ready')


# The browser path is used by the one-shot provisioner to write test_env. The
# running agent does not need an ambient override for its worklink-only volume.
_PROVISION_COMPOSE = f"""\
services:
  agent:
    volumes:
      - ./provision.py:/opt/cultivate-provision.py:ro
      - ./manifest.json:/opt/cultivate-manifest.json:ro
    environment:
      {PLAYWRIGHT_ENV}: {PLAYWRIGHT_CACHE_DIR}
"""


_PROVISION = '''from pathlib import Path
import json
import os
import re
import subprocess
import tomllib
import uuid
import yaml
from mimir.identities_populator import add_identity_alias, issue_web_key
from mimir.identities import hash_web_key
from mimir.plugins.skills import (resolve_skill, selected_skills, install_skill, skill_state, skill_inventory,
                                   previous_skill_inventories, upgrade_command)
from mimir.skill_install import _file_hashes
from mimir_cultivate.setup import _provision_saga, _provision_worklink, _saga_settings, rust_focused_test_suites

m = json.loads(Path('/opt/cultivate-manifest.json').read_text())
changed = False
home = Path('/home/mimir/agent')
os.environ['HOME'] = '/home/mimir'
os.environ['XDG_CACHE_HOME'] = '/home/mimir/.cache'
repo = Path('/workspace') / m['slug'].split('/')[1]
origin = 'https://github.com/' + m['slug'] + '.git'
# Persist only the helper program, never the token. Git runs it for future
# fetch/push too; the credential is read at runtime from the process environment.
helper = '!f() { if [ "$1" = get ]; then printf "%s\\\\n" "username=x-access-token" "password=$GITHUB_TOKEN"; fi; }; f'
git_auth = ['git', '-c', 'credential.helper=', '-c', 'credential.https://github.com.helper=' + helper]
if not (repo / '.git').is_dir():
    subprocess.run(git_auth + ['clone', '--branch', m['branch'], origin, str(repo)],
                   capture_output=True, check=True)
subprocess.run(['git', '-C', str(repo), 'config', '--local', 'credential.helper', ''],
               capture_output=True, check=True)
subprocess.run(['git', '-C', str(repo), 'config', '--local', 'credential.https://github.com.helper', helper],
               capture_output=True, check=True)
result = subprocess.run(['git', '-C', str(repo), 'config', '--local', '--get', 'remote.origin.url'],
                        capture_output=True, text=True, check=True)
if result.stdout.strip() != origin:
    raise RuntimeError('existing checkout origin disagrees with target; refuse to bind')
# Use the checkout's persisted helper, exactly as the agent will. Never print
# git output: remote errors can reflect credentials. A dry run creates no ref.
probe = subprocess.run(['git', '-C', str(repo), 'push', '--dry-run', 'origin',
                        'HEAD:refs/heads/cultivate-setup-probe-' + uuid.uuid4().hex],
                       capture_output=True, check=False)
if probe.returncode:
    # Classify captured bytes locally; never relay git's credential-bearing output.
    auth_failure = re.search(
        rb'The requested URL returned error: (?:401|403)(?![0-9])|'
        rb'Authentication failed|Permission to .+ denied|could not read Username',
        probe.stderr, re.IGNORECASE,
    )
    marker = 'CULTIVATE_PUSH_PROBE_FAILED' if auth_failure else 'CULTIVATE_PUSH_PROBE_UNREACHABLE'
    print(marker, flush=True)
    raise SystemExit(1)
inventory = home / 'repositories.yaml'
config = yaml.safe_load(inventory.read_text()) if inventory.exists() else {}
config = config or {}
base = Path('/workspace/worklink/base') / repo.name
entry = {'slug': m['slug'], 'root': str(repo), 'mode': 'rw', 'origin': origin,
           'base_branch': m['branch'], 'test_command': m['test'], 'review_tests': m['review_tests'],
           'auto_review': m.get('auto_review', 'all'),
           'worklink_gate': m.get('worklink_gate', 'local'), 'quick_gate_command': m.get('quick_gate_command'),
           'worklink_base': str(base)}
rows = config.setdefault('repositories', [])
old = next((r for r in rows if r.get('slug') == m['slug']), None)
if m.get('toolchain') == 'rust' and (old is None or 'test_suites' not in old):
    entry['test_suites'] = rust_focused_test_suites(
        sccache=m.get('sccache', True), sccache_cache_size=m.get('sccache_cache_size', '20G'))
# Back-fill only fields absent from an otherwise identical legacy declaration.
# Explicit values (including the gate mode) are never silently replaced.
optional = {'worklink_base', 'review_tests', 'auto_review', 'worklink_gate', 'quick_gate_command', 'test_suites'}
if old is not None and set(entry) - set(old) <= optional and all(old[k] == entry[k] for k in old.keys() & entry.keys()):
    missing = {k: v for k, v in entry.items() if k not in old}
    old.update(missing)
    changed = bool(missing) or changed
# Compare and override only setup-owned fields; operator-only policy survives
# both forced reconciliation and subsequent ordinary/idempotent setup runs.
differs = old is not None and any(k not in old or old[k] != v for k, v in entry.items())
if differs and not m.get('force', False):
    raise RuntimeError('existing repository declaration differs; reconcile manually')
if differs:
    old.update(entry)
    changed = True
if old is None:
    rows.append(entry)
    changed = True
roots = config.setdefault('allowed_roots', [])
for path in ('/workspace/pr-leases', '/workspace/worklink'):
    if not any(r.get('root') == path for r in roots):
        roots.append({'root': path, 'mode': 'rw'})
        changed = True
text = yaml.safe_dump(config, sort_keys=False)
if not inventory.exists() or inventory.read_text() != text:
    inventory.write_text(text)
    changed = True
changed = _provision_worklink(home, entry, base=base,
                            checkout=repo, git_auth=git_auth, force=m.get('force', False),
                            toolchain=m.get('toolchain'),
                            tracker=m.get('tracker_config'),
                            previous_tracker=m.get('previous_tracker_config')) or changed
skills = []
for name in ('github-poller', 'github-ci-watch', 'github', 'review') + (('tracker-poller',) if m.get('trackers') else ()):
    skill = resolve_skill('cultivate:' + name, set())
    if skill is None:
        raise RuntimeError('missing optional Cultivate skill: ' + name)
    skills.append((skill, skill_state(home, skill)))
# Default skills are seeded by the selected plugin, not by setup. Only reconcile
# trees already present in this deployment; never install an unselected default.
for skill in selected_skills():
    if skill.candidate.name == 'cultivate' and skill.default:
        state = skill_state(home, skill)
        if state != 'not installed':
            skills.append((skill, state))
# Refuse before changing any skill, so a modified tree cannot leave a partial upgrade.
for skill, state in skills:
    if state == 'modified' and not m.get('force', False):
        print('CULTIVATE_SKILL_MODIFIED:' + skill.name, flush=True)
        raise RuntimeError('modified Cultivate skill ' + skill.label +
                           '; reconcile it or run ' + upgrade_command(skill) +
                           ' (or rerun setup with --force to back up and restore it)')
# Resolve all display metadata before the first install/restore. A metadata
# error must not interrupt the loop after earlier skills have been replaced.
upgrades = {}
for skill, state in skills:
    if state in ('upgrade available', 'modified'):
        releases = previous_skill_inventories(skill)
        old_release = 'modified'
        if state == 'upgrade available':
            # This walker is only for display, not upgrade authorization. Its
            # exclusions can differ from skill_state's strict tree comparison.
            actual = _file_hashes(home / 'skills' / skill.dirname)
            old_release = next((version for version, files in releases.items()
                                if files == actual), 'recorded release')
        inventory = skill_inventory(skill)
        new_release = next((version for version, files in releases.items()
                            if files == inventory), 'packaged')
        upgrades[skill.name] = (old_release, new_release)
identities = home / 'state' / 'identities.yaml'
doc = yaml.safe_load(identities.read_text()) if identities.exists() else {}
person = next((p for p in (doc or {}).get('people', []) if p.get('canonical') == m['owner']), None)
if person is not None and not {'user', 'admin'}.issubset(set(person.get('access', {}).get('roles', []))):
    raise RuntimeError('owner exists without admin+user roles; reconcile explicitly')
key_file = home / 'owner-web-key'
if key_file.is_symlink():
    raise RuntimeError('owner web key path must not be a symlink')
new_key = m['rotate'] or not key_file.exists()
if not new_key:
    key_file.chmod(0o600)
    if person is None or hash_web_key(key_file.read_text().strip()) not in person.get('aliases', []):
        raise RuntimeError('owner web-key file no longer matches identities; rotate explicitly')
# Up to here the previous agent can restart with its own Saga models and skills.
# Setup replaces only [llm] sections of models that it has been asked for, also
# in failed runs; any other section is an operator's edit.
saga = home / 'saga.toml'
llm = tomllib.loads(saga.read_text()).get('llm') if saga.is_file() and not saga.is_symlink() else None
record = home / '.mimir' / 'saga-setup-models'
try:
    recorded = record.read_text().splitlines()
except (OSError, UnicodeDecodeError):
    recorded = []
sections = {}
for spec in (*recorded, *m.get('saga_model_history', ()), m['saga_model_spec']):
    try:
        sections[spec] = _saga_settings(spec, m['embedding'])['llm']
    except Exception:
        pass  # A damaged line; the list is written again without it.
if list(sections) != recorded:
    record.parent.mkdir(exist_ok=True)
    temporary = record.with_suffix('.tmp')
    temporary.write_text('\\n'.join(sections))
    temporary.replace(record)
changed = _provision_saga(home, m['saga_model_spec'], m['embedding'], m['reembed'], previous_spec=next(
    (spec for spec, section in sections.items() if section == llm), None)) or changed
for skill, state in skills:
    if state == 'not installed':
        install_skill(home, skill)
        changed = True
    elif state in ('upgrade available', 'modified'):
        old_release, new_release = upgrades[skill.name]
        install_skill(home, skill, restore=True)
        print('Upgraded skill ' + skill.label + ' (' + old_release + ' -> ' + new_release + ')')
        changed = True
if person is None:
    add_identity_alias(home, m['owner'], 'email:' + m['email'], m['display'])
    changed = True
if new_key:
    from mimir.identities_populator import _default_web_key
    import os
    raw = _default_web_key()
    fd = os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as output:
        output.write(raw + '\\n')
    issue_web_key(home, m['owner'], roles=['user', 'admin'] if person is None else None,
                  label='cultivate-setup', rotate=m['rotate'], key_factory=lambda: raw)
    changed = True
print('SETUP_CHANGED=' + ('1' if changed else '0'))
'''
