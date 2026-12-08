"""Validated project tool declarations and their immutable repository provenance."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shlex
import stat
import tomllib
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from importlib import resources
from pathlib import Path
from typing import AbstractSet, Callable, Literal, Mapping
from urllib.parse import quote, unquote, urlsplit

from .project_tools_installer import ALIAS_DIR, InstallerError, _download_https


DECLARATION_PATH = ".mimir/tools.toml"
MAX_DECLARATION_BYTES = 65536
PROJECT_TOOLS_INSTALLER = "project_tools_installer.py"
PROJECT_TOOLS_PAYLOAD = "project_tools_payload.b64"
PROJECT_TOOLS_CONTEXT_FILES = frozenset({PROJECT_TOOLS_INSTALLER, PROJECT_TOOLS_PAYLOAD})
_INSTALL_DIRECTORY = "/root/.mimir-project-tools"
PROJECT_TOOL_ENV_FILE = Path("/usr/local/share/mimir-project-tools-env.json")
_ARCHIVE_TARGETS = frozenset({"aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu"})
_ASSET_FILE = re.compile(r"project_tools_asset_[0-9a-f]{64}\.bin")
_EXPORT_NAME = re.compile(r"[A-Z][A-Z0-9_]{0,63}_(BIN|DIR)")
_EXPORT_RESERVED = (
    "LD_", "DYLD_", "MIMIR_", "GIT_", "SSH_", "GH_", "GITHUB_", "PYTHON",
    "NODE_", "NPM_", "CARGO_", "RUST",
)
REVIEWED_UV_VERSIONS = frozenset({"0.11.0"})
RUST_COMPONENT_PROXIES = {
    "clippy": ("cargo-clippy", "clippy-driver"),
    "rustfmt": ("cargo-fmt", "rustfmt"),
    "rust-analyzer": ("rust-analyzer",),
}
RESERVED_COMMANDS = frozenset(
    "bash sh env python python3 pip pip3 uv uvx node npm npx corepack rustup rustc "
    "cargo rustdoc rust-gdb rust-gdbgui rust-lldb cargo-fmt rustfmt cargo-clippy "
    "clippy-driver rust-analyzer cargo-miri miri cargo-nextest sccache playwright "
    "opencode codex claude chainlink gh factory feature-factory mimir".split()
)
_SHA = re.compile(r"[0-9a-f]{40}")
_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,213}")
_COMMAND = re.compile(r"[a-z0-9][a-z0-9._+-]{0,127}")
_SEMVER = re.compile(
    r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:-(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
_PY_VERSION = re.compile(
    r"[0-9]+(?:\.[0-9]+)*(?:(?:a|b|rc)[0-9]+)?"
    r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?"
)
Request = Callable[[str, str | None], tuple[int, object]]


class ProjectToolsError(ValueError):
    """A safe, operator-facing declaration or repository error."""


@dataclass(frozen=True)
class PythonRequirement:
    package: str
    version: str
    hashes: tuple[str, ...]


@dataclass(frozen=True)
class NpmTool:
    name: str
    package: str
    version: str
    integrity: str
    bin: str
    version_args: tuple[str, ...] = ("--version",)
    kind: Literal["npm"] = "npm"
    env: str | None = None

    @property
    def commands(self) -> tuple[str, ...]:
        return (self.bin,)

    @property
    def version_prefix(self) -> tuple[str, ...]:
        return (self.bin,)


@dataclass(frozen=True)
class RustupComponentTool:
    name: str
    toolchain_version: str
    version_args: tuple[str, ...] = ("--version",)
    kind: Literal["rustup-component"] = "rustup-component"
    env: str | None = None

    @property
    def commands(self) -> tuple[str, ...]:
        return RUST_COMPONENT_PROXIES[self.name]

    @property
    def version_prefix(self) -> tuple[str, ...]:
        return ("cargo", "clippy") if self.name == "clippy" else (self.name,)


@dataclass(frozen=True)
class UvTool:
    name: str
    package: str
    version: str
    hashes: tuple[str, ...]
    dependency: tuple[PythonRequirement, ...]
    bin: str
    version_args: tuple[str, ...] = ("--version",)
    interpreter: str = "/usr/local/bin/python"
    kind: Literal["uv-tool"] = "uv-tool"
    env: str | None = None

    @property
    def commands(self) -> tuple[str, ...]:
        return (self.bin,)

    @property
    def version_prefix(self) -> tuple[str, ...]:
        return (self.bin,)


@dataclass(frozen=True)
class ArchiveSource:
    url: str
    sha256: str


@dataclass(frozen=True)
class ArchiveTool:
    name: str
    source: ArchiveSource | None
    bin: str
    strip_components: int = 0
    version_args: tuple[str, ...] = ("--version",)
    kind: Literal["archive"] = "archive"
    targets: tuple[tuple[str, ArchiveSource], ...] = ()
    env: str | None = None

    def source_for(self, target: str | None) -> ArchiveSource:
        source = self.source or dict(self.targets).get(target)
        if source is None:
            raise ProjectToolsError(
                f"{DECLARATION_PATH}: archive tool {self.name!r} has no source for "
                f"image target {target or '(unspecified)'}."
            )
        return source

    @property
    def commands(self) -> tuple[str, ...]:
        return (self.name,)

    @property
    def version_prefix(self) -> tuple[str, ...]:
        return (self.name,)


ToolSpec = NpmTool | RustupComponentTool | UvTool | ArchiveTool


@dataclass(frozen=True)
class RepositoryTreeEntry:
    path: str
    type: str
    mode: str
    sha: str
    size: int | None


@dataclass(frozen=True)
class RepositorySnapshot:
    repository: str
    branch: str
    commit: str
    tree_sha: str
    tree: tuple[RepositoryTreeEntry, ...]


@dataclass(frozen=True)
class ResolvedProjectTools:
    snapshot: RepositorySnapshot
    sha256: str | None
    tools: tuple[ToolSpec, ...]
    toolchain: str
    toolchain_version: str
    uv_version: str

    @property
    def exported_env(self) -> dict[str, str]:
        return {tool.env: str(ALIAS_DIR / tool.commands[0])
                for tool in self.tools if tool.env is not None}

    def to_payload(self, *, target: str | None = None,
                   offline: frozenset[str] = frozenset()) -> dict[str, object]:
        tools = []
        for tool in self.tools:
            row = tool_to_payload(tool)
            if isinstance(tool, ArchiveTool):
                source = tool.source_for(target)
                row.pop("targets", None)
                row.update(asdict(source))
                if tool.name in offline:
                    del row["url"]
                    row["offline"] = True
            tools.append(row)
        return {
            **self.to_record(),
            "tools": tools,
            "toolchain": self.toolchain,
            "toolchain_version": self.toolchain_version,
            "uv_version": self.uv_version,
        }

    def to_record(self) -> dict[str, object]:
        return {
            "version": 1, "path": DECLARATION_PATH,
            "repository": self.snapshot.repository, "branch": self.snapshot.branch,
            "commit": self.snapshot.commit, "sha256": self.sha256,
            "tools": [tool_to_payload(tool) for tool in self.tools],
        }


def tool_to_payload(tool: ToolSpec) -> dict[str, object]:
    """Return JSON-compatible normalized data, never raw requirement text."""
    result: dict[str, object] = {
        "kind": tool.kind, "name": tool.name, "commands": list(tool.commands),
        "version_prefix": list(tool.version_prefix), "version_args": list(tool.version_args),
    }
    if tool.env is not None:
        result["env"] = tool.env
    if isinstance(tool, NpmTool):
        result.update(package=tool.package, version=tool.version,
                      integrity=tool.integrity, bin=tool.bin)
    elif isinstance(tool, UvTool):
        result.update(
            package=tool.package, version=tool.version, hashes=list(tool.hashes),
            dependency=[{"package": dep.package, "version": dep.version,
                         "hashes": list(dep.hashes)} for dep in tool.dependency],
            bin=tool.bin, interpreter=tool.interpreter,
        )
    elif isinstance(tool, RustupComponentTool):
        result.update(component=tool.name, toolchain_version=tool.toolchain_version)
    else:
        result.update(bin=tool.bin, strip_components=tool.strip_components)
        if tool.source is not None:
            result.update(asdict(tool.source))
        else:
            result["targets"] = {target: asdict(source) for target, source in tool.targets}
    return result


def resolve_project_tools(snapshot: RepositorySnapshot, content: bytes | None, *,
                          toolchain: str, toolchain_version: str,
                          uv_version: str) -> ResolvedProjectTools:
    """Bind parsed declarations to the digest of the exact acquired bytes."""
    tools = () if content is None else parse_project_tools(
        content, toolchain=toolchain, toolchain_version=toolchain_version,
        uv_version=uv_version,
    )
    return ResolvedProjectTools(
        snapshot, None if content is None else hashlib.sha256(content).hexdigest(),
        tools, toolchain, toolchain_version, uv_version,
    )


def _project_tools_command(operation: str, payload: dict[str, object]) -> list[str]:
    source = resources.files(__package__).joinpath("project_tools_installer.py").read_bytes()
    encoded_source = base64.b64encode(source).decode("ascii")
    bootstrap = (
        "import base64,sys,types; "
        "program=types.ModuleType('mimir_project_tools'); "
        "sys.modules[program.__name__]=program; namespace=program.__dict__; "
        f"exec(compile(base64.b64decode({encoded_source!r}),"
        "'<mimir-project-tools>','exec'),namespace); "
        "raise SystemExit(namespace['main']([sys.argv[1],''.join(sys.argv[2:])]))"
    )
    encoded_payload = base64.b64encode(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    # A bounded declaration can still exceed execve's per-argument limit after
    # JSON/base64 encoding. Reassemble chunks only inside the isolated bootstrap.
    chunks = [encoded_payload[start:start + 32768] for start in range(0, len(encoded_payload), 32768)]
    return ["/usr/local/bin/python", "-I", "-S", "-c", bootstrap, operation, *chunks]


def project_tools_context(tools: ResolvedProjectTools, *, target: str | None = None,
                          offline: frozenset[str] = frozenset()) -> dict[str, str]:
    """Return only wheel-owned code and the frozen normalized declaration."""
    source = resources.files(__package__).joinpath(PROJECT_TOOLS_INSTALLER).read_bytes()
    payload = json.dumps(
        tools.to_payload(target=target, offline=offline),
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return {
        PROJECT_TOOLS_INSTALLER: source.decode("utf-8"),
        PROJECT_TOOLS_PAYLOAD: base64.b64encode(payload).decode("ascii"),
    }


def render_project_tools_layer(tools: ResolvedProjectTools, *,
                               context: Mapping[str, str | Path] | None = None) -> str:
    """Render content-addressed instructions with no checkout or image imports."""
    if tools.sha256 is None:
        return ""
    layer = 'LABEL io.mimir.project-tools.sha256=' + json.dumps(tools.sha256) + "\n"
    if tools.tools:
        if context is None:
            context = project_tools_context(tools)
        layer += f"RUN install -d -o root -g root -m 0700 {_INSTALL_DIRECTORY}\n"
        for name in context:
            layer += (f"COPY --chown=root:root --chmod=0644 {name} "
                      f"{_INSTALL_DIRECTORY}/{name}\n")
        checks = [
            f"echo '{hashlib.sha256(text.encode('utf-8')).hexdigest()}  "
            f"{_INSTALL_DIRECTORY}/{name}' | sha256sum -c -"
            for name, text in context.items() if isinstance(text, str)
        ]
        # Read the payload inside Python, not via execve: JSON/base64 expansion
        # can exceed both Dockerfile's line limit and Linux's per-argument limit.
        # The installer itself is unchanged, as is the worker-uid probe transport.
        bootstrap = (
            "import pathlib,runpy,sys; "
            "program=runpy.run_path(sys.argv[1]); "
            "payload=pathlib.Path(sys.argv[2]); "
            "raise SystemExit(program['main'](['install',"
            "payload.read_text(encoding='ascii')],asset_directory=payload.parent))"
        )
        command = shlex.join([
            "/usr/local/bin/python", "-I", "-S", "-c", bootstrap,
            f"{_INSTALL_DIRECTORY}/{PROJECT_TOOLS_INSTALLER}",
            f"{_INSTALL_DIRECTORY}/{PROJECT_TOOLS_PAYLOAD}",
        ])
        layer += "RUN " + " && ".join([
            *checks, command, f"rm -rf {_INSTALL_DIRECTORY}",
        ]) + "\n"
        if tools.exported_env:
            record = json.dumps({"repository": tools.snapshot.repository.lower(),
                                 "env": tools.exported_env}, sort_keys=True)
            layer += (f"RUN umask 022 && printf '%s\\n' {shlex.quote(record)} "
                      f"> {PROJECT_TOOL_ENV_FILE}\n")
    return layer


def valid_export_name(name: object) -> bool:
    return (isinstance(name, str) and _EXPORT_NAME.fullmatch(name) is not None
            and not name.startswith(_EXPORT_RESERVED))


def is_project_tool_export(name: object, value: object, exports: Mapping[str, str]) -> bool:
    return valid_export_name(name) and isinstance(value, str) and exports.get(name) == value


def read_project_tool_env(repository: str | None = None) -> dict[str, str]:
    """Read the image-owned allowlist; never infer it from a worker or test config."""
    try:
        record = json.loads(PROJECT_TOOL_ENV_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if repository is not None and record["repository"] != repository.lower():
        return {}
    exports = record["env"]
    if not isinstance(exports, dict) or any(
        not valid_export_name(name) or not isinstance(path, str)
        or not path.startswith(f"{ALIAS_DIR}/")
        or _COMMAND.fullmatch(path.removeprefix(f"{ALIAS_DIR}/")) is None
        for name, path in exports.items()
    ):
        raise ProjectToolsError("Invalid project tool environment record in the image.")
    return exports


def _fail(location: str, message: str) -> None:
    raise ProjectToolsError(f"{DECLARATION_PATH}: {location}: {message}")


def _controls(value: str) -> bool:
    return any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in value)


def _text(row: dict, key: str, location: str, *, default: str | None = None) -> str:
    value = row.get(key, default)
    if not isinstance(value, str) or not value or _controls(value):
        _fail(f"{location}.{key}", "expected a nonempty string without controls")
    return value


def _match(value: str, pattern: re.Pattern, location: str, message: str) -> str:
    if not pattern.fullmatch(value):
        _fail(location, message)
    return value


def _keys(row: object, allowed: AbstractSet[str], location: str) -> dict:
    if not isinstance(row, dict):
        _fail(location, "expected a table")
    if row.keys() - allowed:
        _fail(location, "unknown field; use only documented fields")
    return row


def _hashes(row: dict, location: str) -> tuple[str, ...]:
    value = row.get("hashes")
    if (not isinstance(value, list) or not value
            or any(not isinstance(item, str) or not re.fullmatch(
                r"sha256:[0-9a-f]{64}", item) for item in value)):
        _fail(f"{location}.hashes", "required nonempty array of sha256 hashes")
    if len(set(value)) != len(value):
        _fail(f"{location}.hashes", "duplicate hashes are not allowed")
    return tuple(sorted(value))


def _python_requirement(row: dict, location: str) -> PythonRequirement:
    package = _text(row, "package", location)
    _match(package, re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"),
           f"{location}.package", "expected a Python distribution name")
    package = re.sub(r"[-_.]+", "-", package).lower()
    version = _match(_text(row, "version", location), _PY_VERSION,
                     f"{location}.version", "expected an exact supported Python version")
    return PythonRequirement(package, version, _hashes(row, location))


def _version_args(row: dict, location: str) -> tuple[str, ...]:
    args = row.get("version_args", ["--version"])
    if (not isinstance(args, list) or len(args) > 16
            or any(not isinstance(arg, str) or not arg or _controls(arg)
                   or len(arg.encode("utf-8")) > 256 for arg in args)
            or sum(len(arg.encode("utf-8")) for arg in args) > 4096):
        _fail(f"{location}.version_args", "expected at most 16 bounded literal arguments")
    return tuple(args)


def _name(value: str, location: str) -> str:
    return _match(value, _NAME, location, "expected a lowercase logical tool name")


def _command(value: str, location: str) -> str:
    return _match(value, _COMMAND, location, "expected a single lowercase command name")


def _archive_url(value: str, location: str) -> str:
    try:
        url = urlsplit(value)
        host = url.hostname
        valid = (url.scheme == "https" and host and url.port in (None, 443)
                 and url.username is None and url.password is None and not url.fragment
                 and not any(char.isspace() for char in value) and "\\" not in value
                 and len(host) <= 253 and all(re.fullmatch(
                     r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
                     for label in host.split(".")))
    except ValueError:
        valid = False
    if not valid:
        _fail(location, "expected a credential-free public HTTPS URL on port 443")
    return value


def _archive_bin(value: str, location: str) -> str:
    if value == ".":
        return value
    parts = value.split("/")
    if (len(value.encode("utf-8")) > 1024 or len(parts) > 32
            or "\\" in value or ":" in value
            or any(part in ("", ".", "..") for part in parts)):
        _fail(location, "expected a safe post-strip POSIX member path or '.'")
    return value


def _archive_source(row: dict, location: str) -> ArchiveSource:
    url = _archive_url(_text(row, "url", location), f"{location}.url")
    digest = _match(_text(row, "sha256", location), re.compile(r"[0-9a-f]{64}"),
                    f"{location}.sha256", "required lowercase SHA256 digest")
    return ArchiveSource(url, digest)


def parse_project_tools(content: bytes, *, toolchain: str, toolchain_version: str,
                        uv_version: str) -> tuple[ToolSpec, ...]:
    """Parse the closed v1 schema without consulting local files or environment."""
    if not isinstance(content, bytes) or len(content) > MAX_DECLARATION_BYTES:
        _fail("document", "expected UTF-8 bytes no larger than 65536 bytes")
    try:
        document = tomllib.loads(content.decode("utf-8"))
    except UnicodeError:
        _fail("document", "expected valid UTF-8")
    except tomllib.TOMLDecodeError as exc:
        # Parser messages can echo input. Preserve location, not source text.
        location = re.search(r"\(at (?:line [0-9]+, column [0-9]+|end of document)\)", str(exc))
        _fail("document", "invalid TOML " + (location.group() if location else ""))
    return _parse_tools(document, toolchain=toolchain,
                        toolchain_version=toolchain_version, uv_version=uv_version)


def _parse_tools(document: object, *, toolchain: str, toolchain_version: str,
                 uv_version: str) -> tuple[ToolSpec, ...]:
    document = _keys(document, {"version", "tool"}, "document")
    if type(document.get("version")) is not int or document["version"] != 1:
        _fail("version", "required integer version = 1")
    rows = document.get("tool", [])
    if not isinstance(rows, list) or len(rows) > 32:
        _fail("tool", "expected an array of at most 32 tables")
    tools: list[ToolSpec] = []
    names: set[str] = set()
    commands: set[str] = set()
    exports: set[str] = set()
    for index, row in enumerate(rows):
        loc = f"tool[{index}]"
        if not isinstance(row, dict):
            _fail(loc, "expected a table")
        kind = row.get("kind")
        if not isinstance(kind, str) or kind not in {
            "npm", "rustup-component", "uv-tool", "archive",
        }:
            _fail(f"{loc}.kind", "expected npm, rustup-component, uv-tool or archive")
        common = {"kind", "name", "version_args", "env"}
        fields = {
            "npm": {"package", "version", "integrity", "bin"},
            "uv-tool": {"package", "version", "hashes", "dependency", "bin"},
            "archive": {"url", "sha256", "targets", "bin", "strip_components"},
            "rustup-component": set(),
        }
        _keys(row, common | fields[kind], loc)
        args = _version_args(row, loc)
        env = row.get("env")
        if "env" in row:
            if not valid_export_name(env):
                _fail(f"{loc}.env", "expected a non-reserved uppercase name ending in _BIN or _DIR")
            if env in exports:
                _fail(f"{loc}.env", "duplicate exported environment name")
            exports.add(env)
        tool: ToolSpec
        if kind == "npm":
            package = _text(row, "package", loc)
            _match(package, re.compile(
                r"(?:@[a-z0-9][a-z0-9._-]*/)?[a-z0-9][a-z0-9._-]*"),
                f"{loc}.package", "expected a lowercase public npm package")
            if len(package) > 214:
                _fail(f"{loc}.package", "npm package name exceeds 214 characters")
            version = _match(_text(row, "version", loc), _SEMVER,
                             f"{loc}.version", "expected exact SemVer")
            integrity = _text(row, "integrity", loc)
            try:
                digest = base64.b64decode(integrity.removeprefix("sha512-"), validate=True)
                canonical = "sha512-" + base64.b64encode(digest).decode("ascii")
                if len(digest) != 64 or integrity != canonical:
                    raise ValueError
            except ValueError:
                _fail(f"{loc}.integrity", "required single canonical sha512 SRI")
            default_name = package.removeprefix("@").replace("/", "--")
            name = _name(_text(row, "name", loc, default=default_name),
                         f"{loc}.name")
            command = _command(_text(row, "bin", loc, default=package.split("/")[-1]),
                               f"{loc}.bin")
            tool = NpmTool(name, package, version, integrity, command, args, env=env)
        elif kind == "uv-tool":
            main = _python_requirement(row, loc)
            if uv_version not in REVIEWED_UV_VERSIONS:
                _fail(loc, "uv-tool requires reviewed uv version 0.11.0")
            deps = row.get("dependency", [])
            if not isinstance(deps, list):
                _fail(f"{loc}.dependency", "expected an array of requirement tables")
            closure = {main.package}
            requirements = []
            for dep_index, dep in enumerate(deps):
                dep_loc = f"{loc}.dependency[{dep_index}]"
                requirement = _python_requirement(
                    _keys(dep, {"package", "version", "hashes"}, dep_loc), dep_loc)
                if requirement.package in closure:
                    _fail(f"{dep_loc}.package", "duplicate normalized distribution")
                closure.add(requirement.package)
                requirements.append(requirement)
            name = _name(_text(row, "name", loc, default=main.package),
                         f"{loc}.name")
            command = _command(_text(row, "bin", loc, default=main.package),
                               f"{loc}.bin")
            tool = UvTool(name, main.package, main.version, main.hashes,
                          tuple(sorted(requirements, key=lambda dep: dep.package)), command, args, env=env)
        elif kind == "rustup-component":
            name = _text(row, "name", loc)
            if name not in RUST_COMPONENT_PROXIES:
                _fail(f"{loc}.name", "supported components: clippy, rustfmt, rust-analyzer")
            if toolchain != "rust" or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", toolchain_version):
                _fail(loc, "rustup-component requires an exact deployment Rust toolchain")
            tool = RustupComponentTool(name, toolchain_version, args, env=env)
        else:
            name = _name(_text(row, "name", loc), f"{loc}.name")
            _command(name, f"{loc}.name")
            source = None
            targets = ()
            if "targets" in row:
                if "url" in row or "sha256" in row:
                    _fail(f"{loc}.targets", "cannot combine targets with top-level url or sha256")
                table = _keys(row["targets"], _ARCHIVE_TARGETS, f"{loc}.targets")
                if not table:
                    _fail(f"{loc}.targets", "expected at least one target source")
                targets = tuple(
                    (target, _archive_source(_keys(entry, {"url", "sha256"}, f"{loc}.targets.{target}"),
                                             f"{loc}.targets.{target}"))
                    for target, entry in sorted(table.items())
                )
            else:
                source = _archive_source(row, loc)
            member = _archive_bin(_text(row, "bin", loc), f"{loc}.bin")
            strip = row.get("strip_components", 0)
            if type(strip) is not int or not 0 <= strip <= 16 or (member == "." and strip != 0):
                _fail(f"{loc}.strip_components", "expected integer 0..16; raw bin '.' requires 0")
            tool = ArchiveTool(name, source, member, strip, args, targets=targets, env=env)
        if tool.name in names:
            _fail(f"{loc}.name", "duplicate logical tool identity")
        for command in tool.commands:
            if command in commands:
                _fail(loc, "duplicate exported command")
            if command in RESERVED_COMMANDS and not isinstance(tool, RustupComponentTool):
                _fail(loc, "exported command is reserved by the deployment")
        names.add(tool.name)
        commands.update(tool.commands)
        tools.append(tool)
    return tuple(tools)


def _remote(request: Request, repository: str, route: str,
            token: str | None, label: str) -> dict:
    try:
        status, data = request(f"https://api.github.com/repos/{repository}{route}", token)
    except Exception:
        raise ProjectToolsError(f"Cannot read {label} from GitHub; check access and retry.") from None
    if status != 200 or not isinstance(data, dict):
        raise ProjectToolsError(f"Cannot read {label} from GitHub; check access and retry.")
    return data


def is_project_tool_asset_file(name: str) -> bool:
    return _ASSET_FILE.fullmatch(name) is not None


def _same_repo_release(url: str, repository: str) -> tuple[str, str] | None:
    parsed = urlsplit(url)
    parts = parsed.path.split("/")
    if (parsed.hostname == "github.com" and len(parts) == 7
            and "/".join(parts[1:3]).lower() == repository.lower()
            and parts[3:5] == ["releases", "download"] and all(parts[5:])):
        return unquote(parts[5]), unquote(parts[6])
    return None


def stage_project_tool_assets(
    tools: ResolvedProjectTools, target: str, token: str, directory: Path, *, request: Request,
) -> tuple[dict[str, Path], frozenset[str]]:
    """Fetch only the selected, same-repository release assets into private staging."""
    repository = tools.snapshot.repository
    archives = [(tool, tool.source_for(target)) for tool in tools.tools
                if isinstance(tool, ArchiveTool)]
    files: dict[str, Path] = {}
    offline: set[str] = set()
    for tool, source in archives:
        release = _same_repo_release(source.url, repository)
        if release is None:
            continue
        tag, asset = release
        data = _remote(request, repository, "/releases/tags/" + quote(tag, safe=""),
                       token, "project tool release")
        assets = data.get("assets")
        matches = [row.get("id") for row in assets if isinstance(row, dict)
                   and row.get("name") == asset] if isinstance(assets, list) else []
        if len(matches) != 1 or type(matches[0]) is not int or matches[0] <= 0:
            raise ProjectToolsError(f"Cannot identify the GitHub release asset for project tool {tool.name!r}.")
        name = f"project_tools_asset_{source.sha256}.bin"
        destination = directory / name
        if name not in files:
            try:
                _download_https(
                    f"https://api.github.com/repos/{repository}/releases/assets/{matches[0]}",
                    destination, digest=source.sha256,
                    initial_headers={"Authorization": f"Bearer {token}",
                                     "Accept": "application/octet-stream",
                                     "User-Agent": "mimir-cultivate-setup",
                                     "X-GitHub-Api-Version": "2022-11-28"},
                )
            except InstallerError as exc:
                reason = "SHA256 mismatch" if str(exc) == "download digest" else "download failed"
                raise ProjectToolsError(f"GitHub release asset for project tool {tool.name!r}: {reason}.") from None
            files[name] = destination
        offline.add(tool.name)
    return files, frozenset(offline)


def _branch(value: object) -> str:
    if (not isinstance(value, str) or not value or len(value.encode("utf-8")) > 255
            or value in {"HEAD", "@"} or re.fullmatch(r"[0-9a-fA-F]{7,64}", value)
            or value.startswith(("refs/", "pull/", "pulls/", "pr/", "/", "-"))
            or value.endswith(("/", ".")) or "//" in value or ".." in value
            or "@{" in value or _controls(value)
            or any(char in value for char in " ~^:?*[\\")
            or any(part.startswith(".") or part.endswith(".lock") for part in value.split("/"))):
        raise ProjectToolsError("Repository branch must be a branch name, not a ref or commit.")
    return value


def resolve_repository_snapshot(repository: str, requested_branch: str | None,
                                saved_branch: str | None, token: str | None, *,
                                request: Request) -> RepositorySnapshot:
    """Resolve a branch once, then acquire only commit-addressed repository objects."""
    if not isinstance(repository, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*", repository
    ) or any(part in {".", ".."} for part in repository.split("/")):
        raise ProjectToolsError("Expected a GitHub owner/repository identity.")
    selected = requested_branch
    if selected is None:
        selected = os.environ.get("MIMIR_CULTIVATE_BRANCH")
    if selected is None:
        selected = saved_branch
    if selected is None:
        selected = _remote(request, repository, "", token, "repository default branch").get("default_branch")
    branch = _branch(selected)
    ref = _remote(request, repository, "/git/ref/heads/" + quote(branch, safe=""),
                  token, "branch reference")
    obj = ref.get("object")
    if (ref.get("ref") != "refs/heads/" + branch or not isinstance(obj, dict)
            or obj.get("type") != "commit" or not isinstance(obj.get("sha"), str)
            or not _SHA.fullmatch(obj["sha"])):
        raise ProjectToolsError("GitHub branch reference is not the requested commit reference.")
    sha = obj["sha"]
    commit = _remote(request, repository, "/git/commits/" + sha, token, "repository commit")
    tree = commit.get("tree")
    if (commit.get("sha") != sha or not isinstance(tree, dict)
            or not isinstance(tree.get("sha"), str) or not _SHA.fullmatch(tree["sha"])):
        raise ProjectToolsError("GitHub commit identity or tree identity is invalid.")
    tree_sha = tree["sha"]
    listing = _remote(request, repository, "/git/trees/" + tree_sha + "?recursive=1",
                      token, "repository tree")
    if (listing.get("sha") != tree_sha or listing.get("truncated") is not False
            or not isinstance(listing.get("tree"), list)):
        raise ProjectToolsError("GitHub repository tree is incomplete or has an invalid identity.")
    entries = []
    seen: set[str] = set()
    for row in listing["tree"]:
        if not isinstance(row, dict):
            raise ProjectToolsError("GitHub repository tree contains invalid entries.")
        path, mode, kind, entry_sha = (row.get(key) for key in ("path", "mode", "type", "sha"))
        if (not isinstance(path, str) or not path or path in seen or _controls(path)
                or "\\" in path or any(part in {"", ".", ".."} for part in path.split("/"))
                or not isinstance(entry_sha, str) or not _SHA.fullmatch(entry_sha)
                or (mode, kind) not in {
                    ("040000", "tree"), ("100644", "blob"), ("100755", "blob"),
                    ("120000", "blob"), ("160000", "commit"),
                }):
            raise ProjectToolsError("GitHub repository tree contains invalid or duplicate paths.")
        size = row.get("size")
        if kind == "blob" and (type(size) is not int or size < 0):
            raise ProjectToolsError("GitHub repository tree contains invalid blob sizes.")
        entries.append(RepositoryTreeEntry(path, kind, mode, entry_sha, size))
        seen.add(path)
    by_path = {entry.path: entry for entry in entries}
    for entry in entries:
        parts = entry.path.split("/")
        for depth in range(1, len(parts)):
            parent = by_path.get("/".join(parts[:depth]))
            if parent is None or parent.type != "tree":
                raise ProjectToolsError("GitHub repository tree contains a missing or non-directory parent.")
    parent = by_path.get(".mimir")
    declaration = by_path.get(DECLARATION_PATH)
    if parent is not None and parent.type != "tree":
        raise ProjectToolsError(f"{DECLARATION_PATH}: parent must be a directory.")
    if declaration is not None and (
        declaration.type != "blob" or declaration.mode not in {"100644", "100755"}
        or declaration.size is None or declaration.size > MAX_DECLARATION_BYTES
    ):
        raise ProjectToolsError(f"{DECLARATION_PATH}: expected a regular blob no larger than 65536 bytes.")
    return RepositorySnapshot(repository, branch, sha, tree_sha, tuple(entries))


def read_project_tools(snapshot: RepositorySnapshot, token: str | None, *,
                       request: Request) -> bytes | None:
    """Read the listed blob, proving byte identity rather than following a branch."""
    entry = next((row for row in snapshot.tree if row.path == DECLARATION_PATH), None)
    if entry is None:
        return None
    if (entry.type != "blob" or entry.mode not in {"100644", "100755"}
            or type(entry.size) is not int or not 0 <= entry.size <= MAX_DECLARATION_BYTES):
        raise ProjectToolsError(f"{DECLARATION_PATH}: invalid declaration metadata.")
    blob = _remote(request, snapshot.repository, "/git/blobs/" + entry.sha,
                   token, "project tools blob")
    if (blob.get("sha") != entry.sha or blob.get("encoding") != "base64"
            or type(blob.get("size")) is not int or blob["size"] != entry.size
            or not isinstance(blob.get("content"), str)
            or len(blob["content"]) > MAX_DECLARATION_BYTES * 2):
        raise ProjectToolsError(f"{DECLARATION_PATH}: invalid GitHub blob identity or size.")
    try:
        # GitHub wraps base64 with LF; no other ignored characters are accepted.
        content = base64.b64decode(blob["content"].replace("\n", ""), validate=True)
        if len(content) != entry.size:
            raise ValueError
        actual = hashlib.sha1(b"blob " + str(len(content)).encode("ascii") + b"\0" + content).hexdigest()
        if actual != entry.sha:
            raise ValueError
        content.decode("utf-8")
    except (ValueError, UnicodeError):
        raise ProjectToolsError(f"{DECLARATION_PATH}: blob bytes do not match the frozen UTF-8 object.") from None
    return content


@contextmanager
def _directory_fd(path: Path):
    """Open each path component without following links, including ancestors."""
    path = Path(os.path.abspath(path))
    flags = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:]:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _read_operator_file(directory: int, name: str, limit: int, *,
                        private: bool = False) -> bytes:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        mode = stat.S_IMODE(info.st_mode)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or mode & 0o7022 or (private and mode != 0o600)
                or info.st_size > limit):
            raise ProjectToolsError("Expected an operator-owned bounded regular file with safe permissions.")
        content = stream.read(limit + 1)
        if len(content) > limit:
            raise ProjectToolsError("Operator file exceeds the size limit.")
        return content


def read_project_tools_token(path: Path | None) -> str | None:
    """Read only the explicit private credential or the designated environment value."""
    try:
        if path is None:
            token = os.environ.get("MIMIR_CULTIVATE_GITHUB_TOKEN")
        else:
            with _directory_fd(path.parent) as directory:
                token = _read_operator_file(directory, path.name, 4096, private=True).decode("utf-8")
        if token is None:
            return None
        token = token.strip()
        if not token or len(token.encode("utf-8")) > 4096 or _controls(token) or any(
            char.isspace() for char in token
        ):
            raise ValueError
        return token
    except (OSError, ValueError, UnicodeError):
        raise ProjectToolsError("Cannot read GitHub credential; use an operator-owned nonsymlink 0600 token file.") from None


def _unique_record(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate record key")
        result[key] = value
    return result


def _deployment_record(deployment: Path) -> tuple[str, str, dict | None]:
    if not deployment.is_absolute() or ".." in deployment.parts:
        raise ValueError
    with _directory_fd(deployment) as directory:
        info = os.fstat(directory)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o7022:
            raise ValueError
        content = _read_operator_file(directory, "manifest.json", 1024 * 1024)
    record = json.loads(content, object_pairs_hook=_unique_record)
    if not isinstance(record, dict):
        raise ValueError
    repository, branch = record.get("slug"), record.get("branch")
    if (not isinstance(repository, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*", repository
    ) or any(part in {".", ".."} for part in repository.split("/"))):
        raise ValueError
    branch = _branch(branch)
    if "project_tools" not in record:
        return repository, branch, None
    tools = record["project_tools"]
    if (not isinstance(tools, dict) or set(tools) != {
        "version", "path", "repository", "branch", "commit", "sha256", "tools",
    } or type(tools["version"]) is not int or tools["version"] != 1
            or tools["path"] != DECLARATION_PATH
            or tools["repository"] != repository or tools["branch"] != branch
            or not isinstance(tools["commit"], str) or not _SHA.fullmatch(tools["commit"])
            or (tools["sha256"] is not None and (
                not isinstance(tools["sha256"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", tools["sha256"])))
            or not isinstance(tools["tools"], list)
            or (tools["sha256"] is None and tools["tools"])):
        raise ValueError
    # Validate the normalized record using the declaration schema, not as an
    # installation authority. Derived fields must agree with the typed entries.
    rows = []
    for tool in tools["tools"]:
        if not isinstance(tool, dict):
            raise ValueError
        rows.append({key: value for key, value in tool.items() if key not in {
            "commands", "version_prefix", "component", "toolchain_version", "interpreter",
        }})
    parsed = _parse_tools(
        {"version": 1, "tool": rows}, toolchain=record.get("toolchain", ""),
        toolchain_version=record.get("toolchain_version", ""), uv_version="0.11.0",
    )
    if [tool_to_payload(tool) for tool in parsed] != tools["tools"]:
        raise ValueError
    return repository, branch, tools


def describe_project_tools_drift(deployment: Path, *, token: str | None,
                                 request: Request) -> dict[str, object]:
    """Compare recorded content with fresh trusted bytes; never build or write."""
    result: dict[str, object] = {
        "state": "invalid-record", "repository": "unknown", "branch": "unknown",
        "old_commit": "unknown", "new_commit": "unknown",
        "old_sha256": "unknown", "new_sha256": "unknown",
    }
    try:
        repository, branch, recorded = _deployment_record(deployment)
    except (OSError, ValueError, TypeError, RecursionError):
        return {**result, "error": "Cannot read a consistent trusted deployment manifest.json."}
    result.update(repository=repository, branch=branch,
                  old_commit=recorded["commit"] if recorded else "unrecorded",
                  old_sha256=recorded["sha256"] if recorded else "unrecorded")
    try:
        snapshot = resolve_repository_snapshot(repository, branch, None, token, request=request)
        result["new_commit"] = snapshot.commit
        content = read_project_tools(snapshot, token, request=request)
    except ProjectToolsError:
        return {**result, "state": "unavailable",
                "error": "Cannot read trusted project tools from GitHub; check repository, branch and access."}
    current = None if content is None else hashlib.sha256(content).hexdigest()
    result["new_sha256"] = current
    if recorded is None:
        state = "unrecorded"
    elif recorded["sha256"] == current:
        state = "unchanged"
    elif recorded["sha256"] is None:
        state = "added"
    elif current is None:
        state = "removed"
    else:
        state = "changed"
    return {**result, "state": state}
