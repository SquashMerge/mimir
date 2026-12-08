"""Declaration and Git object fixtures; no network, checkout, or installer inputs."""

from __future__ import annotations

import base64
import hashlib
import json
import shlex
import subprocess
import sys
from copy import deepcopy
from dataclasses import FrozenInstanceError
from importlib import resources

import pytest

from mimir_cultivate import project_tools as module


HASH = "a" * 64
SRI = "sha512-" + base64.b64encode(b"a" * 64).decode()
NPM = {"kind": "npm", "package": "@scope/example", "version": "1.2.3", "integrity": SRI}
UV = {"kind": "uv-tool", "package": "Example_Python", "version": "1.2.3",
      "hashes": ["sha256:" + HASH],
      "dependency": [{"package": "Some.Dependency", "version": "2.0rc1",
                      "hashes": ["sha256:" + HASH]}]}
ARCHIVE = {"kind": "archive", "name": "example-native", "url": "https://example.org/tool.tgz",
           "sha256": HASH, "bin": "bin/example"}
RUST = {"kind": "rustup-component", "name": "clippy"}
TRELLIS = {
    "kind": "npm", "package": "@sourcegraph/scip-typescript",
    "version": "0.4.0", "integrity": SRI, "bin": "scip-typescript",
}


def declaration(*rows, version=1):
    lines = ["version = " + json.dumps(version)]
    for row in rows:
        lines.append("[[tool]]")
        lines.extend(key + " = " + json.dumps(value) for key, value in row.items()
                     if key not in {"dependency", "targets"})
        for target, source in row.get("targets", {}).items():
            lines.append(f"[tool.targets.{target}]")
            lines.extend(key + " = " + json.dumps(value) for key, value in source.items())
        deps = row.get("dependency", [])
        if not isinstance(deps, list) or not all(isinstance(dep, dict) for dep in deps):
            lines.append("dependency = " + json.dumps(deps))
            continue
        for dep in deps:
            lines.append("[[tool.dependency]]")
            lines.extend(key + " = " + json.dumps(value) for key, value in dep.items())
    return ("\n".join(lines) + "\n").encode()


def parse(content, **kwargs):
    return module.parse_project_tools(
        content, toolchain=kwargs.get("toolchain", "rust"),
        toolchain_version=kwargs.get("toolchain_version", "1.88.0"),
        uv_version=kwargs.get("uv_version", "0.11.0"),
    )


@pytest.mark.parametrize("name", [
    "LD_TOOL_BIN", "DYLD_TOOL_BIN", "MIMIR_TOOL_BIN", "GIT_TOOL_BIN", "SSH_TOOL_BIN",
    "GH_TOOL_BIN", "GITHUB_TOOL_BIN", "PYTHONTOOL_BIN", "NODE_TOOL_BIN", "NPM_TOOL_BIN",
    "CARGO_TOOL_BIN", "RUSTTOOL_BIN", "test_BIN", "TEST", "TOOL-BIN", "A" * 65 + "_BIN",
    "/usr/local/bin/example-native",
])
def test_project_tool_export_rejects_invalid_names(name):
    with pytest.raises(module.ProjectToolsError, match=r"tool\[0\]\.env"):
        parse(declaration({**ARCHIVE, "env": name}))


def test_project_tool_export_names_are_unique():
    with pytest.raises(module.ProjectToolsError, match="duplicate exported environment name"):
        parse(declaration({**ARCHIVE, "env": "EXAMPLE_BIN"}, {**NPM, "env": "EXAMPLE_BIN"}))


@pytest.mark.parametrize("name,path", [
    ("DRIVER_BIN", "/tmp/driver"),
    ("DRIVER_BIN", "driver"),
    ("DRIVER_BIN", "/usr/local/bin/../driver"),
    ("SSH_DRIVER_BIN", "/usr/local/bin/driver"),
])
def test_project_tool_export_rejects_invalid_image_record(tmp_path, monkeypatch, name, path):
    image_file = tmp_path / "installed-env.json"
    image_file.write_text(json.dumps({"repository": "org/repo", "env": {name: path}}))
    monkeypatch.setattr(module, "PROJECT_TOOL_ENV_FILE", image_file)
    with pytest.raises(module.ProjectToolsError, match="Invalid project tool environment record"):
        module.read_project_tool_env("org/repo")


@pytest.mark.parametrize("field", ["url", "sha256"])
def test_project_tool_archive_sources_are_mutually_exclusive(field):
    row = {key: value for key, value in ARCHIVE.items() if key not in {"url", "sha256"}}
    with pytest.raises(module.ProjectToolsError, match="cannot combine targets"):
        parse(declaration({
            **row, field: ARCHIVE[field],
            "targets": {"x86_64-unknown-linux-gnu": {"url": ARCHIVE["url"], "sha256": HASH}},
        }))


@pytest.mark.parametrize("rows", [(NPM,), (UV,), (RUST,), (ARCHIVE,), (NPM, UV, RUST, ARCHIVE)])
def test_render_project_tools_layer(github, rows):
    _, _, _, snapshot, _ = github
    content = declaration(*rows)
    resolved = module.resolve_project_tools(
        snapshot(), content, toolchain="rust", toolchain_version="1.88.0", uv_version="0.11.0",
    )
    layer = module.render_project_tools_layer(resolved)
    label = layer.splitlines()[0]
    assert json.loads(label.split("=", 1)[1]) == hashlib.sha256(content).hexdigest()
    context = module.project_tools_context(resolved)
    command = install_command(layer)
    assert command[:4] == ["/usr/local/bin/python", "-I", "-S", "-c"]
    assert "'install'" in command[4]
    assert json.loads(base64.b64decode(context[module.PROJECT_TOOLS_PAYLOAD])) == resolved.to_payload()
    source = resources.files("mimir_cultivate").joinpath("project_tools_installer.py").read_bytes()
    assert context[module.PROJECT_TOOLS_INSTALLER].encode("utf-8") == source
    assert f"echo '{hashlib.sha256(source).hexdigest()}  {command[-2]}' | sha256sum -c -" in layer
    assert "RUN install -d -o root -g root -m 0700 /root/.mimir-project-tools\n" in layer
    for name in context:
        assert (f"COPY --chown=root:root --chmod=0644 {name} "
                f"/root/.mimir-project-tools/{name}\n") in layer
    assert layer.endswith(" && rm -rf /root/.mimir-project-tools\n")
    assert "import mimir" not in command[4]
    assert module.render_project_tools_layer(module.resolve_project_tools(
        snapshot(), None, toolchain="rust", toolchain_version="1.88.0", uv_version="0.11.0",
    )) == ""
    empty = module.render_project_tools_layer(module.resolve_project_tools(
        snapshot(), b"version=1\n", toolchain="rust", toolchain_version="1.88.0", uv_version="0.11.0",
    ))
    assert empty.count("\n") == 1
    assert empty.startswith("LABEL ")
    changed = module.resolve_project_tools(
        snapshot(), content + b"# comment\n", toolchain="rust",
        toolchain_version="1.88.0", uv_version="0.11.0",
    )
    assert module.render_project_tools_layer(changed) != layer


def install_command(layer):
    script = next(line.removeprefix("RUN ") for line in layer.splitlines()
                  if line.startswith("RUN ") and "/usr/local/bin/python -I -S -c " in line)
    return shlex.split(next(part for part in script.split(" && ")
                           if part.startswith("/usr/local/bin/python ")))


def test_embedded_program_runs_without_installed_package(tmp_path):
    command = module._project_tools_command("probe", {"tools": [], "environment": {}})
    result = subprocess.run(
        [sys.executable, *command[1:]], cwd=tmp_path, env={},
        capture_output=True, text=True, check=True,
    )
    assert json.loads(result.stdout) == {"ok": True}


def test_file_program_runs_without_installed_package(tmp_path):
    snapshot = module.RepositorySnapshot("owner/repo", "main", "a" * 40, "b" * 40, ())
    resolved = module.resolve_project_tools(
        snapshot, declaration(NPM), toolchain="node",
        toolchain_version="22.16.0", uv_version="0.11.0",
    )
    context = module.project_tools_context(resolved)
    installer = tmp_path / module.PROJECT_TOOLS_INSTALLER
    installer.write_text(context[module.PROJECT_TOOLS_INSTALLER])
    payload = tmp_path / module.PROJECT_TOOLS_PAYLOAD
    # Run the actual wheel program through the rendered bootstrap, without
    # installing anything or importing the operator's package.
    payload.write_bytes(base64.b64encode(b'{"tools":[]}'))
    command = install_command(module.render_project_tools_layer(resolved))
    result = subprocess.run(
        [sys.executable, *command[1:-2], str(installer), str(payload)],
        cwd=tmp_path, env={}, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.fixture(params=["\U00010000" * 64, '"' * 256, "\\" * 256],
                ids=["unicode", "quotes", "backslashes"])
def bounded_project_tools_declaration(request):
    argument = request.param
    args = "[" + ",".join("'" + argument + "'" for _ in range(16)) + "]"
    lines = ["version=1"]
    for index in range(14):
        lines.extend([
            "[[tool]]", 'kind="archive"', f'name="tool-{index}"',
            'url="https://example.org/tool"', 'sha256="' + HASH + '"', 'bin="."',
            "version_args=" + args,
        ])
    content = ("\n".join(lines) + "\n").encode("utf-8")
    content += b"#" + b"x" * (60382 - len(content) - 2) + b"\n"
    assert len(content) == 60382
    return content, argument


def assert_payload_roundtrip(command, payload, tmp_path):
    """Cross a real exec boundary without invoking installation or Docker."""
    encoded = "".join(command[6:])
    decoded = base64.b64decode(encoded, validate=True)
    assert json.loads(decoded) == payload
    assert all(len(part.encode("utf-8")) < 131072 for part in command)
    witness = (
        "import base64,hashlib,json,sys; "
        "raw=base64.b64decode(''.join(sys.argv[3:]),validate=True); "
        "json.loads(raw); print(hashlib.sha256(raw).hexdigest())"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-c", witness, *command[4:]],
        cwd=tmp_path, env={}, capture_output=True, text=True, check=True,
    )
    assert result.stdout.strip() == hashlib.sha256(decoded).hexdigest()


def test_bounded_declaration_install_transport(bounded_project_tools_declaration, tmp_path):
    content, argument = bounded_project_tools_declaration
    snapshot = module.RepositorySnapshot("owner/repo", "main", "a" * 40, "b" * 40, ())
    resolved = module.resolve_project_tools(
        snapshot, content, toolchain="node", toolchain_version="22.16.0", uv_version="0.11.0",
    )
    assert len(resolved.tools) == 14
    assert all(tool.version_args == (argument,) * 16 for tool in resolved.tools)
    layer = module.render_project_tools_layer(resolved)
    label = layer.splitlines()[0]
    assert json.loads(label.split("=", 1)[1]) == hashlib.sha256(content).hexdigest()
    assert_context_payload_roundtrip(resolved, tmp_path)
    # The real embedded program also reassembles multiple chunks. Empty checks
    # keep this launch inert; the complete declaration remains in the payload.
    check = module._project_tools_command("probe", {
        "tools": [], "environment": {}, "declaration": resolved.to_payload(),
    })
    result = subprocess.run(
        [sys.executable, *check[1:]], cwd=tmp_path, env={},
        capture_output=True, text=True, check=True,
    )
    assert json.loads(result.stdout) == {"ok": True}


def assert_context_payload_roundtrip(resolved, tmp_path):
    """Execute the rendered bootstrap with an inert installer and real payload."""
    context = module.project_tools_context(resolved)
    installer = tmp_path / module.PROJECT_TOOLS_INSTALLER
    installer.write_text(
        "import base64,hashlib,json,pathlib\n"
        "def main(args, *, asset_directory):\n"
        "    assert args[0] == 'install'\n"
        "    assert asset_directory == pathlib.Path(__file__).parent\n"
        "    raw = base64.b64decode(args[1], validate=True)\n"
        "    json.loads(raw)\n"
        "    print(hashlib.sha256(raw).hexdigest())\n"
        "    return 0\n"
    )
    payload = tmp_path / module.PROJECT_TOOLS_PAYLOAD
    payload.write_text(context[module.PROJECT_TOOLS_PAYLOAD])
    command = install_command(module.render_project_tools_layer(resolved))
    result = subprocess.run(
        [sys.executable, *command[1:-2], str(installer), str(payload)],
        cwd=tmp_path, env={}, capture_output=True, text=True, check=True,
    )
    decoded = base64.b64decode(payload.read_bytes(), validate=True)
    assert json.loads(decoded) == resolved.to_payload()
    assert result.stdout.strip() == hashlib.sha256(decoded).hexdigest()


@pytest.fixture(params=["\U00010000" * 64, '"' * 256, "\\" * 256],
                ids=["unicode", "quotes", "backslashes"])
def maximal_project_tools_declaration(request):
    # Maximal table count and byte budget, including JSON-escaping expansion.
    args = "[" + ",".join("'" + request.param + "'" for _ in range(7)) + "]"
    rows = [
        f'[[tool]]\nkind="archive"\nname="tool-{index}"\n'
        f'url="https://example.org/tool"\nsha256="{HASH}"\nbin="."\nversion_args={args}\n'
        for index in range(32)
    ]
    content = ("version=1\n" + "".join(rows)).encode("utf-8")
    # Use the remaining budget for normalized payload, not a discarded comment.
    content = content.replace(
        b"https://example.org/tool",
        b"https://example.org/tool" + b"x" * (module.MAX_DECLARATION_BYTES - len(content)), 1,
    )
    assert len(content) == module.MAX_DECLARATION_BYTES
    return content


def assert_dockerfile_line_limit(resolved):
    from mimir_cultivate import setup

    for text in [
        module.render_project_tools_layer(resolved),
        setup.render_layer(resolved.toolchain, resolved.toolchain_version, "root:fixed",
                           uv_version=resolved.uv_version, project_tools=resolved),
    ]:
        assert all(len(line) <= 65535 for line in text.encode("utf-8").splitlines())


@pytest.mark.parametrize("kind,version", [
    ("node", "22.16.0"), ("rust", "1.88.0"), ("python", "3.11.11"),
])
def test_maximal_declaration_dockerfile_line_limit(
    maximal_project_tools_declaration, tmp_path, kind, version,
):
    snapshot = module.RepositorySnapshot("owner/repo", "main", "a" * 40, "b" * 40, ())
    resolved = module.resolve_project_tools(
        snapshot, maximal_project_tools_declaration, toolchain=kind,
        toolchain_version=version, uv_version="0.11.0",
    )
    assert len(resolved.tools) == 32
    assert_dockerfile_line_limit(resolved)
    assert_context_payload_roundtrip(resolved, tmp_path)


def test_trellis_declaration_dockerfile_line_limit():
    snapshot = module.RepositorySnapshot("squashmerge/trellis", "main", "a" * 40, "b" * 40, ())
    resolved = module.resolve_project_tools(
        snapshot, declaration(TRELLIS), toolchain="node",
        toolchain_version="22.16.0", uv_version="0.11.0",
    )
    assert len(resolved.tools) == 1
    assert_dockerfile_line_limit(resolved)


@pytest.mark.parametrize("tamper", [None, module.PROJECT_TOOLS_INSTALLER, module.PROJECT_TOOLS_PAYLOAD])
def test_context_checksum_executes_before_installer(tmp_path, tamper):
    snapshot = module.RepositorySnapshot("owner/repo", "main", "a" * 40, "b" * 40, ())
    resolved = module.resolve_project_tools(
        snapshot, declaration(NPM), toolchain="node",
        toolchain_version="22.16.0", uv_version="0.11.0",
    )
    layer = module.render_project_tools_layer(resolved)
    # Relocate only fixed container paths. The rendered checksum pipeline and
    # && ordering execute unchanged with the real shell and sha256sum.
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    for name, text in module.project_tools_context(resolved).items():
        (private / name).write_text(text)
    if tamper:
        with (private / tamper).open("a") as stream:
            stream.write("# tampered\n")
    witness = tmp_path / "executed"
    python = tmp_path / "python"
    python.write_text("#!/bin/sh\n: > " + shlex.quote(str(witness)) + "\n")
    python.chmod(0o755)
    script = layer.splitlines()[-1].removeprefix("RUN ")
    script = script.replace("/root/.mimir-project-tools", shlex.quote(str(private)))
    script = script.replace("/usr/local/bin/python", shlex.quote(str(python)))
    result = subprocess.run(
        ["/bin/sh", "-c", script], capture_output=True, text=True,
        env={"PATH": "/usr/bin:/bin"}, check=False,
    )
    if tamper:
        assert result.returncode != 0
        assert "FAILED" in result.stdout
        assert not witness.exists()
        assert private.exists()
    else:
        assert result.returncode == 0, result.stderr
        assert witness.exists()
        assert not private.exists()


def test_drift_absent_record_added(tmp_path, github):
    responses, calls, request, snapshot, content = github
    resolved = snapshot()
    record = module.resolve_project_tools(
        resolved, None, toolchain="rust", toolchain_version="1.88.0", uv_version="0.11.0",
    ).to_record()
    (tmp_path / "manifest.json").write_text(json.dumps({
        "slug": "owner/repo", "branch": "release/tools", "project_tools": record,
    }))
    (tmp_path / "manifest.json").chmod(0o600)

    result = module.describe_project_tools_drift(tmp_path, token="fixture-token", request=request)
    assert result["state"] == "added"
    assert result["old_sha256"] is None
    assert result["new_sha256"] == hashlib.sha256(declaration(NPM)).hexdigest()


@pytest.mark.parametrize("change", [
    None, "version", "path", "repository", "branch", "commit", "sha256", "tools",
    "null-with-tools", "missing-field", "extra-field", "commands", "version-prefix",
    "interpreter", "component", "rust-version", "missing-hash", "unknown-kind",
    "duplicate-name", "duplicate-command", "version-args", "unsafe-url", "outer-kind",
])
def test_drift_normalized_record_validation(tmp_path, github, change):
    responses, calls, request, snapshot, content = github
    resolved = snapshot()
    normalized = module.resolve_project_tools(
        resolved, declaration(NPM, UV, ARCHIVE, RUST), toolchain="rust",
        toolchain_version="1.88.0", uv_version="0.11.0",
    ).to_record()
    record = {"slug": "owner/repo", "branch": "release/tools",
              "toolchain": "rust", "toolchain_version": "1.88.0",
              "project_tools": normalized}
    if change in {"version", "path", "repository", "branch", "commit", "sha256", "tools"}:
        normalized[change] = {
            "version": True, "path": "other", "repository": "other/repo",
            "branch": "other", "commit": "unknown", "sha256": False, "tools": {},
        }[change]
    elif change == "null-with-tools":
        normalized["sha256"] = None
    elif change == "missing-field":
        del normalized["sha256"]
    elif change == "extra-field":
        normalized["extra"] = True
    elif change == "commands":
        normalized["tools"][0]["commands"] = ["other"]
    elif change == "version-prefix":
        normalized["tools"][0]["version_prefix"] = ["other"]
    elif change == "interpreter":
        normalized["tools"][1]["interpreter"] = "/tmp/python"
    elif change == "component":
        normalized["tools"][3]["component"] = "other"
    elif change == "rust-version":
        normalized["tools"][3]["toolchain_version"] = "1.89.0"
    elif change == "missing-hash":
        del normalized["tools"][1]["dependency"][0]["hashes"]
    elif change == "unknown-kind":
        normalized["tools"][0]["kind"] = "shell"
    elif change == "duplicate-name":
        normalized["tools"][1]["name"] = normalized["tools"][0]["name"]
    elif change == "duplicate-command":
        normalized["tools"][1]["bin"] = normalized["tools"][0]["bin"]
    elif change == "version-args":
        normalized["tools"][0]["version_args"] = ["\nsecret"]
    elif change == "unsafe-url":
        normalized["tools"][2]["url"] = "https://secret@example.org"
    elif change == "outer-kind":
        record["toolchain"] = "node"
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(record))
    path.chmod(0o600)
    calls.clear()
    result = module.describe_project_tools_drift(tmp_path, token="fixture-token", request=request)
    assert result["state"] == ("changed" if change is None else "invalid-record")
    if change is not None:
        assert not calls


def test_drift_is_content_comparison_not_current_install_validation(tmp_path, github):
    responses, calls, request, snapshot, content = github
    resolved = snapshot()
    normalized = module.resolve_project_tools(
        resolved, None, toolchain="rust", toolchain_version="1.88.0", uv_version="0.11.0",
    ).to_record()
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({
        "slug": "owner/repo", "branch": "release/tools", "project_tools": normalized,
    }))
    path.chmod(0o600)
    invalid_toml = b"not a valid install declaration\n"
    blob = hashlib.sha1(b"blob " + str(len(invalid_toml)).encode() + b"\0" + invalid_toml).hexdigest()
    entry = responses["/git/trees/" + "d" * 40 + "?recursive=1"]["tree"][1]
    entry.update(sha=blob, size=len(invalid_toml))
    responses["/git/blobs/" + blob] = {
        "sha": blob, "size": len(invalid_toml), "encoding": "base64",
        "content": base64.b64encode(invalid_toml).decode(),
    }
    result = module.describe_project_tools_drift(tmp_path, token="fixture-token", request=request)
    assert result["state"] == "added"
    assert result["new_sha256"] == hashlib.sha256(invalid_toml).hexdigest()


@pytest.mark.parametrize("kind", ["npm", "archive", "uv-main", "uv-dependency"])
def test_missing_hash_refused(kind):
    row = deepcopy({"npm": NPM, "archive": ARCHIVE, "uv-main": UV, "uv-dependency": UV}[kind])
    if kind == "uv-dependency":
        del row["dependency"][0]["hashes"]
        location = r"tool\[0\]\.dependency\[0\]\.hashes"
    else:
        field = {"npm": "integrity", "archive": "sha256", "uv-main": "hashes"}[kind]
        del row[field]
        location = rf"tool\[0\]\.{field}"
    with pytest.raises(module.ProjectToolsError, match=location):
        parse(declaration(row))


@pytest.mark.parametrize("integrity", [
    pytest.param(SRI.replace("sha512-", "sha256-", 1), id="wrong-algorithm"),
    pytest.param("sha512-!not-base64!", id="invalid-base64"),
    pytest.param("sha512-" + base64.b64encode(b"a" * 32).decode(), id="short-digest"),
    pytest.param("sha512-" + base64.b64encode(b"a" * 65).decode(), id="long-digest"),
    pytest.param(SRI + "=", id="extra-padding"),
    pytest.param(SRI[:20] + "=" + SRI[20:], id="middle-padding"),
    # Nonzero pad bits decode successfully, to the same 64 bytes as SRI.
    # This must reach the canonical re-encoding check, not fail in b64decode.
    pytest.param(SRI[:-3] + "R==", id="noncanonical-pad-bits"),
    pytest.param(SRI.removeprefix("sha512-"), id="missing-algorithm"),
])
def test_npm_integrity_refusals(integrity):
    with pytest.raises(
        module.ProjectToolsError,
        match=r"^\.mimir/tools\.toml: tool\[0\]\.integrity: required single canonical sha512 SRI$",
    ):
        parse(declaration({**NPM, "integrity": integrity}))


def test_npm_integrity_canonical_acceptance():
    tools = parse(declaration(NPM))
    assert len(tools) == 1
    assert isinstance(tools[0], module.NpmTool)
    assert tools[0].integrity == SRI
    assert base64.b64decode(SRI.removeprefix("sha512-"), validate=True) == b"a" * 64
    noncanonical = SRI[:-3] + "R=="
    assert noncanonical != SRI
    assert base64.b64decode(noncanonical.removeprefix("sha512-"), validate=True) == b"a" * 64


@pytest.fixture
def github(monkeypatch):
    monkeypatch.delenv("MIMIR_CULTIVATE_BRANCH", raising=False)
    content = declaration(NPM)
    sha = hashlib.sha1(b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest()
    commit, tree = "c" * 40, "d" * 40
    responses = {
        "": {"default_branch": "release/tools"},
        "/git/ref/heads/release%2Ftools": {
            "ref": "refs/heads/release/tools", "object": {"type": "commit", "sha": commit}},
        "/git/commits/" + commit: {"sha": commit, "tree": {"sha": tree}},
        "/git/trees/" + tree + "?recursive=1": {
            "sha": tree, "truncated": False, "tree": [
                {"path": ".mimir", "mode": "040000", "type": "tree", "sha": "e" * 40},
                {"path": module.DECLARATION_PATH, "mode": "100644", "type": "blob",
                 "sha": sha, "size": len(content)},
            ]},
        "/git/blobs/" + sha: {"sha": sha, "size": len(content), "encoding": "base64",
                              "content": base64.b64encode(content).decode()},
    }
    calls = []

    def request(url, token):
        assert token == "fixture-token"
        prefix = "https://api.github.com/repos/owner/repo"
        assert url.startswith(prefix)
        route = url[len(prefix):]
        calls.append(route)
        assert route in responses, route
        response = responses[route]
        return response if isinstance(response, tuple) else (200, deepcopy(response))

    def snapshot(requested=None, saved=None):
        return module.resolve_repository_snapshot(
            "owner/repo", requested, saved, "fixture-token", request=request)

    return responses, calls, request, snapshot, content


def test_default_explicit_and_saved_branch(github, monkeypatch):
    responses, calls, request, snapshot, content = github
    default = snapshot()
    assert calls[0] == ""
    assert (default.repository, default.branch, default.commit, default.tree_sha) == (
        "owner/repo", "release/tools", "c" * 40, "d" * 40)
    assert isinstance(default.tree, tuple)
    with pytest.raises(FrozenInstanceError):
        default.branch = "other"
    with pytest.raises(FrozenInstanceError):
        default.tree[0].path = "other"

    for requested, saved, env, chosen in [
        ("explicit", "saved", "environment", "explicit"),
        (None, "saved", "environment", "environment"),
        (None, "saved", None, "saved"),
    ]:
        if env is None:
            monkeypatch.delenv("MIMIR_CULTIVATE_BRANCH", raising=False)
        else:
            monkeypatch.setenv("MIMIR_CULTIVATE_BRANCH", env)
        responses["/git/ref/heads/" + chosen] = {
            "ref": "refs/heads/" + chosen,
            "object": {"type": "commit", "sha": "c" * 40},
        }
        calls.clear()
        assert snapshot(requested, saved).branch == chosen
        assert calls[0] == "/git/ref/heads/" + chosen
        assert "" not in calls
    assert module.read_project_tools(default, "fixture-token", request=request) == content


@pytest.mark.parametrize("branch", [
    "", "HEAD", "@", "refs/heads/main", "refs/pull/1/head", "pull/1/head", "pulls/1",
    "pr/123", "a" * 40, "abcdef0", "/main", "main/", "main.", "main..x", "a//b",
    ".hidden", "a/.hidden", "a.lock", "a/b.lock", "a@{b", "-main", "bad name",
    "bad\nname", "bad~name", "bad^name", "bad:name", "bad?name", "bad*name",
    "bad[name", "bad\\name", "a" * 256,
])
def test_branch_ref_refusals(github, branch):
    _, calls, _, snapshot, _ = github
    with pytest.raises(module.ProjectToolsError, match="branch"):
        snapshot(branch)
    assert calls == []


@pytest.mark.parametrize("route,field,value", [
    ("/git/ref/heads/release%2Ftools", "ref", "refs/heads/wrong"),
    ("/git/ref/heads/release%2Ftools", "object", {"type": "tag", "sha": "c" * 40}),
    ("/git/ref/heads/release%2Ftools", "object", {"type": "commit", "sha": "main"}),
    ("/git/ref/heads/release%2Ftools", "object", None),
    ("/git/commits/" + "c" * 40, "sha", "b" * 40),
    ("/git/commits/" + "c" * 40, "tree", {"sha": "not-a-sha"}),
    ("/git/commits/" + "c" * 40, "tree", None),
])
def test_branch_object_refusals(github, route, field, value):
    responses, _, _, snapshot, _ = github
    responses[route][field] = value
    with pytest.raises(module.ProjectToolsError):
        snapshot()


@pytest.mark.parametrize("repository", [
    "https://user:SECRET@example.org/repo", "../repo", "owner/../repo", "owner",
    "owner/repo?token=SECRET", "/owner/repo", "owner/repo\n", "owner/..",
])
def test_repository_identity_refusals(repository):
    def unexpected(*args):
        pytest.fail("invalid identity reached GitHub")

    with pytest.raises(module.ProjectToolsError) as error:
        module.resolve_repository_snapshot(repository, "main", None, None, request=unexpected)
    assert "SECRET" not in str(error.value)


@pytest.mark.parametrize("case", [
    "truncated", "missing-truncated", "tree-identity", "missing-list", "duplicate",
    "parent-symlink", "parent-regular", "missing-parent", "file-symlink", "submodule",
    "file-directory", "oversize", "negative-size", "bool-size", "missing-size",
    "bad-mode", "bad-sha", "non-dict", "dotdot", "file-ancestor",
])
def test_declaration_tree_refusals(github, case):
    responses, calls, _, snapshot, _ = github
    listing = responses["/git/trees/" + "d" * 40 + "?recursive=1"]
    parent, file = listing["tree"]
    if case == "truncated":
        listing["truncated"] = True
    elif case == "missing-truncated":
        del listing["truncated"]
    elif case == "tree-identity":
        listing["sha"] = "f" * 40
    elif case == "missing-list":
        del listing["tree"]
    elif case == "duplicate":
        listing["tree"].append(deepcopy(file))
    elif case == "parent-symlink":
        parent.update(type="blob", mode="120000", size=5)
    elif case == "parent-regular":
        parent.update(type="blob", mode="100644", size=5)
    elif case == "missing-parent":
        listing["tree"].remove(parent)
    elif case == "file-symlink":
        file["mode"] = "120000"
    elif case == "submodule":
        file.update(type="commit", mode="160000")
    elif case == "file-directory":
        file.update(type="tree", mode="040000")
    elif case == "oversize":
        file["size"] = 65537
    elif case == "negative-size":
        file["size"] = -1
    elif case == "bool-size":
        file["size"] = True
    elif case == "missing-size":
        del file["size"]
    elif case == "bad-mode":
        file["mode"] = "100664"
    elif case == "bad-sha":
        file["sha"] = "moving"
    elif case == "non-dict":
        listing["tree"].append(None)
    elif case == "dotdot":
        file["path"] = ".mimir/../tools.toml"
    elif case == "file-ancestor":
        listing["tree"].append({**file, "path": ".mimir/tools.toml/child"})
    with pytest.raises(module.ProjectToolsError):
        snapshot()
    assert not any(route.startswith("/git/blobs/") for route in calls)


def test_declaration_absence_requires_complete_success(github):
    responses, calls, request, snapshot, _ = github
    route = "/git/trees/" + "d" * 40 + "?recursive=1"
    responses[route]["tree"] = []
    resolved = snapshot()
    assert module.read_project_tools(resolved, "fixture-token", request=request) is None
    assert not any(call.startswith("/git/blobs/") for call in calls)
    responses[route] = (404, {})
    with pytest.raises(module.ProjectToolsError):
        snapshot()


def test_blob_identity_and_movement(github):
    responses, calls, request, snapshot, content = github
    resolved = snapshot()
    # A moving branch does not change any subsequent request or byte identity.
    responses["/git/ref/heads/release%2Ftools"]["object"]["sha"] = "b" * 40
    calls.clear()
    sha = resolved.tree[1].sha
    blob = responses["/git/blobs/" + sha]
    blob["content"] = "\n".join(blob["content"][i:i + 60]
                                for i in range(0, len(blob["content"]), 60)) + "\n"
    assert module.read_project_tools(resolved, "fixture-token", request=request) == content
    assert calls == ["/git/blobs/" + sha]
    tools = module.resolve_project_tools(resolved, content, toolchain="rust",
                                         toolchain_version="1.88.0", uv_version="0.11.0")
    assert tools.sha256 == hashlib.sha256(content).hexdigest()


@pytest.mark.parametrize("case", [
    "sha", "size", "bool-size", "encoding", "base64", "extra-whitespace", "encoded-limit",
    "different-bytes", "wrong-length", "404", "non-object",
])
def test_blob_refusals(github, case):
    responses, _, request, snapshot, content = github
    resolved = snapshot()
    route = "/git/blobs/" + resolved.tree[1].sha
    blob = responses[route]
    if case == "sha":
        blob["sha"] = "f" * 40
    elif case == "size":
        blob["size"] += 1
    elif case == "bool-size":
        blob["size"] = True
    elif case == "encoding":
        blob["encoding"] = "utf-8"
    elif case == "base64":
        blob["content"] = "not!base64"
    elif case == "extra-whitespace":
        blob["content"] += " "
    elif case == "encoded-limit":
        blob["content"] = "A" * (65536 * 2 + 1)
    elif case == "different-bytes":
        blob["content"] = base64.b64encode(content.replace(b"1.2.3", b"2.0.0")).decode()
    elif case == "wrong-length":
        blob["content"] = base64.b64encode(content + b"\n").decode()
    elif case == "404":
        responses[route] = (404, {"content": "SECRET"})
    elif case == "non-object":
        responses[route] = (200, [])
    with pytest.raises(module.ProjectToolsError) as error:
        module.read_project_tools(resolved, "fixture-token", request=request)
    assert "SECRET" not in str(error.value)


def test_blob_requires_utf8(github):
    responses, _, request, snapshot, _ = github
    content = b"\xff"
    sha = hashlib.sha1(b"blob 1\0" + content).hexdigest()
    file = responses["/git/trees/" + "d" * 40 + "?recursive=1"]["tree"][1]
    file.update(sha=sha, size=1)
    responses["/git/blobs/" + sha] = {
        "sha": sha, "size": 1, "encoding": "base64",
        "content": base64.b64encode(content).decode(),
    }
    with pytest.raises(module.ProjectToolsError, match="UTF-8"):
        module.read_project_tools(snapshot(), "fixture-token", request=request)


def test_remote_errors_do_not_echo_secrets(github):
    _, _, _, snapshot, _ = github

    def failed(*args):
        raise OSError("SECRET signed URL https://user:password@example.org")

    resolved = snapshot()
    for operation in [
        lambda: module.resolve_repository_snapshot("owner/repo", "main", None, None, request=failed),
        lambda: module.read_project_tools(resolved, None, request=failed),
    ]:
        with pytest.raises(module.ProjectToolsError) as error:
            operation()
        assert "SECRET" not in str(error.value)
        assert "password" not in str(error.value)


@pytest.mark.parametrize("route", [
    "", "/git/ref/heads/release%2Ftools", "/git/commits/" + "c" * 40,
    "/git/trees/" + "d" * 40 + "?recursive=1",
])
@pytest.mark.parametrize("status", [401, 403, 404, 500])
def test_remote_failure_never_means_absent(github, route, status):
    responses, _, _, snapshot, _ = github
    responses[route] = (status, {"message": "SECRET"})
    with pytest.raises(module.ProjectToolsError) as error:
        snapshot()
    assert "SECRET" not in str(error.value)


def test_schema_acceptance_and_refusal():
    tools = parse(declaration(NPM, RUST, UV, ARCHIVE))
    npm, rust, uv, archive = tools
    assert isinstance(npm, module.NpmTool)
    assert (npm.name, npm.package, npm.bin, npm.version_args) == (
        "scope--example", "@scope/example", "example", ("--version",))
    assert isinstance(rust, module.RustupComponentTool)
    assert (rust.name, rust.toolchain_version, rust.commands, rust.version_prefix) == (
        "clippy", "1.88.0", ("cargo-clippy", "clippy-driver"), ("cargo", "clippy"))
    assert isinstance(uv, module.UvTool)
    assert (uv.name, uv.package, uv.bin, uv.interpreter) == (
        "example-python", "example-python", "example-python", "/usr/local/bin/python")
    assert uv.dependency == (
        module.PythonRequirement("some-dependency", "2.0rc1", ("sha256:" + HASH,)),)
    assert isinstance(archive, module.ArchiveTool)
    assert (archive.commands, archive.bin, archive.strip_components) == (
        ("example-native",), "bin/example", 0)
    for tool in tools:
        with pytest.raises(FrozenInstanceError):
            tool.name = "changed"
    assert parse(b"version = 1\n") == ()
    assert parse(b"version = 1\ntool = []\n") == ()
    assert parse(declaration({**NPM, "name": "logical", "bin": "actual", "version_args": []}))[0].commands == ("actual",)
    assert parse(declaration({**NPM, "version": "1.2.3-rc.1+build.1"}))[0].version == "1.2.3-rc.1+build.1"
    assert parse(declaration({**UV, "version": "1.2a1.post2.dev3"}))[0].version == "1.2a1.post2.dev3"
    assert parse(declaration({**ARCHIVE, "version_args": ["-version", "$(touch /outside)", "; true"]}))[0].version_args == (
        "-version", "$(touch /outside)", "; true")
    assert parse(declaration(NPM), uv_version="99.0.0")


@pytest.mark.parametrize("content", [
    b"", b"version = true", b'version = "1"', b"version = 2", b"version = 1.0",
    b"version = 1\nother = true", b"version = 1\ntool = 1", b"version = 1\ntool = [1]",
    b"version = 1\ntool = {}", b"\xff", b"version = 1\nx = [",
    b'version = 1\nsecret = "SECRET" !',
    b"version = 1\n" + b"#" * 65536,
    declaration(*[NPM] * 33),
])
def test_document_shape_refusals(content):
    with pytest.raises(module.ProjectToolsError, match=r"\.mimir/tools.toml:") as error:
        parse(content)
    assert "SECRET" not in str(error.value)


def test_document_bounds_and_syntax_location():
    content = b"version = 1\n#" + b"x" * (65536 - len(b"version = 1\n#"))
    assert len(content) == 65536
    assert parse(content) == ()
    with pytest.raises(module.ProjectToolsError, match="65536"):
        parse(content + b"x")
    with pytest.raises(module.ProjectToolsError, match=r"line 2, column"):
        parse(b"version = 1\nbroken = !SECRET")
    assert parse(declaration({**NPM, "version_args": ["x" * 256] * 16}))[0].version_args == (
        "x" * 256,) * 16


@pytest.mark.parametrize("row,field,value", [
    (NPM, "kind", "unknown"), (NPM, "kind", 1), (NPM, "kind", ["npm"]),
    (NPM, "unexpected", "SECRET"), (RUST, "version", "1.2.3"),
    (NPM, "package", "UPPER"), (NPM, "package", "npm:other"),
    (NPM, "package", "@scope/"), (NPM, "package", "https://example.org"),
    (NPM, "package", "a" * 215), (NPM, "package", True),
    *[(NPM, "version", value) for value in [
        "*", "^1.2.3", "~1.2.3", "latest", "1.2", "v1.2.3", "01.2.3",
        "1.2.3-01", "1.2.3 ", "https://example.org", 123,
    ]],
    *[(NPM, "integrity", value) for value in [
        "", "sha512-wrong", "sha256-" + HASH, SRI + " " + SRI,
        SRI.rstrip("="), SRI + "\n", 123,
    ]],
    *[(UV, "version", value) for value in [
        "*", ">=1.2", "1!2.0", "1.0+local", "v1.0", "1.0.*", "1.0; python_version",
        "1.0.dev1.post2", "https://example.org", "--index-url",
    ]],
    *[(UV, "package", value) for value in [
        "example[extra]", "name @ https://example.org", "-r/file", "name;marker", ".name",
    ]],
    *[(UV, "hashes", value) for value in [
        [], [HASH], ["sha256:" + "A" * 64], ["sha256:" + HASH] * 2, "sha256:" + HASH,
        [True], ["sha512:" + HASH],
    ]],
    (UV, "dependency", "requirements"), (UV, "dependency", [True]),
    (UV, "dependency", [{"package": "dep", "version": "1.0", "hashes": ["sha256:" + HASH],
                         "index": "https://example.org"}]),
    (UV, "dependency", [{"package": "dep", "version": "*", "hashes": ["sha256:" + HASH]}]),
    (UV, "dependency", [{"package": "dep", "version": "1.0", "hashes": []}]),
    (RUST, "name", "llvm-tools-preview"), (RUST, "name", "cargo"),
    *[(ARCHIVE, "url", value) for value in [
        "http://example.org/tool", "file:///tmp/tool", "https://user:SECRET@example.org/tool",
        "https://example.org:444/tool", "https://example.org/tool#SECRET", "https:///tool",
        "https://bad_host/tool", "https://example.org:bad/tool", "https://example.org/a b",
        "https://example.org\\evil/tool",
    ]],
    (ARCHIVE, "sha256", "A" * 64), (ARCHIVE, "sha256", "a" * 63),
    (ARCHIVE, "strip_components", True), (ARCHIVE, "strip_components", -1),
    (ARCHIVE, "strip_components", 17), (ARCHIVE, "strip_components", "1"),
])
def test_schema_field_refusals(row, field, value):
    with pytest.raises(module.ProjectToolsError, match=r"tool\[0\]") as error:
        parse(declaration({**row, field: value}))
    assert "SECRET" not in str(error.value)


@pytest.mark.parametrize("row", [NPM, UV, ARCHIVE, RUST])
def test_required_fields(row):
    required = {
        "npm": ["kind", "package", "version", "integrity"],
        "uv-tool": ["kind", "package", "version", "hashes"],
        "archive": ["kind", "name", "url", "sha256", "bin"],
        "rustup-component": ["kind", "name"],
    }
    for key in required[row["kind"]]:
        omitted = {field: value for field, value in row.items() if field != key}
        with pytest.raises(module.ProjectToolsError, match=rf"tool\[0\]\.{key}"):
            parse(declaration(omitted))


@pytest.mark.parametrize("row", [NPM, UV, ARCHIVE, RUST])
@pytest.mark.parametrize("args", [
    "--version", None, [1], [""], ["--version\n"], ["x" * 257], ["x"] * 17,
    ["\x7f"], ["\x85"], ["é" * 129],
])
def test_version_args_refusals(row, args):
    # JSON null is not TOML, so this case also checks sanitized syntax refusal.
    with pytest.raises(module.ProjectToolsError):
        parse(declaration({**row, "version_args": args}))


@pytest.mark.parametrize("component,commands,prefix", [
    ("clippy", ("cargo-clippy", "clippy-driver"), ("cargo", "clippy")),
    ("rustfmt", ("cargo-fmt", "rustfmt"), ("rustfmt",)),
    ("rust-analyzer", ("rust-analyzer",), ("rust-analyzer",)),
])
def test_rust_components(component, commands, prefix):
    tool, = parse(declaration({**RUST, "name": component}))
    assert tool.commands == commands
    assert tool.version_prefix == prefix
    for toolchain in ["node", "python"]:
        with pytest.raises(module.ProjectToolsError, match="Rust"):
            parse(declaration({**RUST, "name": component}), toolchain=toolchain)


def test_uv_reviewed_version_and_closure():
    with pytest.raises(module.ProjectToolsError, match="reviewed uv"):
        parse(declaration(UV), uv_version="0.13.10")
    for package in ["Example.Python", "EXAMPLE--python"]:
        row = deepcopy(UV)
        row["dependency"][0]["package"] = package
        with pytest.raises(module.ProjectToolsError, match="duplicate normalized"):
            parse(declaration(row))
    row = deepcopy(UV)
    row["dependency"].append({**row["dependency"][0], "package": "some_dependency"})
    with pytest.raises(module.ProjectToolsError, match="duplicate normalized"):
        parse(declaration(row))
    row["dependency"] = [
        {"package": "z-last", "version": "1.0", "hashes": ["sha256:" + "b" * 64, "sha256:" + HASH]},
        {"package": "a-first", "version": "2.0", "hashes": ["sha256:" + HASH]},
    ]
    tool, = parse(declaration(row))
    assert [dep.package for dep in tool.dependency] == ["a-first", "z-last"]
    assert tool.dependency[1].hashes == ("sha256:" + HASH, "sha256:" + "b" * 64)
    assert parse(declaration({**UV, "dependency": []}))[0].dependency == ()


def test_names_commands_and_duplicates():
    for name in ["Upper", "../escape", "a/b", "", "-start", "a" * 215, "a b"]:
        with pytest.raises(module.ProjectToolsError, match="name"):
            parse(declaration({**NPM, "name": name}))
    for command in ["Upper", "../escape", "a/b", "", "-start", "a" * 129, "a b", "a\\b"]:
        for row in [NPM, UV]:
            with pytest.raises(module.ProjectToolsError, match="bin"):
                parse(declaration({**row, "bin": command}))
    for command in ["uv", "node", "python", "cargo", "cargo-clippy", "gh", "opencode"]:
        with pytest.raises(module.ProjectToolsError, match="reserved"):
            parse(declaration({**NPM, "bin": command}))
    for rows in [
        [NPM, {**ARCHIVE, "name": "scope--example"}],
        [NPM, {**UV, "bin": "example"}],
        [RUST, {**NPM, "name": "clippy"}],
        [UV, {**NPM, "name": "example-python"}],
    ]:
        with pytest.raises(module.ProjectToolsError, match="duplicate"):
            parse(declaration(*rows))
    tool, = parse(declaration({**NPM, "name": "logical", "bin": "actual+cli"}))
    assert tool.name == "logical" and tool.commands == ("actual+cli",)


def test_archive_file_itself_schema():
    tool, = parse(declaration({**ARCHIVE, "bin": "."}))
    assert (tool.bin, tool.strip_components, tool.commands) == (".", 0, ("example-native",))
    assert parse(declaration({**ARCHIVE, "bin": ".", "strip_components": 0}))[0] == tool
    with pytest.raises(module.ProjectToolsError, match="strip_components"):
        parse(declaration({**ARCHIVE, "bin": ".", "strip_components": 1}))
    jdk, = parse(declaration({**ARCHIVE, "name": "java", "bin": "bin/java",
                             "strip_components": 1, "version_args": ["-version"]}))
    assert (jdk.bin, jdk.strip_components, jdk.version_args) == ("bin/java", 1, ("-version",))


@pytest.mark.parametrize("member", [
    "/bin/tool", "../tool", "bin/../tool", "./tool", "bin/./tool", "bin//tool",
    "bin/tool/", "C:/tool", "//server/tool", r"bin\tool", "a/" * 32 + "tool",
    "é" * 513, "bin/\nfile",
])
def test_archive_member_path_refusals(member):
    with pytest.raises(module.ProjectToolsError, match="bin"):
        parse(declaration({**ARCHIVE, "bin": member}))


def test_normalized_payload_and_record(github):
    _, _, _, snapshot, _ = github
    resolved_snapshot = snapshot()
    content = declaration(NPM, RUST, UV, ARCHIVE)
    resolved = module.resolve_project_tools(
        resolved_snapshot, content, toolchain="rust", toolchain_version="1.88.0",
        uv_version="0.11.0")
    record = resolved.to_record()
    assert {key: value for key, value in record.items() if key != "tools"} == {
        "version": 1, "path": ".mimir/tools.toml", "repository": "owner/repo",
        "branch": "release/tools", "commit": "c" * 40,
        "sha256": hashlib.sha256(content).hexdigest(),
    }
    assert [tool["name"] for tool in record["tools"]] == [
        "scope--example", "clippy", "example-python", "example-native"]
    assert record["tools"][0] == {
        "kind": "npm", "name": "scope--example", "package": "@scope/example",
        "version": "1.2.3", "integrity": SRI, "bin": "example", "commands": ["example"],
        "version_prefix": ["example"], "version_args": ["--version"],
    }
    assert record["tools"][1] == {
        "kind": "rustup-component", "name": "clippy", "component": "clippy",
        "toolchain_version": "1.88.0", "commands": ["cargo-clippy", "clippy-driver"],
        "version_prefix": ["cargo", "clippy"], "version_args": ["--version"],
    }
    assert record["tools"][2]["dependency"] == [
        {"package": "some-dependency", "version": "2.0rc1", "hashes": ["sha256:" + HASH]}]
    assert record["tools"][2]["interpreter"] == "/usr/local/bin/python"
    assert record["tools"][3]["bin"] == "bin/example"
    assert resolved.to_payload() == {
        **record, "toolchain": "rust", "toolchain_version": "1.88.0", "uv_version": "0.11.0"}
    assert json.loads(json.dumps(resolved.to_payload())) == resolved.to_payload()
    # Callers receive fresh JSON containers, not mutable references into frozen models.
    record["tools"][0]["version_args"].append("changed")
    assert resolved.tools[0].version_args == ("--version",)
    assert resolved.to_record()["tools"][0]["version_args"] == ["--version"]
    absent = module.resolve_project_tools(
        resolved_snapshot, None, toolchain="node", toolchain_version="22.16.0",
        uv_version="unreviewed-but-unused")
    empty = module.resolve_project_tools(
        resolved_snapshot, b"version = 1\n", toolchain="python",
        toolchain_version="3.11.11", uv_version="unreviewed-but-unused")
    assert absent.to_record()["sha256"] is None
    assert empty.to_record()["sha256"] == hashlib.sha256(b"version = 1\n").hexdigest()
    assert absent.to_record()["tools"] == empty.to_record()["tools"] == []
    commented = module.resolve_project_tools(
        resolved_snapshot, content + b"# comment\n", toolchain="rust",
        toolchain_version="1.88.0", uv_version="0.11.0")
    assert commented.tools == resolved.tools and commented.sha256 != resolved.sha256
