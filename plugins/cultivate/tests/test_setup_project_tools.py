"""Offline setup lifecycle contracts for trusted, image-installed project tools."""

from __future__ import annotations

import base64
import hashlib
import json
import subprocess
from importlib import resources
from urllib.parse import parse_qs, urlsplit

import pytest
import yaml

from mimir_cultivate import project_tools, setup
from test_project_tools import (  # noqa: F401
    ARCHIVE, NPM, RUST, UV, assert_payload_roundtrip, bounded_project_tools_declaration, declaration,
    install_command,
)
from test_setup import (  # noqa: F401
    SHA, isolated_license_record, setup_environment, snapshot_response, worklink_script_config,
)


def install_declaration(state, *rows):
    content = declaration(*rows)
    state["repository_files"][".mimir/tools.toml"] = content.decode()
    return content


def record(deploy):
    return json.loads((deploy / "manifest.json").read_text())


def test_setup_tools_use_immutable_remote_not_worker_checkout(
    setup_environment, tmp_path, monkeypatch, capsys,
):
    deploy, args, state, calls, invoke = setup_environment
    content = install_declaration(state, ARCHIVE)
    checkout = tmp_path / "worker"
    (checkout / ".mimir").mkdir(parents=True)
    (checkout / ".mimir/tools.toml").write_bytes(declaration(NPM))
    monkeypatch.chdir(checkout)
    invoke()
    tools = record(deploy)["project_tools"]
    assert tools["sha256"] == hashlib.sha256(content).hexdigest()
    assert tools["tools"][0]["name"] == ARCHIVE["name"]
    assert tools["repository"] == "org/repo"
    assert tools["commit"] == SHA
    assert tools["branch"] == "main"
    output = capsys.readouterr().out
    assert tools["sha256"] in output
    assert ARCHIVE["name"] in output
    assert NPM["package"] not in output


def test_detection_reads_frozen_commit(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    reads = [url for url in state["requests"] if "/contents/" in url]
    assert len(reads) == 6
    assert all(parse_qs(urlsplit(url).query) == {"ref": [SHA]} for url in reads)
    assert record(deploy)["branch"] == "main"


def test_setup_selects_default_saved_and_explicit_branch(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    monkeypatch.delenv("MIMIR_CULTIVATE_BRANCH", raising=False)
    invoke()
    assert "/git/ref/heads/main" in "\n".join(state["requests"])
    args.branch = "release/tools"
    invoke()
    assert record(deploy)["branch"] == "release/tools"
    args.branch = None
    state["requests"].clear()
    invoke()
    assert record(deploy)["branch"] == "release/tools"
    assert not any(url.endswith("/repos/org/repo") for url in state["requests"])
    assert any(url.endswith("/git/ref/heads/release%2Ftools") for url in state["requests"])
    monkeypatch.setenv("MIMIR_CULTIVATE_BRANCH", "env-branch")
    invoke()
    assert record(deploy)["branch"] == "env-branch"
    args.branch = "explicit-branch"
    invoke()
    assert record(deploy)["branch"] == "explicit-branch"


def test_workflow_pins_use_frozen_commit(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"][".github/actions/uv/action.yml"] = "uv-version: 0.11.0"
    install_declaration(state, UV)
    invoke()
    reads = [url for url in state["requests"] if "/contents/" in url]
    assert len(reads) == 7
    assert all(parse_qs(urlsplit(url).query)["ref"] == [SHA] for url in reads)
    state["repository_files"][".github/workflows/conflict.yml"] = "uv-version: 0.12.0"
    calls.clear()
    with pytest.raises(setup.SetupError, match="Conflicting uv"):
        invoke()
    assert not calls


def test_verify_script_uses_frozen_tree(setup_environment, capsys):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"].update({"tools/verify": "", "scripts/verify": ""})
    state["repository_modes"] = {"tools/verify": "100755", "scripts/verify": "100755"}
    invoke()
    assert "suggested test command: ./tools/verify" in capsys.readouterr().out
    assert sum("/git/trees/" in url for url in state["requests"]) == 1
    assert not any("/contents/tools/verify" in url for url in state["requests"])


@pytest.mark.parametrize("kind,files", [
    ("node", {"package.json": '{"engines":{"node":"22.16.0"}}'}),
    ("rust", {"rust-toolchain.toml": '[toolchain]\nchannel="1.88.0"'}),
    ("python", {"pyproject.toml": "[project]", ".python-version": "3.11.11"}),
])
def test_uv_override_and_cross_language_prerequisites(setup_environment, kind, files):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = dict(files)
    path = ".github/workflows/check.yml"
    state["repository_files"][path] = "uv-version: 0.12.0"
    install_declaration(state, UV)
    with pytest.raises(setup.SetupError, match="reviewed uv"):
        invoke()
    assert not deploy.exists()
    assert not calls
    del state["repository_files"][".mimir/tools.toml"]
    if kind == "python":
        with pytest.raises(setup.SetupError, match="No verified uv checksums.*add reviewed pins"):
            invoke()
        assert not deploy.exists()
        assert not calls
    else:
        invoke()
        no_tools = (deploy / "Dockerfile.toolchain").read_text()
        assert "astral-sh/uv" not in no_tools
        assert "astral.sh/uv" not in no_tools
    state["repository_files"][path] = "uv-version: 0.11.0"
    install_declaration(state, UV)
    invoke()
    layer = (deploy / "Dockerfile.toolchain").read_text()
    assert layer.count("https://github.com/astral-sh/uv/releases/download/0.11.0/$archive.tar.gz") == 1
    assert "sha256sum -c -" in layer
    assert "astral.sh/uv" not in layer
    assert record(deploy)["project_tools"]["tools"][0]["interpreter"] == "/usr/local/bin/python"


@pytest.mark.parametrize("kind,files", [
    ("node", {"package.json": '{"engines":{"node":"22.16.0"}}'}),
    ("rust", {"rust-toolchain.toml": '[toolchain]\nchannel="1.88.0"'}),
])
def test_non_python_uv_tool_uses_verified_archive(setup_environment, kind, files):
    deploy, args, state, calls, invoke = setup_environment
    uv_version = setup.DEFAULT_UV_VERSION
    state["repository_files"] = {
        **files, ".github/workflows/check.yml": f"uv-version: {uv_version}",
    }
    install_declaration(state, UV)
    invoke()
    layer = (deploy / "Dockerfile.toolchain").read_text()
    assert record(deploy)["toolchain"] == kind
    assert f"https://github.com/astral-sh/uv/releases/download/{uv_version}/$archive.tar.gz" in layer
    assert 'echo "$sha256  /tmp/uv.tar.gz" | sha256sum -c - && ' in layer
    for arch, triple in [("amd64", "x86_64-unknown-linux-gnu"), ("arm64", "aarch64-unknown-linux-gnu")]:
        assert f"{arch}) triple={triple}; sha256={setup.UV_SHA256[uv_version][arch]}" in layer
    assert ('install -o root -g root -m 0755 "/tmp/uv-install/$archive/uv" '
            '"/tmp/uv-install/$archive/uvx" /usr/local/bin/') in layer
    assert "astral.sh" not in layer and "install.sh" not in layer
    assert "/root/.local/bin" not in layer
    # Both call sites emit the same RUN whose fail-closed behavior is exercised
    # with real sha256sum in test_uv_layer_checksum_check_executes_before_extraction.
    python_layer = setup.render_layer("python", "3.11.11", "root:sha", uv_version=uv_version)
    uv_run = next(line for line in python_layer.splitlines() if "/tmp/uv.tar.gz" in line)
    assert layer.splitlines().count(uv_run) == 1


def decode_install(deploy):
    layer = (deploy / "Dockerfile.toolchain").read_text()
    return install_command(layer), json.loads(base64.b64decode(
        (deploy / project_tools.PROJECT_TOOLS_PAYLOAD).read_bytes(),
    ))


def test_immediate_and_saved_build_payload_parity(setup_environment, capsys):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {"rust-toolchain.toml": '[toolchain]\nchannel="1.88.0"'}
    content = install_declaration(state, NPM, UV, RUST, ARCHIVE)
    invoke()
    command, payload = decode_install(deploy)
    assert "'install'" in command[4]
    assert payload["sha256"] == hashlib.sha256(content).hexdigest()
    assert payload["toolchain"] == "rust"
    assert payload["toolchain_version"] == "1.88.0"
    assert payload["uv_version"] == "0.11.0"
    assert payload["tools"] == record(deploy)["project_tools"]["tools"]
    assert state["toolchain_builds"] == [(deploy / "Dockerfile.toolchain").read_text()]
    saved = (deploy / "build.sh").read_text().splitlines()[-1]
    immediate = next(argv for argv in calls if argv[:2] == ["docker", "build"]
                     and "Dockerfile.toolchain" in argv)
    import shlex
    assert shlex.split(saved) == immediate
    assert (deploy / ".dockerignore").read_bytes() == (
        b"*\n!Dockerfile.toolchain\n!project_tools_installer.py\n!project_tools_payload.b64\n"
    )
    assert "secret" not in json.dumps(payload)
    source = resources.files("mimir_cultivate").joinpath("project_tools_installer.py").read_bytes()
    assert (deploy / project_tools.PROJECT_TOOLS_INSTALLER).read_bytes() == source
    assert (f"echo '{hashlib.sha256(source).hexdigest()}  {command[-2]}' | sha256sum -c -"
            in (deploy / "Dockerfile.toolchain").read_text())
    for name in project_tools.PROJECT_TOOLS_CONTEXT_FILES:
        assert record(deploy)["generated_sha256"][name] == hashlib.sha256(
            (deploy / name).read_bytes(),
        ).hexdigest()
    output = capsys.readouterr().out
    assert output.index(payload["sha256"]) < output.index("Building verified PyPI")


def test_printed_inventory_omits_archive_query_strings(setup_environment, capsys):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, {**ARCHIVE, "url": ARCHIVE["url"] + "?signature=private-query"})
    invoke()
    output = capsys.readouterr().out
    assert "private-query" not in output
    assert ARCHIVE["name"] in output


def test_present_empty_declaration_is_label_only(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    content = install_declaration(state)
    invoke()
    layer = (deploy / "Dockerfile.toolchain").read_text()
    assert hashlib.sha256(content).hexdigest() in layer
    assert "RUN [" not in layer
    assert "https://astral.sh/uv/" not in layer
    assert not any(argv[:2] == ["docker", "run"] for argv in calls)
    assert record(deploy)["project_tools"]["tools"] == []


def test_non_rust_component_refused_before_writes(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, RUST)
    with pytest.raises(setup.SetupError, match="exact deployment Rust toolchain"):
        invoke()
    assert not deploy.exists()
    assert not calls


def test_saved_helper_inventory_is_unchanged(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    helper = (deploy / "build_context.py").read_bytes()
    generated = record(deploy)["generated_sha256"]
    install_declaration(state, ARCHIVE)
    invoke()
    assert (deploy / "build_context.py").read_bytes() == helper
    assert {name: record(deploy)["generated_sha256"][name] for name in generated} == generated
    assert hashlib.sha256(helper).hexdigest() == generated["build_context.py"]


def test_project_tools_record_and_legacy_upgrade(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    manifest = record(deploy)
    assert manifest.pop("project_tools") == {
        "version": 1, "path": ".mimir/tools.toml", "repository": "org/repo",
        "branch": "main", "commit": SHA, "sha256": None, "tools": [],
    }
    (deploy / "manifest.json").write_text(json.dumps(manifest))
    content = install_declaration(state, NPM)
    invoke()
    assert not args.force
    assert record(deploy)["project_tools"]["sha256"] == hashlib.sha256(content).hexdigest()


def test_setup_writer_to_drift_reader(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    before = {path: path.read_bytes() for path in deploy.rglob("*") if path.is_file()}
    def request(url, token):
        response = snapshot_response(url, state["repository_files"], sha=state["sha"])
        assert response is not None, url
        return response
    result = project_tools.describe_project_tools_drift(deploy, token=None, request=request)
    assert result["state"] == "unchanged"
    state["repository_files"][".mimir/tools.toml"] += "# new comment\n"
    assert project_tools.describe_project_tools_drift(
        deploy, token=None, request=request,
    )["state"] == "changed"
    del state["repository_files"][".mimir/tools.toml"]
    assert project_tools.describe_project_tools_drift(
        deploy, token=None, request=request,
    )["state"] == "removed"
    assert {path: path.read_bytes() for path in before} == before


def test_changed_and_removed_declarations_rebuild(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    original = (deploy / "Dockerfile.toolchain").read_bytes()
    tag = record(deploy)["layer_tag"]
    root = original.splitlines()[0]
    install_declaration(state, ARCHIVE)
    invoke()
    added = (deploy / "Dockerfile.toolchain").read_bytes()
    state["repository_files"][".mimir/tools.toml"] += "# cache invalidation\n"
    invoke()
    commented = (deploy / "Dockerfile.toolchain").read_bytes()
    assert added != commented
    assert added.splitlines()[0] == commented.splitlines()[0] == root
    assert record(deploy)["layer_tag"] == tag
    state["repository_files"][".mimir/tools.toml"] = "version=1\n"
    invoke()
    empty = (deploy / "Dockerfile.toolchain").read_bytes()
    assert b"LABEL io.mimir.project-tools.sha256=" in empty
    assert b"RUN [" not in empty
    del state["repository_files"][".mimir/tools.toml"]
    invoke()
    assert (deploy / "Dockerfile.toolchain").read_bytes() == original
    assert len(state["toolchain_builds"]) == 5
    assert record(deploy)["layer_tag"] == tag
    assert setup._previous_image(deploy, record(deploy))[1] == tag


def test_tools_prefix_is_not_shadowed_by_mounts(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, ARCHIVE)
    invoke()
    compose = yaml.safe_load((deploy / "compose.yml").read_text())
    for service in compose["services"].values():
        for mount in service.get("volumes", []):
            target = mount.split(":")[1] if isinstance(mount, str) else mount["target"]
            assert not "/opt/mimir-tools".startswith(target.rstrip("/") + "/")
            assert target != "/opt/mimir-tools"


@pytest.mark.parametrize("no_start", [False, True])
def test_no_start_still_checks_declared_tools(setup_environment, capsys, no_start):
    deploy, args, state, calls, invoke = setup_environment
    args.no_start = no_start
    install_declaration(state, {**ARCHIVE, "version_args": ["-version", "$(touch /tmp/no)", ";"]})
    invoke()
    probe_index = next(i for i, argv in enumerate(calls) if argv[:2] == ["docker", "run"])
    assert calls[probe_index - 1][:2] == ["docker", "build"]
    assert "Dockerfile.toolchain" in calls[probe_index - 1]
    assert calls[probe_index + 1] == ["docker", "compose", "run", "--rm", "init"]
    argv = calls[probe_index]
    assert argv[:12] == ["docker", "run", "--rm", "--network", "none", "--user", "1002:1002",
                         "--workdir", "/tmp", "--entrypoint", "/usr/local/bin/python",
                         record(deploy)["layer_tag"]]
    assert argv[12:15] == ["-I", "-S", "-c"]
    assert argv[-2] == "probe"
    checks = json.loads(base64.b64decode(argv[-1]))
    assert checks == {"tools": [{
        "name": "example-native", "prefix": ["example-native"],
        "target": "/opt/mimir-tools/example-native/bin/example-native",
        "version_args": ["-version", "$(touch /tmp/no)", ";"],
    }], "environment": {}}
    assert ("--volume" not in argv and "-v" not in argv and "--env" not in argv)
    assert bool(state["verified"]) is not no_start
    if no_start:
        output = capsys.readouterr().out
        assert "Declared project tool image checks passed as uid 1002." in output
        assert "Live verification has not run." in output


@pytest.mark.parametrize("reason", ["uid", "path", "permissions", "exit", "timeout"])
def test_probe_failure_precedes_init_stop_and_provision(setup_environment, reason):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    calls.clear()
    install_declaration(state, ARCHIVE)
    state["project_tools_probe"] = {"name": "example-native", "reason": reason}
    with pytest.raises(setup.SetupError, match=f"example-native \\({reason}\\)"):
        invoke()
    probe = next(i for i, argv in enumerate(calls) if argv[:2] == ["docker", "run"])
    assert probe == len(calls) - 1
    assert calls[probe - 1][:2] == ["docker", "build"]
    assert ["docker", "compose", "stop", "agent"] not in calls


def test_probe_fixed_targets_and_rust_environment(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {"rust-toolchain.toml": '[toolchain]\nchannel="1.88.0"'}
    install_declaration(state, NPM, UV, RUST,
                        {"kind": "rustup-component", "name": "rustfmt"},
                        {"kind": "rustup-component", "name": "rust-analyzer"})
    invoke()
    argv = next(argv for argv in calls if argv[:2] == ["docker", "run"])
    payload = json.loads(base64.b64decode(argv[-1]))
    assert payload["environment"] == {
        "RUSTUP_HOME": "/opt/rustup", "CARGO_HOME": "/opt/cargo", "RUSTUP_TOOLCHAIN": "1.88.0",
    }
    assert [(row["prefix"], row["target"]) for row in payload["tools"]] == [
        (["example"], "/opt/mimir-tools/scope--example/bin/example"),
        (["example-python"], "/opt/mimir-tools/example-python/bin/example-python"),
        (["cargo", "clippy"], "/opt/cargo/bin/cargo"),
        (["rustfmt"], "/opt/cargo/bin/rustfmt"),
        (["rust-analyzer"], "/opt/cargo/bin/rust-analyzer"),
    ]


def test_probe_command_failure_retains_only_structured_name(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, ARCHIVE)
    invoke()
    manifest = record(deploy)
    snapshot = project_tools.RepositorySnapshot("org/repo", "main", SHA, "b" * 40, ())
    resolved = project_tools.resolve_project_tools(
        snapshot, declaration(ARCHIVE), toolchain="node", toolchain_version="22.16.0",
        uv_version="0.11.0",
    )
    def run(argv):
        raise setup._CommandFailed("secret transport", "private diagnostic", stdout=json.dumps({
            "name": "example-native", "reason": "exit",
        }))
    with pytest.raises(setup.SetupError, match=r"example-native \(exit\)") as error:
        setup._verify_project_tools_image(manifest["layer_tag"], resolved, run=run)
    assert "secret transport" not in str(error.value)
    def failed_after_output(argv):
        raise setup._CommandFailed("transport failed", "private diagnostic", stdout='{"ok": true}')
    with pytest.raises(setup.SetupError, match=r"example-native \(probe\)"):
        setup._verify_project_tools_image(manifest["layer_tag"], resolved, run=failed_after_output)


@pytest.mark.parametrize("stdout,expected", [
    ('{"name":"second-tool","reason":"exit"}\n', "second-tool (exit)"),
    ('{"name":"second-tool","reason":"private-reason"}\n', "example-native (probe)"),
    ('{"name":"private-name","reason":"exit"}\n', "example-native (probe)"),
])
def test_probe_failure_uses_stdout_not_docker_warnings(monkeypatch, stdout, expected):
    snapshot = project_tools.RepositorySnapshot("org/repo", "main", SHA, "b" * 40, ())
    resolved = project_tools.resolve_project_tools(
        snapshot, declaration(ARCHIVE, {**ARCHIVE, "name": "second-tool"}),
        toolchain="node", toolchain_version="22.16.0", uv_version="0.11.0",
    )
    calls = []
    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(
            argv, 1, stdout=stdout,
            stderr="WARNING: platform differs; private-warning-value\n",
        )
    monkeypatch.setattr(setup.subprocess, "run", run)
    with pytest.raises(setup.SetupError) as error:
        setup._verify_project_tools_image("fixture:image", resolved, run=setup._run)
    assert str(error.value) == f"Project tool image verification failed: {expected}."
    assert len(calls) == 1
    assert calls[0][0][:2] == ["docker", "run"]
    assert calls[0][1]["capture_output"] is True
    assert calls[0][1]["check"] is False


def test_bounded_declaration_probe_transport(bounded_project_tools_declaration, tmp_path):
    content, argument = bounded_project_tools_declaration
    snapshot = project_tools.RepositorySnapshot("org/repo", "main", SHA, "b" * 40, ())
    resolved = project_tools.resolve_project_tools(
        snapshot, content, toolchain="node", toolchain_version="22.16.0", uv_version="0.11.0",
    )
    calls = []
    def run(argv):
        calls.append(argv)
        assert argv[:12] == [
            "docker", "run", "--rm", "--network", "none", "--user", "1002:1002",
            "--workdir", "/tmp", "--entrypoint", "/usr/local/bin/python", "fixture:image",
        ]
        command = [argv[10], *argv[12:]]
        assert command[5] == "probe"
        expected = {"environment": {}, "tools": [
            {"name": f"tool-{index}", "prefix": [f"tool-{index}"],
             "target": f"/opt/mimir-tools/tool-{index}/bin/tool-{index}",
             "version_args": [argument] * 16}
            for index in range(14)
        ]}
        assert_payload_roundtrip(command, expected, tmp_path)
        return '{"ok":true}'
    setup._verify_project_tools_image("fixture:image", resolved, run=run)
    assert len(calls) == 1


def test_existing_worker_environment_is_unchanged(monkeypatch):
    from mimir_cultivate.contained_execution import base_worker_environment
    from mimir_cultivate.worklink.compute import WorkSpec, _enabled_child_env
    from mimir_cultivate.worklink.execution_policy import CLAUDE_LEAF
    monkeypatch.setenv("HOME", "/poisoned")
    monkeypatch.setenv("PATH", "/poisoned")
    env = base_worker_environment("fixture-id")
    assert env["PATH"] == "/usr/local/bin:/usr/bin:/bin"
    assert "HOME" not in env
    assert env["XDG_CONFIG_HOME"].endswith("/fixture-id/.config")
    assert "/opt/mimir-tools" not in env["PATH"]
    spec = WorkSpec(
        0, 1, "", "main", "branch", "", None, "fixture-test", "claude_code", 30,
        execution=CLAUDE_LEAF,
    )
    claude = _enabled_child_env(spec, "fixture-claude")
    assert claude["PATH"] == "/opt/mimir-worklink/pytest-guard/bin:/usr/local/bin:/usr/bin:/bin"
    assert claude["HOME"] == "/var/lib/mimir-worklink/homes/fixture-claude"
    assert "OPENCODE_PERMISSION" not in claude


def test_daemon_path_precedence_is_preserved(tmp_path, monkeypatch):
    from mimir_cultivate.worklink.daemon_config import (
        DAEMON_PATH, PublishingCredentials, daemon_environment,
    )
    from mimir_cultivate.worklink.daemon_sessions import session_environment
    monkeypatch.setenv("HOME", "/poisoned")
    assert DAEMON_PATH == "/opt/mimir-opencode/bin:/usr/local/bin:/usr/bin:/bin"
    first = session_environment({}, home=tmp_path / "first", git_settings=[], credentials={})
    second = session_environment({}, home=tmp_path / "second", git_settings=[], credentials={})
    assert first["PATH"].endswith(DAEMON_PATH)
    assert first["HOME"] != second["HOME"]
    assert first["HOME"] == str(tmp_path / "first")
    daemon = daemon_environment(PublishingCredentials(None, None), api_password="fixture-password")
    assert daemon["PATH"] == DAEMON_PATH
    assert daemon["HOME"] == "/var/lib/mimir-worklink/daemon/home"


def test_generated_hash_upgrade_contract(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    old = record(deploy)["generated_sha256"]
    assert set(old) == {"compose.yml", ".gitignore", "build_context.py",
                        "provision.py", "compose.provision.yml"}
    for name, digest in old.items():
        assert hashlib.sha256((deploy / name).read_bytes()).hexdigest() == digest
    install_declaration(state, ARCHIVE)
    invoke()
    assert {name: record(deploy)["generated_sha256"][name] for name in old} == old
    path = deploy / "provision.py"
    path.write_bytes(path.read_bytes() + b"# operator edit\n")
    calls.clear()
    with pytest.raises(setup.SetupError, match="already differs"):
        invoke()
    assert not calls
    assert path.read_bytes().endswith(b"# operator edit\n")


def legacy_context_manifest(deploy):
    manifest = record(deploy)
    for name in project_tools.PROJECT_TOOLS_CONTEXT_FILES:
        manifest["generated_sha256"].pop(name)
        (deploy / name).unlink()
    manifest["generated_sha256"].pop(".dockerignore")
    (deploy / ".dockerignore").write_text("*\n!Dockerfile.toolchain\n")
    (deploy / "manifest.json").write_text(json.dumps(manifest))


def test_context_files_upgrade_without_force(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    legacy_context_manifest(deploy)
    invoke()
    assert not args.force
    for name in project_tools.PROJECT_TOOLS_CONTEXT_FILES | {".dockerignore"}:
        assert record(deploy)["generated_sha256"][name] == hashlib.sha256(
            (deploy / name).read_bytes(),
        ).hexdigest()


def test_context_files_removed_then_readded_without_force(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    del state["repository_files"][".mimir/tools.toml"]
    invoke()
    assert "io.mimir.project-tools" not in (deploy / "Dockerfile.toolchain").read_text()
    assert project_tools.PROJECT_TOOLS_CONTEXT_FILES <= record(deploy)["generated_sha256"].keys()
    install_declaration(state, NPM)
    invoke()
    assert not args.force
    assert decode_install(deploy)[1]["tools"] == record(deploy)["project_tools"]["tools"]


@pytest.mark.parametrize("name", [
    "project_tools_installer.py", "project_tools_payload.b64", ".dockerignore",
])
@pytest.mark.parametrize("legacy", [False, True])
def test_context_files_edits_refused_before_build(setup_environment, name, legacy):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    original = (deploy / name).read_bytes()
    if legacy:
        legacy_context_manifest(deploy)
    # Even byte-identical but unrecorded new inputs must not be adopted.
    (deploy / name).write_bytes(original if legacy else original + b"# operator edit\n")
    calls.clear()
    with pytest.raises(setup.SetupError, match="already differs|no recorded hash"):
        invoke()
    assert not calls
    assert (deploy / name).read_bytes() == (
        original if legacy else original + b"# operator edit\n"
    )


@pytest.mark.parametrize("name", ["project_tools_installer.py", "project_tools_payload.b64"])
@pytest.mark.parametrize("change", ["symlink", "missing", "invalid-hash", "crlf"])
def test_context_files_integrity_refused(setup_environment, tmp_path, name, change):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    path = deploy / name
    if change == "invalid-hash":
        manifest = record(deploy)
        manifest["generated_sha256"][name] = "not-a-hash"
        (deploy / "manifest.json").write_text(json.dumps(manifest))
        args.force = True  # Malformed recorded hashes are never overridden.
    elif change == "crlf":
        path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n") if name.endswith(".py")
                         else path.read_bytes() + b"\r\n")
    else:
        content = path.read_bytes()
        path.unlink()
        if change == "symlink":
            target = tmp_path / "target"
            target.write_bytes(content)
            path.symlink_to(target)
    calls.clear()
    with pytest.raises(setup.SetupError, match="non-regular|already differs|Invalid generated file hashes"):
        invoke()
    assert not calls


def test_new_context_inputs_never_read_from_worker_checkout(
    setup_environment, tmp_path, monkeypatch,
):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    worker = tmp_path / "worker"
    worker.mkdir()
    for name in project_tools.PROJECT_TOOLS_CONTEXT_FILES:
        (worker / name).write_text("untrusted worker input\n")
    monkeypatch.chdir(worker)
    invoke()
    for name, text in project_tools.project_tools_context(project_tools.resolve_project_tools(
        project_tools.RepositorySnapshot("org/repo", "main", SHA, "b" * 40, ()),
        declaration(NPM), toolchain="node", toolchain_version="22.16.0", uv_version="0.11.0",
    )).items():
        assert (deploy / name).read_bytes() == text.encode()


@pytest.mark.parametrize("name", ["project_tools_installer.py", "project_tools_payload.b64"])
def test_context_files_force_restores_exact_bytes(setup_environment, name):
    deploy, args, state, calls, invoke = setup_environment
    install_declaration(state, NPM)
    invoke()
    path = deploy / name
    original = path.read_bytes()
    path.write_bytes(original.replace(b"\n", b"\r\n") if name.endswith(".py")
                     else original + b"\r\n")
    args.force = True
    invoke()
    assert path.read_bytes() == original


def test_worklink_policy_unchanged(worklink_script_config):
    home, provision = worklink_script_config
    provision()
    path = home / "worklink.yaml"
    before = path.read_bytes()
    config = yaml.safe_load(before)
    assert config["backends"]["opencode"]["bash_allowlist"] == [
        "git *", "./tools/verify", "./tools/verify *",
    ]
    assert not provision()
    assert path.read_bytes() == before
    path.write_bytes(before + b"# operator edit\n")
    with pytest.raises(RuntimeError, match="--force"):
        provision()


def test_builtin_pins_unchanged(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {"rust-toolchain.toml": '[toolchain]\nchannel="1.88.0"'}
    install_declaration(state, UV, RUST)
    invoke()
    layer = (deploy / "Dockerfile.toolchain").read_text()
    assert setup.DEFAULT_NEXTEST_VERSION == "0.9.150"
    assert setup.DEFAULT_UV_VERSION == "0.11.0"
    assert setup.DEFAULT_SCCACHE_VERSION == "0.20.1"
    assert "https://get.nexte.st/0.9.150/$platform" in layer
    assert "https://github.com/astral-sh/uv/releases/download/0.11.0/$archive.tar.gz" in layer
    assert "sha256sum -c -" in layer
    assert "astral.sh/uv" not in layer
    assert "sccache@0.20.1" in layer or "v0.20.1/" in layer
    assert "/rustup/archive/1.28.2/" in layer


@pytest.mark.parametrize("kind,version", [("node", "22.16.0"), ("rust", "1.88.0"), ("python", "3.11.11")])
def test_no_manifest_compatibility(kind, version):
    snapshot = project_tools.RepositorySnapshot("org/repo", "main", SHA, "b" * 40, ())
    # Python must use a source-pinned uv release even without a tools manifest.
    # Non-Python layers without uv-tool entries still ignore unreviewed uv pins.
    uv_version = setup.DEFAULT_UV_VERSION if kind == "python" else "0.12.0"
    absent = project_tools.resolve_project_tools(
        snapshot, None, toolchain=kind, toolchain_version=version, uv_version=uv_version,
    )
    assert setup.render_layer(kind, version, "root:fixed", uv_version=uv_version,
                              project_tools=absent) == setup.render_layer(
                                  kind, version, "root:fixed", uv_version=uv_version)
    setup._verify_project_tools_image("image", absent, run=lambda *a: pytest.fail("new probe"))
