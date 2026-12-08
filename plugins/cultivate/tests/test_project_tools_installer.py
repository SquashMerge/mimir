from __future__ import annotations

import base64
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import tarfile
import threading
from types import SimpleNamespace
import zipfile

import pytest

from mimir_cultivate import project_tools_installer as installer


def npm_tool():
    return {"kind": "npm", "name": "fixture", "package": "@example/fixture",
            "version": "1.2.3", "integrity": "sha512-" + base64.b64encode(
                hashlib.sha512(b"verified tarball").digest()).decode(),
            "bin": "fixture-cli", "commands": ["fixture-cli"]}


@pytest.fixture
def npm_boundary(filesystem, monkeypatch, tmp_path):
    tool = npm_tool()
    source = tarball(tmp_path, [
        ("package/package.json", "file", json.dumps({
            "name": tool["package"], "version": tool["version"],
            "bin": {"fixture-cli": "cli.js"},
        }).encode(), 0o644),
        ("package/cli.js", "file", b"#!/usr/bin/node\n", 0o755),
    ])
    artifact = source.read_bytes()
    tool["integrity"] = "sha512-" + base64.b64encode(hashlib.sha512(artifact).digest()).decode()
    calls = []
    metadata = {"name": tool["package"], "version": tool["version"],
                "dist": {"integrity": tool["integrity"],
                         "tarball": "https://registry.npmjs.org/fixture.tgz"}}
    state = SimpleNamespace(tool=tool, metadata=metadata, calls=calls,
                            artifact=artifact, original_artifact=artifact,
                            installed_bin="cli.js", metadata_bytes=None, process=None)
    monkeypatch.setattr(installer, "_executable", lambda path: calls.append(("executable", path)))

    def open_https(host, path, timeout):
        calls.append(("fetch", host, path))
        data = ((state.metadata_bytes if state.metadata_bytes is not None
                 else json.dumps(metadata).encode()) if path.startswith("/%40")
                else state.artifact)
        return Connection(), Response(data)

    monkeypatch.setattr(installer, "_open_https", open_https)

    def run(argv, env, **kwargs):
        calls.append(("run", argv, env, kwargs))
        if state.process:
            state.process(argv, env, kwargs)
        prefix = Path(argv[argv.index("--prefix") + 1])
        package = prefix / "node_modules" / tool["package"]
        package.mkdir(parents=True)
        (package / "package.json").write_text(json.dumps({
            "name": tool["package"], "version": tool["version"],
            "bin": {"fixture-cli": state.installed_bin, "unselected": "other.js"},
        }))
        (package / "cli.js").write_text("#!/usr/bin/node\n")
        (package / "cli.js").chmod(0o755)
        (package / "other.js").write_text("unselected")
        (prefix / "package-lock.json").write_text('{"lockfileVersion":3}')
        return b""

    state.real_run = installer._run_install
    state.populate = run
    monkeypatch.setattr(installer, "_run_install", run)
    return state


def test_npm_verified_tarball_precedes_install(filesystem, npm_boundary):
    state = npm_boundary
    state.artifact = b"tampered tarball"
    with pytest.raises(installer.InstallerError, match="download digest"):
        installer.install_npm(state.tool, toolchain="node")
    assert not any(call[0] == "run" for call in state.calls)
    assert not list(filesystem.root.iterdir())
    state.artifact = state.original_artifact
    installer.install_npm(state.tool, toolchain="node")
    assert [call[0] for call in state.calls][-3:] == ["fetch", "fetch", "run"]
    assert (filesystem.alias / "fixture-cli").is_symlink()


@pytest.mark.parametrize("field,value", [
    ("name", "wrong"), ("version", "9.0.0"), ("dist", {}),
    ("dist", {"integrity": "wrong", "tarball": "https://registry.npmjs.org/a"}),
    ("dist", {"tarball": "https://private.example/a"}),
])
def test_npm_registry_metadata_policy(filesystem, npm_boundary, field, value):
    npm_boundary.metadata[field] = value
    with pytest.raises(installer.InstallerError, match="npm metadata identity"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    fetch = next(call for call in npm_boundary.calls if call[0] == "fetch")
    assert fetch[1:] == ("registry.npmjs.org", "/%40example%2Ffixture/1.2.3")
    assert not list(filesystem.root.iterdir())


@pytest.mark.parametrize("url", [
    "http://registry.npmjs.org/a", "https://other.example/a",
    "https://secret@registry.npmjs.org/a", "https://registry.npmjs.org:444/a",
])
def test_npm_registry_tarball_host_policy(filesystem, npm_boundary, url):
    npm_boundary.metadata["dist"]["tarball"] = url
    with pytest.raises(installer.InstallerError, match="https"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)


@pytest.mark.parametrize("bound", ["METADATA_LIMIT", "NPM_LIMIT"])
def test_npm_registry_response_bounds(filesystem, npm_boundary, monkeypatch, bound):
    # Responses intentionally omit Content-Length, exercising the actual reads.
    monkeypatch.setattr(installer, bound, 8)
    with pytest.raises(installer.InstallerError, match="download size"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())


def pinned_npm_artifact(state, data):
    state.artifact = data
    state.tool["integrity"] = "sha512-" + base64.b64encode(hashlib.sha512(data).digest()).decode()
    state.metadata["dist"]["integrity"] = state.tool["integrity"]


@pytest.mark.parametrize("url", [None, 42, [], {}, True])
def test_npm_registry_tarball_type_refused(filesystem, npm_boundary, url):
    npm_boundary.metadata["dist"]["tarball"] = url
    with pytest.raises(installer.InstallerError, match="npm metadata identity"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("nested", [False, True])
def test_npm_registry_duplicate_json_refused(filesystem, npm_boundary, nested):
    raw = json.dumps(npm_boundary.metadata).encode()
    if nested:
        raw = raw.replace(b'"dist": {', b'"dist": {"tarball":"https://registry.npmjs.org/a",')
    else:
        raw = raw.replace(b'"name":', b'"name":"ignored","name":', 1)
    npm_boundary.metadata_bytes = raw
    with pytest.raises(installer.InstallerError, match="metadata duplicate"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())


@pytest.mark.parametrize("data", [b"valid digest but not an archive", b"\x1f\x8bcorrupt"])
def test_npm_preflight_malformed_archive(filesystem, npm_boundary, data):
    pinned_npm_artifact(npm_boundary, data)
    with pytest.raises(installer.InstallerError, match="archive"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("bad", [
    "wrong-name", "wrong-version", "duplicate-name", "duplicate-bin", "duplicate-nested",
    "missing-bin", "bin-traversal", "bin-absolute", "missing-manifest",
    "manifest-link", "missing-file", "bin-link", "bin-hardlink", "bin-directory",
    "wrong-root", "second-root", "root-file", "traversal", "absolute", "duplicate-member",
    "escaping-link", "dangling-link", "cyclic-link", "link-parent-traversal", "fifo",
])
def test_npm_preflight_package_graph_refusals(filesystem, npm_boundary, tmp_path, bad):
    metadata = {"name": npm_boundary.tool["package"], "version": "1.2.3",
                "bin": {"fixture-cli": "cli.js"}}
    if bad == "wrong-name":
        metadata["name"] = "other"
    elif bad == "wrong-version":
        metadata["version"] = "2.0.0"
    elif bad == "missing-bin":
        metadata["bin"] = {}
    elif bad == "bin-traversal":
        metadata["bin"]["fixture-cli"] = "../cli.js"
    elif bad == "bin-absolute":
        metadata["bin"]["fixture-cli"] = "/bin/sh"
    raw = json.dumps(metadata).encode()
    if bad == "duplicate-name":
        raw = raw.replace(b'"name":', b'"name":"other","name":', 1)
    elif bad == "duplicate-bin":
        raw = raw.replace(b'"fixture-cli":', b'"fixture-cli":"other.js","fixture-cli":')
    elif bad == "duplicate-nested":
        raw = raw[:-1] + b',"unused":{"key":1,"key":2}}'
    entries = [("package/package.json", "file", raw, 0o644),
               ("package/cli.js", "file", b"#!/usr/bin/node\n", 0o755)]
    if bad == "missing-manifest":
        entries.pop(0)
    elif bad == "manifest-link":
        entries[0] = ("package/package.json", "symlink", "metadata.json", 0o777)
        entries.append(("package/metadata.json", "file", raw, 0o644))
    elif bad == "missing-file":
        entries.pop()
    elif bad in ("bin-link", "bin-hardlink"):
        entries[1] = ("package/cli.js",
                      "symlink" if bad == "bin-link" else "hardlink",
                      "other.js" if bad == "bin-link" else "package/other.js", 0o777)
        entries.append(("package/other.js", "file", b"fixture", 0o755))
    elif bad == "bin-directory":
        entries[1] = ("package/cli.js", "dir", b"", 0o755)
    elif bad == "wrong-root":
        entries = [(name.replace("package/", "other/", 1), kind, data, mode)
                   for name, kind, data, mode in entries]
    elif bad == "second-root":
        entries.append(("other/", "dir", b"", 0o755))
    elif bad == "root-file":
        entries = [("package", "file", raw, 0o644)]
    elif bad == "traversal":
        entries.append(("package/../outside", "file", b"fixture", 0o644))
    elif bad == "absolute":
        entries.append(("/outside", "file", b"fixture", 0o644))
    elif bad == "duplicate-member":
        entries.append(entries[1])
    elif bad == "escaping-link":
        entries.append(("package/link", "symlink", "../outside", 0o777))
    elif bad == "dangling-link":
        entries.append(("package/link", "symlink", "absent", 0o777))
    elif bad == "cyclic-link":
        entries.append(("package/link", "symlink", "link", 0o777))
    elif bad == "link-parent-traversal":
        entries.extend([("package/pivot", "symlink", "absent", 0o777),
                        ("package/link", "symlink", "pivot/../cli.js", 0o777)])
    elif bad == "fifo":
        entries.append(("package/fifo", "fifo", b"", 0o644))
    pinned_npm_artifact(npm_boundary, tarball(tmp_path, entries).read_bytes())
    with pytest.raises(installer.InstallerError):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("bound,value", [
    ("FILE_LIMIT", 8), ("EXPANSION_LIMIT", 900), ("MEMBER_LIMIT", 1),
])
def test_npm_preflight_expansion_bounds(filesystem, npm_boundary, monkeypatch, bound, value):
    monkeypatch.setattr(installer, bound, value)
    with pytest.raises(installer.InstallerError, match="archive"):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not any(call[0] == "run" for call in npm_boundary.calls)
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("toolchain,npm", [
    ("node", "/usr/local/bin/npm"), ("rust", "/usr/bin/npm"), ("python", "/usr/bin/npm"),
])
def test_npm_install_path_and_staging_access(filesystem, npm_boundary, monkeypatch, toolchain, npm):
    ownership = {}
    events = []
    configs_seen = []
    monkeypatch.setattr(installer.os, "chown",
                        lambda path, uid, gid, **kw: ownership.update({Path(path): (uid, gid)}))
    state = npm_boundary
    monkeypatch.setattr(installer, "_run_install", state.real_run)
    real_seal = installer.seal_payload

    def seal(root, **kwargs):
        assert events[-1] in ("retired", "sealed")
        events.append("sealed")
        return real_seal(root, **kwargs)

    monkeypatch.setattr(installer, "seal_payload", seal)

    def popen(argv, **kwargs):
        assert argv[0] == npm
        assert kwargs["user"] == kwargs["group"] == 1002
        assert kwargs["extra_groups"] == []
        assert kwargs["start_new_session"] is True and kwargs["shell"] is False
        prefix, artifact = Path(argv[3]), Path(argv[-1])
        assert prefix == filesystem.root / "fixture/npm"
        assert ownership[prefix] == (1002, 1002)
        assert stat.S_IMODE(prefix.stat().st_mode) == 0o700
        assert artifact.read_bytes() == state.original_artifact
        for directory in (artifact.parent, artifact.parent.parent):
            assert ownership[directory] == (0, 1002)
            assert stat.S_IMODE(directory.stat().st_mode) == 0o710
        assert ownership[artifact] == (0, 1002)
        assert stat.S_IMODE(artifact.stat().st_mode) == 0o640
        configs = [Path(kwargs["env"][key]) for key in
                   ("npm_config_userconfig", "npm_config_globalconfig")]
        configs_seen.extend(configs)
        assert configs[0] != configs[1]
        assert not os.path.samefile(*configs)
        for config in configs:
            assert config.parent == artifact.parent
            assert config.read_bytes() == b""
            assert ownership[config] == (0, 1002)
            assert stat.S_IMODE(config.stat().st_mode) == 0o640
        home = Path(kwargs["env"]["HOME"])
        assert home != artifact.parent and not artifact.is_relative_to(home)
        for directory in [home, *home.iterdir()]:
            assert ownership[directory] == (1002, 1002)
            assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        events.append("launched")
        state.populate(argv, kwargs["env"])
        return SimpleNamespace(wait=lambda **kw: 0, pid=123456)

    monkeypatch.setattr(installer.subprocess, "Popen", popen)
    monkeypatch.setattr(installer, "_retire", lambda p: events.append("retired"))
    installer.install_npm(state.tool, toolchain=toolchain)
    assert events == ["launched", "retired", "sealed", "sealed"]
    assert ("executable", Path(npm)) in state.calls
    assert ownership[filesystem.root / "fixture/npm"] == (0, 0)
    assert stat.S_IMODE((filesystem.root / "fixture/npm").stat().st_mode) == 0o755
    assert {p.name for p in filesystem.root.iterdir()} == {"fixture"}
    assert {p.name for p in filesystem.alias.iterdir()} == {"fixture-cli"}
    assert all(not path.exists() for path in configs_seen)


def test_npm_dependency_and_lifecycle_policy(filesystem, npm_boundary, monkeypatch):
    for key in ("NODE_OPTIONS", "NPM_CONFIG_REGISTRY", "npm_config_proxy",
                "GIT_SSH_COMMAND", "SSH_AUTH_SOCK", "HTTPS_PROXY", "NPM_TOKEN"):
        monkeypatch.setenv(key, "secret")
    installer.install_npm(npm_boundary.tool, toolchain="python")
    _, argv, env, options = next(c for c in npm_boundary.calls if c[0] == "run")
    assert argv[:-1] == [
        "/usr/bin/npm", "install", "--prefix", str(filesystem.root / "fixture/npm"),
        "--ignore-scripts", "--omit=dev", "--no-audit", "--no-fund",
        "--package-lock=true", "--registry=https://registry.npmjs.org",
    ]
    assert options == {"worker": True}
    assert set(env) == {
        "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
        "XDG_DATA_HOME", "XDG_STATE_HOME", "npm_config_cache", "npm_config_userconfig",
        "npm_config_globalconfig", "GIT_CONFIG_NOSYSTEM", "GIT_CONFIG_GLOBAL",
        "GIT_TERMINAL_PROMPT",
    }
    assert env["npm_config_userconfig"] != env["npm_config_globalconfig"]
    assert not Path(env["npm_config_userconfig"]).exists()
    assert not Path(env["npm_config_globalconfig"]).exists()
    assert env["PATH"] == installer.FIXED_PATH and env["GIT_TERMINAL_PROMPT"] == "0"
    assert not Path(env["HOME"]).exists()
    assert (filesystem.root / "fixture/npm/package-lock.json").is_file()


@pytest.mark.parametrize("selected", ["missing.js", "../other.js", "/bin/sh", "a\\b", ""])
def test_npm_bin_selection_and_escape(filesystem, npm_boundary, selected):
    npm_boundary.installed_bin = selected
    with pytest.raises((installer.InstallerError, FileNotFoundError)):
        installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("link", ["outside", "directory", "symlink"])
def test_npm_selected_bin_must_be_regular(filesystem, npm_boundary, link):
    populate = npm_boundary.populate

    def run(argv, env, **kwargs):
        populate(argv, env, **kwargs)
        package = Path(argv[3]) / "node_modules" / npm_boundary.tool["package"]
        (package / "cli.js").unlink()
        if link == "outside":
            (package / "cli.js").symlink_to("/bin/sh")
        elif link == "directory":
            (package / "cli.js").mkdir()
        else:
            (package / "cli.js").symlink_to("other.js")
    # Patch just the process boundary; production selection/audit remains real.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(installer, "_run_install", run)
        with pytest.raises(installer.InstallerError):
            installer.install_npm(npm_boundary.tool, toolchain="node")
    assert not list(filesystem.alias.iterdir())


@pytest.fixture
def rust_boundary(filesystem, monkeypatch):
    anchor = filesystem.cargo / "rustup"
    anchor.write_text("fixture rustup")
    anchor.chmod(0o755)
    calls = []
    state = SimpleNamespace(calls=calls, create=True, installed=True, after=None)

    def run(argv, env, **kwargs):
        calls.append((argv, env, kwargs))
        if argv[2] == "add":
            if state.create:
                for command in installer.RUST_PROXIES[argv[-1]]:
                    path = filesystem.cargo / command
                    if not os.path.lexists(path):
                        os.link(anchor, path)
            if state.after:
                state.after()
            return b""
        return (state.component + "-x86_64-unknown-linux-gnu\n").encode() if state.installed else b""

    monkeypatch.setattr(installer, "_run_install", run)
    return state


@pytest.mark.parametrize("component", list(installer.RUST_PROXIES))
def test_rust_component_installation_homes(filesystem, rust_boundary, component):
    state = rust_boundary
    state.component = component
    tool = {"kind": "rustup-component", "name": component, "component": component,
            "toolchain_version": "1.86.0"}
    installer.install_rust(tool, toolchain="rust", toolchain_version="1.86.0")
    assert state.calls[0][0] == [
        str(filesystem.cargo / "rustup"), "component", "add", "--toolchain", "1.86.0", component,
    ]
    assert state.calls[1][0] == [
        str(filesystem.cargo / "rustup"), "component", "list", "--installed",
        "--toolchain", "1.86.0",
    ]
    for _, env, _ in state.calls:
        assert env["RUSTUP_HOME"] == "/opt/rustup"
        assert env["CARGO_HOME"] == "/opt/cargo"
        assert env["RUSTUP_TOOLCHAIN"] == "1.86.0"
        assert not Path(env["HOME"]).exists()
    for other in ("node", "python"):
        with pytest.raises(installer.InstallerError, match="rust component"):
            installer.install_rust(tool, toolchain=other, toolchain_version="1.86.0")
    assert len(state.calls) == 2


@pytest.mark.parametrize("component", list(installer.RUST_PROXIES))
@pytest.mark.parametrize("layout", ["hardlink", "symlink", "chain"])
def test_rust_proxy_existing_hardlinks_symlinks_and_aliases(
        filesystem, rust_boundary, component, layout):
    rust_boundary.component = component
    anchor = filesystem.cargo / "rustup"
    if layout == "chain":
        (filesystem.cargo / "intermediate").symlink_to("rustup")
    before = {}
    for command in installer.RUST_PROXIES[component]:
        proxy = filesystem.cargo / command
        if layout == "hardlink":
            os.link(anchor, proxy)
        else:
            proxy.symlink_to("intermediate" if layout == "chain" else "rustup")
        alias = filesystem.alias / command
        alias.symlink_to(str(proxy))
        before[proxy] = proxy.lstat().st_ino
        before[alias] = alias.lstat().st_ino
    installer.install_rust({"kind": "rustup-component", "name": component},
                           toolchain="rust", toolchain_version="1.86.0")
    assert {p: p.lstat().st_ino for p in before} == before


@pytest.mark.parametrize("component", list(installer.RUST_PROXIES))
@pytest.mark.parametrize("bad", [
    "regular", "escape", "dangling", "cycle", "wrong-alias", "other-directory",
])
def test_rust_unrecognized_proxy_refused(filesystem, rust_boundary, component, bad):
    rust_boundary.component = component
    command = installer.RUST_PROXIES[component][0]
    proxy = filesystem.cargo / command
    if bad == "regular":
        proxy.write_text("unrelated")
        proxy.chmod(0o755)
    elif bad == "escape":
        proxy.symlink_to("/bin/sh")
    elif bad == "dangling":
        proxy.symlink_to("absent")
    elif bad == "cycle":
        proxy.symlink_to(command)
    elif bad == "wrong-alias":
        proxy.symlink_to("rustup")
        (filesystem.alias / command).symlink_to(str(filesystem.cargo / "rustup"))
    else:
        (filesystem.other / command).write_text("collision")
    with pytest.raises(installer.InstallerError):
        installer.install_rust({"kind": "rustup-component", "name": component},
                               toolchain="rust", toolchain_version="1.86.0")
    assert not rust_boundary.calls


@pytest.mark.parametrize("failure", ["missing-proxy", "uninstalled", "changed-proxy"])
def test_rust_post_install_validation(filesystem, rust_boundary, failure):
    rust_boundary.component = "clippy"
    rust_boundary.create = failure != "missing-proxy"
    rust_boundary.installed = failure != "uninstalled"
    if failure == "changed-proxy":
        def replace():
            proxy = filesystem.cargo / "cargo-clippy"
            proxy.unlink()
            proxy.write_text("not rustup")
            proxy.chmod(0o755)
        rust_boundary.after = replace
    with pytest.raises((installer.InstallerError, FileNotFoundError)):
        installer.install_rust({"kind": "rustup-component", "name": "clippy"},
                               toolchain="rust", toolchain_version="1.86.0")
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("component", list(installer.RUST_PROXIES))
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("target", [
    "missing", "regular", "escape", "wrong-target", "escape-anchor", "file-dot", "file-slash",
])
def test_rust_proxy_component_traversal_refused(filesystem, rust_boundary, component, when, target):
    rust_boundary.component = component
    command = installer.RUST_PROXIES[component][0]
    proxy = filesystem.cargo / command
    if target == "regular":
        (filesystem.cargo / "pivot").write_text("not a directory")
        (filesystem.cargo / "pivot").chmod(0o644)
    elif target in ("escape", "escape-anchor"):
        (filesystem.other / "child").mkdir(mode=0o755)
        (filesystem.cargo / "pivot").symlink_to(str(filesystem.other / "child"))
        if target == "escape-anchor":
            os.link(filesystem.cargo / "rustup", filesystem.other / "rustup")
        else:
            (filesystem.other / "rustup").write_text("wrong executable")
            (filesystem.other / "rustup").chmod(0o755)
    elif target == "wrong-target":
        directory = filesystem.cargo / "nested"
        directory.mkdir(mode=0o755)
        (directory / "child").mkdir(mode=0o755)
        (directory / "rustup").write_text("wrong executable")
        (directory / "rustup").chmod(0o755)
        (filesystem.cargo / "pivot").symlink_to("nested/child")

    def replace():
        proxy.unlink(missing_ok=True)
        if target in ("file-dot", "file-slash"):
            proxy.symlink_to("rustup/." if target == "file-dot" else "rustup/")
        else:
            proxy.symlink_to(("missing" if target == "missing" else "pivot") + "/../rustup")

    if when == "before":
        replace()
    else:
        rust_boundary.after = replace
    with pytest.raises(installer.InstallerError):
        installer.install_rust({"kind": "rustup-component", "name": component},
                               toolchain="rust", toolchain_version="1.86.0")
    assert len(rust_boundary.calls) == (0 if when == "before" else 2)
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("component", list(installer.RUST_PROXIES))
@pytest.mark.parametrize("absolute", [False, True])
def test_rust_proxy_real_contained_parent_traversal(filesystem, rust_boundary, component, absolute):
    rust_boundary.component = component
    (filesystem.cargo / "directory").mkdir(mode=0o755)
    for command in installer.RUST_PROXIES[component]:
        target = "directory/../rustup"
        if absolute:
            target = str(filesystem.cargo / target)
        (filesystem.cargo / command).symlink_to(target)
    installer.install_rust({"kind": "rustup-component", "name": component},
                           toolchain="rust", toolchain_version="1.86.0")
    assert len(rust_boundary.calls) == 2
    for command in installer.RUST_PROXIES[component]:
        assert (filesystem.alias / command).is_symlink()


def uv_tool():
    return {"kind": "uv-tool", "name": "python-fixture", "package": "fixture",
            "version": "1.2.0", "hashes": ["sha256:" + "a" * 64],
            "dependency": [{"package": "dependency", "version": "2.0",
                            "hashes": ["sha256:" + "b" * 64, "sha256:" + "c" * 64]}],
            "bin": "fixture-cli", "commands": ["fixture-cli"],
            "interpreter": "/usr/local/bin/python"}


@pytest.fixture
def uv_boundary(filesystem, monkeypatch):
    calls = []
    # CI hosts need not have the deployment image's /usr/local/bin/python.
    # Keep real link validation and the isolated metadata subprocess, but bind
    # both to this fixture's image entry point and the running interpreter.
    image_python = filesystem.root.parent / "image-python"
    image_python.symlink_to(Path(sys.executable).resolve(strict=True))
    monkeypatch.setattr(installer, "IMAGE_PYTHON", image_python)
    tool = uv_tool()
    tool["interpreter"] = str(image_python)
    state = SimpleNamespace(tool=tool, calls=calls, real_metadata=False,
                            distributions=[
                                {"name": "fixture", "version": "1.2.0",
                                 "scripts": {"fixture-cli": "fixture.cli:main"}},
                                {"name": "dependency", "version": "2.0", "scripts": {}},
                            ])
    real_run = installer._run_install
    monkeypatch.setattr(installer, "_executable", lambda path: calls.append(("executable", path)))

    def run(argv, env, **kwargs):
        calls.append(("run", argv, env, kwargs))
        venv = filesystem.root / tool["name"] / "venv"
        if "venv" in argv:
            cache = Path(env["UV_CACHE_DIR"])
            assert cache.is_relative_to(Path(env["HOME"]))
            assert stat.S_IMODE(cache.stat().st_mode) == 0o700
            assert not list(cache.iterdir())
            (venv / "bin").mkdir(parents=True)
            (venv / "bin/python").symlink_to(installer.IMAGE_PYTHON)
        elif "pip" in argv:
            script = venv / "bin/fixture-cli"
            script.write_text("#!" + str(venv / "bin/python") + "\n")
            script.chmod(0o755)
        else:
            if state.real_metadata:
                return real_run(argv, env, **kwargs)
            return json.dumps(state.distributions).encode()
        return b""

    monkeypatch.setattr(installer, "_run_install", run)
    return state


def test_uv_typed_requirements():
    assert installer.uv_requirements(uv_tool()) == (
        "dependency==2.0 --hash=sha256:" + "b" * 64 + " --hash=sha256:" + "c" * 64
        + "\nfixture==1.2.0 --hash=sha256:" + "a" * 64 + "\n"
    )


@pytest.mark.parametrize("field,value", [
    ("package", "fixture --index-url evil"), ("package", "Fixture"),
    ("version", "1.0; python_version>'3'"), ("version", ">=1.0"), ("version", "https://evil"),
    ("hashes", []), ("hashes", ["sha256:bad"]), ("hashes", ["sha512:" + "a" * 64]),
    ("hashes", ["sha256:" + "a" * 64] * 2),
    ("dependency", [{"package": "fixture", "version": "1.2.0",
                     "hashes": ["sha256:" + "a" * 64]}]),
])
def test_uv_typed_requirements_refusals(field, value):
    tool = uv_tool()
    tool[field] = value
    with pytest.raises(installer.InstallerError, match="uv requirements"):
        installer.uv_requirements(tool)


def test_uv_final_path_and_interpreter(filesystem, uv_boundary):
    installer.install_uv(uv_boundary.tool, uv_version="0.11.0")
    root = filesystem.root / "python-fixture"
    image_python = Path(uv_boundary.tool["interpreter"])
    assert image_python.is_symlink()
    assert image_python.resolve(strict=True) == Path(sys.executable).resolve(strict=True)
    assert os.readlink(root / "venv/bin/python") == str(image_python)
    calls = [call for call in uv_boundary.calls if call[0] == "run"]
    prefix = ["/usr/local/bin/uv", "--no-config", "--no-python-downloads", "--no-preview"]
    assert calls[0][1] == [
        *prefix, "venv", "--no-project", "--no-relocatable", "--python",
        uv_boundary.tool["interpreter"], str(root / "venv"),
    ]
    assert calls[1][1] == [
        *prefix, "pip", "install", "--python", str(root / "venv/bin/python"),
        "--require-hashes", "--only-binary", ":all:", "--default-index",
        "https://pypi.org/simple", "--requirements", str(root / "requirements.txt"),
    ]
    assert calls[2][1] == [
        str(root / "venv/bin/python"), "-I", "-S", "-c", installer.UV_METADATA, str(root / "venv"),
    ]
    assert (root / "venv/bin/fixture-cli").read_text().startswith("#!" + str(root / "venv"))
    assert (filesystem.alias / "fixture-cli").resolve() == root / "venv/bin/fixture-cli"
    assert {p.name for p in filesystem.alias.iterdir()} == {"fixture-cli"}


def test_uv_hash_wheel_and_environment_policy(filesystem, uv_boundary, monkeypatch):
    for key in ("UV_CONFIG_FILE", "UV_INDEX", "PIP_INDEX_URL", "PYTHONPATH", "VIRTUAL_ENV",
                "HTTPS_PROXY", "UV_OVERRIDE", "UV_CONSTRAINT"):
        monkeypatch.setenv(key, "secret")
    installer.install_uv(uv_boundary.tool, uv_version="0.11.0")
    calls = [c for c in uv_boundary.calls if c[0] == "run"]
    env = calls[0][2]
    assert set(env) == {"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "XDG_CONFIG_HOME",
                        "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "UV_CACHE_DIR"}
    assert all(c[2] == env for c in calls)
    assert not Path(env["UV_CACHE_DIR"]).exists()
    assert not Path(env["HOME"]).exists()
    assert env["PATH"] == installer.FIXED_PATH
    assert "--no-deps" not in calls[1][1] and "--no-build" not in calls[1][1]
    assert (filesystem.root / "python-fixture/requirements.txt").read_text() == (
        installer.uv_requirements(uv_boundary.tool))
    before = len(uv_boundary.calls)
    with pytest.raises(installer.InstallerError, match="uv compatibility"):
        installer.install_uv(uv_boundary.tool, uv_version="0.12.0")
    assert len(uv_boundary.calls) == before


@pytest.mark.parametrize("bad", ["missing", "extra", "duplicate", "version", "entry"])
def test_uv_installed_metadata_refusals(filesystem, uv_boundary, bad):
    distributions = uv_boundary.distributions
    if bad == "missing":
        distributions.pop()
    elif bad == "extra":
        distributions.append({"name": "undeclared", "version": "1", "scripts": {}})
    elif bad == "duplicate":
        distributions.append(distributions[0])
    elif bad == "version":
        distributions[0]["version"] = "9"
    else:
        distributions[0]["scripts"]["fixture-cli"] = "os:system('bad')"
    with pytest.raises(installer.InstallerError):
        installer.install_uv(uv_boundary.tool, uv_version="0.11.0")
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


def test_uv_metadata_discovery_does_not_execute_package_code(filesystem, uv_boundary, monkeypatch):
    # Only the isolated stdlib metadata reader is real; both uv calls are fakes.
    uv_boundary.real_metadata = True
    marker = filesystem.root / "executed"
    populate = installer._run_install

    def run(argv, env, **kwargs):
        result = populate(argv, env, **kwargs)
        if "pip" in argv:
            root = filesystem.root / "python-fixture/venv"
            site = root / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
            site.mkdir(parents=True)
            for package, version in (("fixture", "1.2.0"), ("dependency", "2.0")):
                dist = site / f"{package}-{version}.dist-info"
                dist.mkdir()
                (dist / "METADATA").write_text(f"Name: {package}\nVersion: {version}\n")
                (dist / "entry_points.txt").write_text(
                    "[console_scripts]\nfixture-cli = fixture.cli:main\n")
                (site / f"{package}.py").write_text(
                    f"open({str(marker)!r}, 'w').write('imported')\nraise RuntimeError('import')\n")
            (site / "malicious.pth").write_text(
                f"import pathlib; pathlib.Path({str(marker)!r}).write_text('pth')\n")
        return result

    monkeypatch.setattr(installer, "_run_install", run)
    installer.install_uv(uv_boundary.tool, uv_version="0.11.0")
    assert not marker.exists()
    assert (filesystem.alias / "fixture-cli").is_symlink()


@pytest.mark.parametrize("kind", ["npm", "uv-tool"])
@pytest.mark.parametrize("length", [129, 214])
def test_package_logical_name_install_and_named_probe(
        filesystem, npm_boundary, uv_boundary, monkeypatch, kind, length):
    tool = npm_boundary.tool if kind == "npm" else uv_boundary.tool
    tool["name"] = "a" * length
    if kind == "npm":
        monkeypatch.setattr(installer, "_run_install", npm_boundary.populate)
    installer.install({"tools": [tool], "toolchain": "python", "toolchain_version": "3.12.0",
                       "uv_version": "0.11.0"})
    private = filesystem.root / tool["name"] / "bin" / tool["bin"]
    alias = filesystem.alias / tool["bin"]
    assert private.is_symlink() and alias.resolve() == private.resolve()
    monkeypatch.setattr(installer.os, "getuid", lambda: 1002)
    monkeypatch.setattr(installer.os, "getgid", lambda: 1002)
    launched = []

    def popen(argv, **kwargs):
        launched.append(argv)
        return SimpleNamespace(wait=lambda **kw: 17)

    monkeypatch.setattr(installer.subprocess, "Popen", popen)
    monkeypatch.setattr(installer, "_retire", lambda process: None)
    assert installer.probe({"tools": [{
        "name": tool["name"], "prefix": [str(alias)], "target": str(private),
        "version_args": ["--version"],
    }]}) == {"name": tool["name"], "reason": "exit"}
    assert launched == [[str(alias), "--version"]]


@pytest.mark.parametrize("kind", ["npm", "uv-tool"])
@pytest.mark.parametrize("name", ["a" * 215, "with+plus", "Uppercase", "../escape"])
def test_package_logical_name_refusals(filesystem, npm_boundary, uv_boundary, kind, name):
    tool = npm_boundary.tool if kind == "npm" else uv_boundary.tool
    tool["name"] = name
    with pytest.raises(installer.InstallerError, match="logical name policy"):
        installer.install({"tools": [tool], "toolchain": "python", "uv_version": "0.11.0"})
    with pytest.raises(installer.InstallerError, match="logical name policy"):
        installer._tool_root(tool)
    with pytest.raises(installer.InstallerError, match="logical name policy"):
        installer.probe({"tools": [{"name": name, "prefix": ["fixture-cli"]}]})
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("kind", ["npm", "uv-tool", "archive"])
def test_logical_names_do_not_expand_command_limit(filesystem, kind):
    tool = {"kind": kind, "name": "a" * 128, "commands": ["a" * 128]}
    installer.check_collisions([tool])
    tool["commands"] = ["a" * 129]
    if kind == "archive":
        tool["name"] = tool["commands"][0]
    with pytest.raises(installer.InstallerError, match="command policy"):
        installer.check_collisions([tool])


@pytest.mark.parametrize("failure", ["timeout", "exit"])
def test_package_process_retired_before_failure(monkeypatch, failure):
    events = []

    def wait(**kwargs):
        events.append("wait")
        if failure == "timeout":
            raise subprocess.TimeoutExpired("fixture", 120)
        return 17

    def popen(argv, **kwargs):
        assert kwargs["shell"] is False and kwargs["start_new_session"] is True
        return SimpleNamespace(wait=wait)

    monkeypatch.setattr(installer.subprocess, "Popen", popen)
    monkeypatch.setattr(installer, "_retire", lambda process: events.append("retired"))
    with pytest.raises(installer.InstallerError, match="install " + failure):
        installer._run_install(["/fixture"], {"PATH": installer.FIXED_PATH})
    assert events == ["wait", "retired"]


@pytest.mark.parametrize("adapter,toolchain", [
    ("npm", "node"), ("npm", "rust"), ("npm", "python"), ("uv", "python"),
])
def test_package_process_failure_cleans_staging(filesystem, monkeypatch, adapter, toolchain,
                                               npm_boundary, uv_boundary):
    configs = []

    def fail(*args, **kwargs):
        if adapter == "npm":
            configs.extend(Path(args[1][key]) for key in
                           ("npm_config_userconfig", "npm_config_globalconfig"))
        raise installer.InstallerError("install exit")

    monkeypatch.setattr(installer, "_run_install", fail)
    with pytest.raises(installer.InstallerError, match="install exit"):
        if adapter == "npm":
            installer.install_npm(npm_boundary.tool, toolchain=toolchain)
        else:
            installer.install_uv(uv_boundary.tool, uv_version="0.11.0")
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())
    assert all(not path.exists() for path in configs)


@pytest.mark.parametrize("bad", [
    "writable-file", "writable-parent", "private-parent", "dangling", "cycle",
])
def test_package_manager_executable_chain(filesystem, monkeypatch, bad):
    root = filesystem.other
    walk = installer._walk_links

    def fixture_hops(path):
        target, hops = walk(path)
        # Ancestors outside this fixture are the image's immutable directories,
        # not pytest's private directory layout.
        return target, [(hop, info) for hop, info in hops if hop.is_relative_to(root)]

    monkeypatch.setattr(installer, "_walk_links", fixture_hops)
    target = root / "manager"
    target.write_text("fixture executable")
    target.chmod(0o755)
    intermediate = root / "intermediate"
    intermediate.symlink_to("manager")
    command = root / "npm"
    command.symlink_to("intermediate")
    installer._executable(command)
    if bad == "writable-file":
        target.chmod(0o777)
    elif bad == "writable-parent":
        root.chmod(0o777)
    elif bad == "private-parent":
        root.chmod(0o700)
    elif bad == "dangling":
        target.unlink()
    else:
        intermediate.unlink()
        intermediate.symlink_to("npm")
    with pytest.raises((installer.InstallerError, OSError)):
        installer._executable(command)


def test_install_dispatch_normalized_payload(filesystem, monkeypatch):
    tools = [npm_tool(), uv_tool(), {"kind": "rustup-component", "name": "clippy",
                                    "toolchain_version": "1.86.0"},
             {"kind": "archive", "name": "archive-fixture", "bin": "."}]
    tools[1].update(bin="python-cli", commands=["python-cli"])
    # Each adapter receives the original normalized object; unrelated provenance
    # is never interpreted as installation instructions.
    seen = []
    for name in ("archive", "npm", "uv", "rust"):
        monkeypatch.setattr(installer, "install_" + name,
                            lambda tool, _name=name, **kw: seen.append((_name, tool, kw)))
    installer.install({"tools": tools, "toolchain": "rust", "toolchain_version": "1.86.0",
                       "uv_version": "0.11.0", "repository": "owner/repository",
                       "sha256": "f" * 64})
    assert seen == [
        ("npm", tools[0], {"toolchain": "rust"}),
        ("uv", tools[1], {"uv_version": "0.11.0"}),
        ("rust", tools[2], {"toolchain": "rust", "toolchain_version": "1.86.0"}),
        ("archive", tools[3], {}),
    ]


@pytest.mark.parametrize("kind", ["uv-tool", "rustup-component"])
def test_install_incompatible_packages_refused_before_writes(filesystem, kind, monkeypatch):
    tools = [{"kind": "archive", "name": "first", "bin": "."},
             uv_tool() if kind == "uv-tool" else {"kind": kind, "name": "clippy"}]
    calls = []
    monkeypatch.setattr(installer, "install_archive", lambda tool: calls.append(tool))
    with pytest.raises(installer.InstallerError):
        installer.install({"tools": tools, "toolchain": "node", "toolchain_version": "22.0.0",
                           "uv_version": "0.12.0"})
    assert not calls
    assert not list(filesystem.root.iterdir())


@pytest.fixture
def filesystem(tmp_path, monkeypatch):
    """Control ownership/ancestor edges, not extraction or link validation."""
    monkeypatch.setattr(installer, "_ancestors", lambda path: None)
    monkeypatch.setattr(installer.os, "chown", lambda *args, **kwargs: None)
    real_lstat = Path.lstat

    def owned(path):
        info = real_lstat(path)
        return SimpleNamespace(st_uid=0, st_gid=0, st_mode=info.st_mode,
                               st_dev=info.st_dev, st_ino=info.st_ino, st_nlink=info.st_nlink)

    monkeypatch.setattr(Path, "lstat", owned)
    root = tmp_path / "tools"
    root.mkdir()
    alias = tmp_path / "aliases"
    alias.mkdir()
    cargo = tmp_path / "cargo"
    cargo.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    for directory in (root, alias, cargo, other):
        directory.chmod(0o755)
    monkeypatch.setattr(installer, "TOOLS_ROOT", root)
    monkeypatch.setattr(installer, "ALIAS_DIR", alias)
    monkeypatch.setattr(installer, "CARGO_BIN", cargo)
    monkeypatch.setattr(installer, "COLLISION_DIRS", (alias, cargo, other))
    return SimpleNamespace(root=root, alias=alias, cargo=cargo, other=other)


def tarball(tmp_path, entries):
    result = tmp_path / "fixture.tgz"
    with tarfile.open(result, "w:gz") as archive:
        for name, kind, data, mode in entries:
            entry = tarfile.TarInfo(name)
            entry.mode = mode
            if kind == "file":
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
            else:
                entry.type = {"dir": tarfile.DIRTYPE, "symlink": tarfile.SYMTYPE,
                              "hardlink": tarfile.LNKTYPE, "fifo": tarfile.FIFOTYPE}[kind]
                if kind in ("symlink", "hardlink"):
                    entry.linkname = data
                archive.addfile(entry)
    return result


def zipped(tmp_path, entries):
    result = tmp_path / "fixture.zip"
    with zipfile.ZipFile(result, "w") as archive:
        for name, kind, data, mode in entries:
            entry = zipfile.ZipInfo(name)
            entry.create_system = 3
            entry.external_attr = ({"file": stat.S_IFREG, "symlink": stat.S_IFLNK,
                                    "dir": stat.S_IFDIR, "fifo": stat.S_IFIFO}[kind] | mode) << 16
            archive.writestr(entry, data)
    return result


def artifact_transport(monkeypatch, source):
    """Keep the production digest/streaming boundary, replacing only HTTPS IO."""
    def open_https(host, path, timeout):
        return Connection(), Response(source.read_bytes())
    monkeypatch.setattr(installer, "_open_https", open_https)


class Connection:
    sock = None

    def close(self):
        pass


class Response(io.BytesIO):
    def __init__(self, data=b"", status=200, headers=None):
        super().__init__(data)
        self.status = status
        self.headers = headers or {}

    def getheader(self, name):
        return self.headers.get(name)


def archive_tool(source, **updates):
    return {"kind": "archive", "name": "fixture", "url": "https://releases.example/file",
            "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
             "bin": ".", **updates}


@pytest.mark.parametrize("state", ["verified", "tampered", "missing"])
def test_archive_installs_offline_asset(filesystem, tmp_path, monkeypatch, state):
    content = b"offline bytes"
    digest = hashlib.sha256(content).hexdigest()
    source = tmp_path / f"project_tools_asset_{digest}.bin"
    if state != "missing":
        source.write_bytes(content if state == "verified" else b"tampered bytes")
    tool = {"kind": "archive", "name": "fixture", "bin": ".", "sha256": digest, "offline": True}
    monkeypatch.setattr(installer, "_download_https", lambda *a, **kw: pytest.fail("unexpected download"))
    payload = {"tools": [tool]}

    if state == "verified":
        installer.install(payload, asset_directory=tmp_path)
        assert (filesystem.alias / "fixture").read_bytes() == content
    else:
        error = FileNotFoundError if state == "missing" else installer.InstallerError
        with pytest.raises(error):
            installer.install(payload, asset_directory=tmp_path)
        assert not list(filesystem.root.iterdir())
        assert not list(filesystem.alias.iterdir())


@pytest.mark.parametrize("address", [
    "127.0.0.1", "10.0.0.1", "169.254.169.254", "192.168.1.1",
    "0.0.0.0", "224.0.0.1", "::1", "fc00::1", "fe80::1", "::ffff:127.0.0.1",
])
def test_https_address_policy(address, monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (socket.AF_INET6 if ":" in address else socket.AF_INET, socket.SOCK_STREAM,
         6, "", (address, 443))])
    with pytest.raises(installer.InstallerError, match="address policy"):
        installer._public_addresses("example.org")


def test_https_address_policy_bound_tls(monkeypatch):
    events = []

    class Socket:
        def settimeout(self, value):
            events.append(("timeout", value))

        def connect(self, value):
            events.append(("connect", value))

        def close(self):
            events.append(("close",))

        def do_handshake(self):
            events.append(("handshake",))

    class Context:
        verify_mode = installer.ssl.CERT_REQUIRED
        check_hostname = True

        def wrap_socket(self, raw, *, server_hostname, do_handshake_on_connect):
            assert do_handshake_on_connect is False
            events.append(("tls", server_hostname))
            return raw

    monkeypatch.setattr(socket, "socket", lambda *a: Socket())
    monkeypatch.setattr(installer.ssl, "create_default_context", lambda: Context())
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: pytest.fail("second DNS"))
    connection = installer._BoundHTTPSConnection("example.org", (socket.AF_INET, ("8.8.8.8", 443)), 15)
    connection.connect()
    assert ("connect", ("8.8.8.8", 443)) in events
    assert ("tls", "example.org") in events


@pytest.mark.parametrize("url", [
    "http://example.org/a", "https://user:secret@example.org/a", "https://example.org:444/a",
    "https://example.org/a#secret", "https://example.org/a\nx", "https://exa_mple.org",
    "https://example.org\\evil/a", "https://[::1]/",
])
def test_redirect_policy(url, tmp_path, monkeypatch):
    calls = []

    def opened(host, path, timeout):
        calls.append(host)
        return Connection(), Response(status=302, headers={"Location": url})

    monkeypatch.setattr(installer, "_open_https", opened)
    with pytest.raises(installer.InstallerError):
        installer._download_https("https://example.org/start", tmp_path / "out")
    assert calls == ["example.org"]
    assert not list(tmp_path.iterdir())


def test_redirect_policy_limit_and_registry(tmp_path, monkeypatch):
    calls = []

    def opened(host, path, timeout):
        calls.append(host)
        return Connection(), Response(status=307, headers={"Location": "/again?secret=hidden"})

    monkeypatch.setattr(installer, "_open_https", opened)
    with pytest.raises(installer.InstallerError, match="redirect policy"):
        installer._download_https("https://example.org/start", tmp_path / "out")
    assert len(calls) == 6
    with pytest.raises(installer.InstallerError, match="host policy"):
        installer._download_https("https://example.org/start", tmp_path / "out",
                                  allowed_host="registry.npmjs.org")
    assert len(calls) == 6
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("headers,data,limit,digest,reason", [
    ({}, b"large", 4, None, "size"),
    ({"Content-Length": "5"}, b"x", 4, None, "size"),
    ({"Content-Length": "4"}, b"x", 4, None, "incomplete"),
    ({"Content-Length": "secret"}, b"x", 4, None, "size"),
    ({}, b"x", 4, "0" * 64, "digest"),
])
def test_download_bounds_and_digest_order(tmp_path, monkeypatch, headers, data, limit, digest, reason):
    monkeypatch.setattr(installer, "_open_https", lambda *a:
                        (Connection(), Response(data, headers=headers)))
    with pytest.raises(installer.InstallerError, match=reason):
        installer._download_https("https://example.org/file", tmp_path / "out",
                                  limit=limit, digest=digest)
    assert not list(tmp_path.iterdir())


def test_download_bounds_and_digest_order_deadline(tmp_path, monkeypatch):
    ticks = iter((0, 1, 1, 121))
    monkeypatch.setattr(installer.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(installer, "_open_https", lambda *a: (Connection(), Response(b"x")))
    with pytest.raises(installer.InstallerError, match="timeout"):
        installer._download_https("https://example.org/file", tmp_path / "out")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("changes,data,success", [
    ({}, b"\x7fELFsynthetic", True),
    ({}, b"PKexplicit raw, never extracted", True),
    ({"strip_components": 1}, b"x", False),
    ({"strip_components": True}, b"x", False),
    ({}, b"", False),
    ({"sha256": "0" * 64}, b"x", False),
    ({"sha256": None}, b"x", False),
])
def test_raw_binary_file_itself_and_strip(tmp_path, monkeypatch, filesystem, changes, data, success):
    source = tmp_path / "download"
    source.write_bytes(data)
    artifact_transport(monkeypatch, source)
    tool = archive_tool(source, **changes)
    if success:
        installer.install({"tools": [tool]})
        target = filesystem.root / "fixture/payload/fixture"
        assert target.read_bytes() == data
        assert stat.S_IMODE(target.stat().st_mode) == 0o755
        assert (filesystem.alias / "fixture").resolve() == target
        assert list(filesystem.alias.iterdir()) == [filesystem.alias / "fixture"]
    else:
        with pytest.raises(installer.InstallerError):
            installer.install({"tools": [tool]})
        assert list(filesystem.root.iterdir()) == []
        assert list(filesystem.alias.iterdir()) == []


@pytest.mark.parametrize("name,kind", [
    ("/absolute", "file"), ("../outside", "file"), ("a/../b", "file"),
    ("a//b", "file"), ("././b", "file"), ("C:/a", "file"),
    ("a\\b", "file"), ("a/\nb", "file"), ("a/" * 33 + "b", "file"),
    ("x" * 1025, "file"), ("fifo", "fifo"),
])
@pytest.mark.parametrize("format", ["tar", "zip"])
def test_archive_member_refusals(tmp_path, filesystem, name, kind, format):
    entries = [("bin", "file", b"ok", 0o755), (name, kind, b"bad", 0o644)]
    source = (tarball if format == "tar" else zipped)(tmp_path, entries)
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


@pytest.mark.parametrize("entries,strip", [
    ([("bin", "file", b"x", 0o755), ("bin", "file", b"y", 0o755)], 0),
    ([("bin", "file", b"x", 0o755), ("bin/child", "file", b"y", 0o644)], 0),
    ([("root", "file", b"x", 0o755)], 1),
    ([("a/bin", "file", b"x", 0o755), ("b/bin", "file", b"y", 0o755)], 1),
])
def test_archive_member_refusals_duplicates_and_strip(tmp_path, filesystem, entries, strip):
    source = tarball(tmp_path, entries)
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin", strip_components=strip)
    assert not list(filesystem.root.iterdir())


@pytest.mark.parametrize("format", ["tar", "zip"])
@pytest.mark.parametrize("limit,value", [("MEMBER_LIMIT", 1), ("FILE_LIMIT", 1),
                                        ("EXPANSION_LIMIT", 10)])
def test_archive_member_refusals_bounds(tmp_path, filesystem, monkeypatch, limit, value, format):
    source = (tarball if format == "tar" else zipped)(
        tmp_path, [("bin", "file", b"xx", 0o755), ("extra", "file", b"x", 0o644)])
    monkeypatch.setattr(installer, limit, value)
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


BAD_GRAPHS = [
    [("link", "symlink", "/outside", 0o777)],
    [("link", "symlink", "../outside", 0o777)],
    [("link", "symlink", "missing", 0o777)],
    [("a", "symlink", "b", 0o777), ("b", "symlink", "a", 0o777)],
    [("dir/", "dir", b"", 0o755), ("dir/back", "symlink", "..", 0o777)],
    [("dir/", "dir", b"", 0o755), ("dir/back", "symlink", "../dir", 0o777)],
    [("link", "symlink", "real", 0o777), ("real/", "dir", b"", 0o755),
     ("link/write", "file", b"unsafe", 0o644)],
    [("a", "symlink", "b", 0o777), ("b", "symlink", "C:/outside", 0o777)],
    [("a", "symlink", "b\\outside", 0o777)],
]


@pytest.mark.parametrize("entries", BAD_GRAPHS)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("format", ["tar", "zip"])
def test_archive_link_graph_refusals(tmp_path, monkeypatch, filesystem, entries, reverse, format):
    outside = tmp_path / "outside"
    outside.write_bytes(b"unchanged")
    ordered = list(reversed(entries)) if reverse else entries
    source = (tarball if format == "tar" else zipped)(
        tmp_path, [("bin", "file", b"ok", 0o755), *ordered])
    artifact_transport(monkeypatch, source)
    with pytest.raises(installer.InstallerError):
        installer.install({"tools": [archive_tool(source, bin="bin")]})
    assert outside.read_bytes() == b"unchanged"
    assert list(filesystem.root.iterdir()) == []
    assert list(filesystem.alias.iterdir()) == []


@pytest.mark.parametrize("extra", [
    [("link", "hardlink", "missing", 0o644)],
    [("dir/", "dir", b"", 0o755), ("link", "hardlink", "dir", 0o644)],
    [("sym", "symlink", "bin", 0o777), ("link", "hardlink", "sym", 0o644)],
    [("link", "hardlink", "other", 0o644), ("other", "hardlink", "link", 0o644)],
])
def test_archive_link_graph_refusals_hardlinks(tmp_path, filesystem, extra):
    source = tarball(tmp_path, [("bin", "file", b"x", 0o755), *extra])
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


def test_archive_link_graph_refusals_cross_strip_and_hop_limit(tmp_path, filesystem):
    source = tarball(tmp_path, [
        ("root/bin", "file", b"x", 0o755),
        ("root/link", "symlink", "../other/bin", 0o777),
    ])
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin", strip_components=1)
    source = tarball(tmp_path, [
        ("bin", "file", b"x", 0o755),
        *[(f"link{i}", "symlink", f"link{i+1}" if i < 40 else "bin", 0o777)
          for i in range(41)],
    ])
    with pytest.raises(installer.InstallerError):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


def test_jdk_layout_links_and_resources(tmp_path, monkeypatch, filesystem):
    command = b"""#!/usr/bin/python3
from pathlib import Path
root = Path(__file__).resolve().parent.parent
assert (root / 'lib/modules').read_bytes() == b'modules'
assert (root / 'lib/server/libjvm.so').read_bytes() == b'jvm'
assert (root / 'conf/security/java.security').read_bytes() == b'security'
assert (root / 'lib/server-alias/libjvm.so').read_bytes() == b'jvm'
assert (root / 'include/jni-copy.h').read_bytes() == b'jni'
"""
    source = tarball(tmp_path, [
        ("jdk-21/", "dir", b"", 0o755),
        ("jdk-21/bin/java", "symlink", "../libexec/java", 0o777),
        ("jdk-21/include/jni-copy.h", "hardlink", "jdk-21/include/jni.h", 0o644),
        ("jdk-21/libexec/java", "file", command, 0o755),
        ("jdk-21/lib/modules", "file", b"modules", 0o644),
        ("jdk-21/lib/server/libjvm.so", "file", b"jvm", 0o644),
        ("jdk-21/lib/security/java.security", "file", b"security", 0o644),
        ("jdk-21/conf/security/java.security", "symlink", "../../lib/security/java.security", 0o777),
        ("jdk-21/lib/server-alias", "symlink", "server", 0o777),
        ("jdk-21/include/jni.h", "file", b"jni", 0o644),
    ])
    artifact_transport(monkeypatch, source)
    installer.install({"tools": [archive_tool(source, bin="bin/java", strip_components=1)]})
    target = filesystem.alias / "fixture"
    # This is a tiny fixture program, not installed vendor code or a root install hook.
    subprocess.run(["/usr/bin/python3", str(target), "-version"], check=True,
                   env={"PATH": installer.FIXED_PATH}, stdin=subprocess.DEVNULL,
                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    payload = filesystem.root / "fixture/payload"
    assert (payload / "include/jni.h").stat().st_ino == (payload / "include/jni-copy.h").stat().st_ino
    assert os.readlink(payload / "bin/java") == "../libexec/java"


@pytest.mark.parametrize("format", ["tar", "zip"])
def test_archive_layout_modes_and_bin(tmp_path, filesystem, format):
    source = (tarball if format == "tar" else zipped)(tmp_path, [
        ("./root/bin/tool", "symlink", "../lib/tool", 0o777),
        ("root/lib/tool", "file", b"executable", 0o6666),
        ("root/data/resource", "file", b"resource", 0o6666),
    ])
    selected = installer.extract_archive(source, filesystem.root / "payload",
                                         bin="bin/tool", strip_components=1)
    assert selected.read_bytes() == b"executable"
    assert stat.S_IMODE(selected.stat().st_mode) == 0o755
    assert stat.S_IMODE((filesystem.root / "payload/data/resource").stat().st_mode) == 0o644
    assert stat.S_IMODE(selected.parent.stat().st_mode) == 0o755


@pytest.mark.parametrize("command", """
bash sh env python python3 pip pip3 uv uvx node npm npx corepack rustup rustc cargo
rustdoc rust-gdb rust-gdbgui rust-lldb cargo-fmt rustfmt cargo-clippy clippy-driver
rust-analyzer cargo-miri miri cargo-nextest sccache playwright opencode codex claude
chainlink gh factory feature-factory mimir
""".split())
def test_alias_collisions_and_rust_exception_reserved(filesystem, command):
    with pytest.raises(installer.InstallerError, match="collision"):
        installer.check_collisions([{"kind": "archive", "name": command}])


def test_alias_collisions_and_rust_exception(filesystem):
    tool = {"kind": "archive", "name": "fixture"}
    broken = filesystem.other / "fixture"
    broken.symlink_to("absent")
    with pytest.raises(installer.InstallerError, match="collision"):
        installer.check_collisions([tool])
    broken.unlink()
    with pytest.raises(installer.InstallerError, match="collision"):
        installer.check_collisions([tool, tool])
    anchor = filesystem.cargo / "rustup"
    anchor.write_bytes(b"rustup")
    anchor.chmod(0o755)
    for component, proxies in installer.RUST_PROXIES.items():
        for index, command in enumerate(proxies):
            proxy = filesystem.cargo / command
            if index % 2:
                proxy.symlink_to("rustup")
            else:
                os.link(anchor, proxy)
            (filesystem.alias / command).symlink_to(str(proxy))
        installer.check_collisions([{"kind": "rustup-component", "name": component}])
        for command in proxies:
            unexpected = filesystem.other / command
            unexpected.write_bytes(b"unrelated")
            with pytest.raises(installer.InstallerError):
                installer.check_collisions([{"kind": "rustup-component", "name": component}])
            unexpected.unlink()
        for command in proxies:
            (filesystem.cargo / command).unlink()
            (filesystem.alias / command).unlink()


@pytest.mark.parametrize("target", ["missing", "../outside", "cargo-fmt"])
def test_alias_collisions_and_rust_exception_bad_proxy(filesystem, target):
    (filesystem.cargo / "rustup").write_bytes(b"anchor")
    (filesystem.cargo / "rustup").chmod(0o755)
    (filesystem.cargo / "cargo-fmt").symlink_to(target)
    with pytest.raises(installer.InstallerError):
        installer.check_collisions([{"kind": "rustup-component", "name": "rustfmt"}])


def test_payload_ownership_modes_and_links(tmp_path, filesystem, monkeypatch):
    payload = filesystem.root / "payload"
    payload.mkdir()
    (payload / "data").write_bytes(b"resource")
    (payload / "data").chmod(0o6777)
    (payload / "link").symlink_to("data")
    calls = []
    monkeypatch.setattr(installer.os, "chown", lambda path, uid, gid, **kw:
                        calls.append((Path(path), uid, gid, kw)))
    installer.seal_payload(payload)
    assert stat.S_IMODE((payload / "data").stat().st_mode) == 0o755
    assert (payload / "link", 0, 0, {"follow_symlinks": False}) in calls
    (payload / "link").unlink()
    outside = tmp_path / "outside"
    outside.write_bytes(b"do not change")
    outside.chmod(0o600)
    (payload / "link").symlink_to(outside)
    calls.clear()
    with pytest.raises(installer.InstallerError, match="links"):
        installer.seal_payload(payload)
    assert calls == []
    assert outside.read_bytes() == b"do not change"
    assert stat.S_IMODE(outside.stat().st_mode) == 0o600
    (payload / "link").unlink()
    os.mkfifo(payload / "fifo")
    with pytest.raises(installer.InstallerError, match="type"):
        installer.seal_payload(payload)


@pytest.mark.parametrize("uid,gid,failure", [(0, 0, "uid"), (1002, 0, "uid"),
                                           (1002, 1002, None)])
@pytest.mark.parametrize("process_result", ["ok", "exit", "timeout"])
def test_worker_probe_named_failures(tmp_path, filesystem, monkeypatch, uid, gid, failure, process_result):
    target = filesystem.root / "fixture-command"
    target.write_bytes(b"fixture")
    target.chmod(0o755)
    monkeypatch.setattr(installer.os, "getuid", lambda: uid)
    monkeypatch.setattr(installer.os, "getgid", lambda: gid)
    monkeypatch.setenv("NODE_OPTIONS", "poison")
    monkeypatch.setenv("HOME", "/ambient-home")
    calls = []
    retired = []

    class Process:
        pid = 4321

        def wait(self, timeout=None):
            if process_result == "timeout" and timeout is not None:
                assert timeout == 30
                raise subprocess.TimeoutExpired("secret", timeout)
            return 3 if process_result == "exit" else 0

    def popen(argv, **kwargs):
        calls.append((argv, kwargs))
        assert argv == [str(target), "clippy", "$(touch /outside)", ";secret"]
        assert kwargs["shell"] is False
        assert kwargs["cwd"] == "/tmp"
        assert kwargs["start_new_session"] is True
        assert kwargs["stdin"] == kwargs["stdout"] == kwargs["stderr"] == subprocess.DEVNULL
        env = kwargs["env"]
        assert env["PATH"] == installer.FIXED_PATH
        assert "NODE_OPTIONS" not in env
        assert stat.S_IMODE(Path(env["HOME"]).stat().st_mode) == 0o700
        assert env["HOME"] != "/ambient-home"
        assert env["TMPDIR"] == env["HOME"]
        return Process()

    monkeypatch.setattr(installer.subprocess, "Popen", popen)
    monkeypatch.setattr(installer.os, "killpg", lambda pid, sig: retired.append((pid, sig)))
    checks = {"tools": [{"name": "fixture", "prefix": [str(target), "clippy"],
                         "target": str(target), "version_args": ["$(touch /outside)", ";secret"]}]}
    result = installer.probe(checks)
    reason = failure or (None if process_result == "ok" else process_result)
    assert result == ({"name": "fixture", "reason": reason} if reason else {"ok": True})
    if failure:
        assert calls == []
    else:
        assert retired == [(4321, installer.signal.SIGKILL)]
        assert not Path(calls[0][1]["env"]["HOME"]).exists()


@pytest.mark.parametrize("mode,target_exists,reason", [(0o777, True, "permissions"),
                                                       (0o644, True, "permissions"),
                                                       (0o755, False, "path")])
def test_worker_probe_named_failures_target(tmp_path, filesystem, monkeypatch, mode, target_exists, reason):
    target = filesystem.root / "command"
    if target_exists:
        target.write_bytes(b"x")
        target.chmod(mode)
    monkeypatch.setattr(installer.os, "getuid", lambda: 1002)
    monkeypatch.setattr(installer.os, "getgid", lambda: 1002)
    monkeypatch.setattr(installer.subprocess, "Popen", lambda *a, **k: pytest.fail("unsafe execution"))
    assert installer.probe({"tools": [{"name": "logical", "prefix": [str(target)],
                                      "target": str(target)}]}) == {"name": "logical", "reason": reason}


def test_probe_protocol(filesystem, monkeypatch, capsys):
    monkeypatch.setattr(installer.os, "getuid", lambda: 0)
    encoded = base64.b64encode(json.dumps({"tools": [{"name": "fixture"}]}).encode()).decode()
    assert installer.main(["probe", encoded]) == 1
    assert json.loads(capsys.readouterr().out) == {"name": "fixture", "reason": "uid"}


def test_download_bounds_and_digest_order_before_extraction(tmp_path, filesystem, monkeypatch):
    source = tarball(tmp_path, [("bin", "file", b"x", 0o755)])
    artifact_transport(monkeypatch, source)
    monkeypatch.setattr(installer, "_scan_archive", lambda *a: pytest.fail("unverified consumption"))
    with pytest.raises(installer.InstallerError, match="digest"):
        installer.install({"tools": [archive_tool(source, sha256="0" * 64, bin="bin")]})
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


def test_https_address_policy_mixed_answers_and_valid_request(tmp_path, monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443)),
    ])
    with pytest.raises(installer.InstallerError, match="address policy"):
        installer._public_addresses("example.org")
    events = []

    class Bound:
        sock = None

        def __init__(self, host, address, timeout):
            events.append((host, address, timeout))

        def request(self, method, path, *, headers):
            events.append((method, path, headers))

        def getresponse(self):
            return Response(b"verified")

        def close(self):
            pass

    monkeypatch.setenv("HTTPS_PROXY", "https://credentials@private:444")
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443)),
    ])
    monkeypatch.setattr(installer, "_BoundHTTPSConnection", Bound)
    destination = tmp_path / "result"
    installer._download_https("https://example.org:443/file?q=1", destination,
                              digest=hashlib.sha256(b"verified").hexdigest())
    assert destination.read_bytes() == b"verified"
    assert events[0][:2] == ("example.org", (socket.AF_INET, ("8.8.8.8", 443)))
    assert 0 < events[0][2] <= 15
    assert events[1] == ("GET", "/file?q=1", {"Accept-Encoding": "identity"})


def test_archive_member_refusals_nul_zip_and_unsupported(tmp_path, filesystem):
    source = zipped(tmp_path, [("badXname", "file", b"x", 0o755)])
    source.write_bytes(source.read_bytes().replace(b"badXname", b"bad\0name"))
    with pytest.raises(installer.InstallerError, match="path"):
        installer.extract_archive(source, filesystem.root / "payload", bin="bad")
    source.write_bytes(b"not a supported archive")
    with pytest.raises(installer.InstallerError, match="format"):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


def test_archive_link_graph_forward_chains_and_directory_alias(tmp_path, filesystem):
    source = tarball(tmp_path, [
        ("bin", "symlink", "alias/tool", 0o777),
        ("copy2", "hardlink", "copy1", 0o644),
        ("copy1", "hardlink", "real/tool", 0o644),
        ("alias", "symlink", "real", 0o777),
        ("real/tool", "file", b"fixture", 0o644),
    ])
    selected = installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert selected.read_bytes() == b"fixture"
    assert stat.S_IMODE(selected.stat().st_mode) == 0o755
    assert (selected.parent / "copy2").stat().st_ino == selected.stat().st_ino


def test_payload_ownership_modes_and_links_cycles_and_external_hardlinks(tmp_path, filesystem):
    root = filesystem.root / "payload"
    root.mkdir()
    (root / "dir").mkdir()
    (root / "dir/back").symlink_to("..")
    with pytest.raises(installer.InstallerError, match="cycle"):
        installer.seal_payload(root)
    (root / "dir/back").unlink()
    outside = tmp_path / "outside"
    outside.write_bytes(b"unchanged")
    outside.chmod(0o600)
    os.link(outside, root / "hard")
    with pytest.raises(installer.InstallerError, match="hardlinks"):
        installer.seal_payload(root)
    assert stat.S_IMODE(outside.stat().st_mode) == 0o600
    (root / "hard").unlink()
    (root / "dir").rmdir()
    root.rmdir()
    root.symlink_to(tmp_path)
    with pytest.raises(installer.InstallerError, match="links"):
        installer.seal_payload(root)


@pytest.mark.parametrize("mode,uid,gid", [
    (0o100755, 1002, 0), (0o100755, 0, 1002), (0o100775, 0, 0),
    (0o104755, 0, 0), (0o102755, 0, 0), (0o101755, 0, 0), (0o120777, 0, 0),
])
def test_payload_ownership_modes_and_links_immutable_boundary(monkeypatch, mode, uid, gid):
    monkeypatch.setattr(Path, "lstat", lambda path:
                        SimpleNamespace(st_mode=mode, st_uid=uid, st_gid=gid))
    with pytest.raises(installer.InstallerError, match="permissions"):
        installer._immutable(Path("/fixture"), executable=True)


def test_payload_ownership_modes_and_links_ancestor_boundary(monkeypatch):
    visited = []

    def immutable(path, **kwargs):
        visited.append(path)
        if path == Path("/safe/unsafe"):
            raise installer.InstallerError("permissions")

    monkeypatch.setattr(installer, "_immutable", immutable)
    with pytest.raises(installer.InstallerError, match="permissions"):
        installer._ancestors(Path("/safe/unsafe/bin/tool"))
    assert visited == [Path("/"), Path("/safe"), Path("/safe/unsafe")]


@pytest.mark.parametrize("bad", ["regular", "alias", "anchor-mode", "cycle", "escape"])
def test_alias_collisions_and_rust_exception_unexpected_occupants(filesystem, bad):
    anchor = filesystem.cargo / "rustup"
    anchor.write_bytes(b"anchor")
    anchor.chmod(0o755)
    for command in ("cargo-fmt", "rustfmt"):
        (filesystem.cargo / command).symlink_to("rustup")
    proxy = filesystem.cargo / "cargo-fmt"
    if bad == "anchor-mode":
        anchor.chmod(0o777)
    elif bad == "alias":
        (filesystem.alias / "cargo-fmt").symlink_to("wrong")
    else:
        proxy.unlink()
        if bad == "regular":
            proxy.write_bytes(b"unrelated")
            proxy.chmod(0o755)
        elif bad == "cycle":
            proxy.symlink_to("rustfmt")
            (filesystem.cargo / "rustfmt").unlink()
            (filesystem.cargo / "rustfmt").symlink_to("cargo-fmt")
        else:
            proxy.symlink_to("../outside")
    with pytest.raises(installer.InstallerError):
        installer.check_collisions([{"kind": "rustup-component", "name": "rustfmt"}])


def test_https_address_policy_resolver_deadline(monkeypatch):
    release = threading.Event()
    finished = threading.Event()

    def resolve(*args, **kwargs):
        release.wait(5)
        finished.set()
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))]

    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    try:
        with pytest.raises(installer.InstallerError, match="timeout"):
            installer._public_addresses("example.org", timeout=0)
    finally:
        release.set()
    assert finished.wait(5)


def test_download_bounds_and_digest_order_watchdog(monkeypatch):
    class Socket:
        def shutdown(self, how):
            assert how == socket.SHUT_RDWR
            events.append("shutdown")

    events = []
    connection = SimpleNamespace(sock=Socket(), expired=False)
    installer._abort_connection(connection)
    assert connection.expired is True
    assert events == ["shutdown"]


def test_archive_link_graph_refusals_false_post_strip_target(tmp_path, filesystem):
    source = tarball(tmp_path, [
        ("one/bin", "file", b"fixture", 0o755),
        ("two/link", "symlink", "bin", 0o777),
    ])
    with pytest.raises(installer.InstallerError, match="graph"):
        installer.extract_archive(source, filesystem.root / "payload",
                                  bin="bin", strip_components=1)
    assert not list(filesystem.root.iterdir())


def test_archive_member_refusals_corrupt_compression(tmp_path, filesystem):
    source = tarball(tmp_path, [("bin", "file", b"fixture", 0o755)])
    data = bytearray(source.read_bytes())
    data[len(data) // 2] ^= 255
    source.write_bytes(data)
    with pytest.raises(installer.InstallerError, match="invalid"):
        installer.extract_archive(source, filesystem.root / "payload", bin="bin")
    assert not list(filesystem.root.iterdir())


def test_download_bounds_and_digest_order_no_overwrite(tmp_path, monkeypatch):
    outside = tmp_path / "outside"
    outside.write_bytes(b"unchanged")
    destination = tmp_path / "result"
    destination.symlink_to(outside)
    monkeypatch.setattr(installer, "_open_https", lambda *a:
                        (Connection(), Response(b"new")))
    with pytest.raises(installer.InstallerError):
        installer._download_https("https://example.org/file", destination)
    assert outside.read_bytes() == b"unchanged"
    assert destination.is_symlink()
    assert set(tmp_path.iterdir()) == {outside, destination}


def test_archive_layout_modes_and_bin_publication_cleanup(tmp_path, filesystem, monkeypatch):
    source = tmp_path / "raw"
    source.write_bytes(b"fixture")
    artifact_transport(monkeypatch, source)
    symlink = installer.os.symlink

    def expose(target, destination, **kwargs):
        if Path(destination).parent == filesystem.alias:
            raise OSError("synthetic publication error")
        return symlink(target, destination, **kwargs)

    monkeypatch.setattr(installer.os, "symlink", expose)
    with pytest.raises(OSError):
        installer.install({"tools": [archive_tool(source)]})
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())


def test_worker_probe_named_failures_first_and_approved_target(filesystem, monkeypatch):
    one = filesystem.root / "one"
    two = filesystem.root / "two"
    for path in (one, two):
        path.write_bytes(b"fixture")
        path.chmod(0o755)
    monkeypatch.setattr(installer.os, "getuid", lambda: 1002)
    monkeypatch.setattr(installer.os, "getgid", lambda: 1002)
    monkeypatch.setattr(installer.subprocess, "Popen", lambda *a, **k:
                        pytest.fail("unapproved executable"))
    assert installer.probe({"tools": [
        {"name": "first", "prefix": [str(one)], "target": str(two)},
        {"name": "second", "prefix": [str(two)], "target": str(two)},
    ]}) == {"name": "first", "reason": "path"}


@pytest.mark.parametrize("count,accepted", [(40, True), (41, False)])
def test_archive_link_graph_dereference_boundary(tmp_path, filesystem, count, accepted):
    source = tarball(tmp_path, [
        ("bin", "file", b"fixture", 0o644),
        *[(f"link{i}", "symlink", f"link{i+1}" if i + 1 < count else "bin", 0o777)
          for i in range(count)],
    ])
    destination = filesystem.root / "payload"
    if accepted:
        selected = installer.extract_archive(source, destination, bin="link0")
        assert selected.read_bytes() == b"fixture"
        assert stat.S_IMODE(selected.stat().st_mode) == 0o755
    else:
        with pytest.raises(installer.InstallerError, match="graph"):
            installer.extract_archive(source, destination, bin="link0")
        assert not list(filesystem.root.iterdir())


def test_alias_collisions_and_rust_exception_archive_export_mismatch(filesystem):
    with pytest.raises(installer.InstallerError, match="command policy"):
        installer.check_collisions([{"kind": "archive", "name": "bash", "commands": ["fixture"]}])


@pytest.mark.timeout(5)
def test_download_bounds_and_digest_order_detached_drip(tmp_path, monkeypatch):
    """A socketpair drives the real HTTP parser, including its socket detachment."""
    client, server = socket.socketpair()
    stop = threading.Event()
    detached = threading.Event()
    finished = threading.Event()
    events = []
    failures = []

    class Transport:
        def __getattr__(self, name):
            return getattr(client, name)

        def settimeout(self, timeout):
            events.append(("timeout", timeout))
            client.settimeout(timeout)

        def shutdown(self, how):
            events.append(("shutdown", how))
            client.shutdown(how)

    transport = Transport()

    def connect(connection):
        connection.sock = transport

    getresponse = installer._BoundHTTPSConnection.getresponse

    def response(connection):
        result = getresponse(connection)
        assert connection.sock is None
        detached.set()
        return result

    def send():
        try:
            server.sendall(b"HTTP/1.0 200 OK\r\nConnection: close\r\n\r\n")
            while not stop.wait(0.005):
                server.sendall(b"x")
        except OSError:
            pass

    def download():
        try:
            installer._download_https("https://example.org/file", tmp_path / "result")
        except BaseException as error:
            failures.append(error)
        finally:
            finished.set()

    monkeypatch.setattr(installer, "DOWNLOAD_TIMEOUT", 0.2)
    monkeypatch.setattr(installer, "_public_addresses", lambda *a:
                        [(socket.AF_INET, ("8.8.8.8", 443))])
    monkeypatch.setattr(installer._BoundHTTPSConnection, "connect", connect)
    monkeypatch.setattr(installer._BoundHTTPSConnection, "getresponse", response)
    sender = threading.Thread(target=send)
    reader = threading.Thread(target=download)
    sender.start()
    reader.start()
    try:
        assert detached.wait(1), "the fixture must exercise a detached HTTP response"
        assert finished.wait(1), "dripping body bypassed the total deadline"
    finally:
        stop.set()
        server.shutdown(socket.SHUT_RDWR)
        server.close()
        reader.join(1)
        sender.join(1)
        client.close()
    assert not reader.is_alive() and not sender.is_alive()
    assert len(failures) == 1 and isinstance(failures[0], installer.InstallerError)
    assert ("shutdown", socket.SHUT_RDWR) in events
    assert any(kind == "timeout" and 0 < value <= 0.2 for kind, value in events)
    assert client.fileno() == -1
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("headers,body", [
    (b"HTTP/1.0 200 OK\r\n\r\n", b"fixture"),
    (b"HTTP/1.0 200 OK\r\nContent-Length: 7\r\n\r\n", b"fixture"),
    (b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n",
     b"7\r\nfixture\r\n0\r\n\r\n"),
])
def test_download_bounds_and_digest_order_detached_complete(tmp_path, monkeypatch, headers, body):
    client, server = socket.socketpair()

    def connect(connection):
        connection.sock = client

    monkeypatch.setattr(installer, "_public_addresses", lambda *a:
                        [(socket.AF_INET, ("8.8.8.8", 443))])
    monkeypatch.setattr(installer._BoundHTTPSConnection, "connect", connect)
    server.sendall(headers + body)
    server.shutdown(socket.SHUT_WR)
    try:
        installer._download_https("https://example.org/file", tmp_path / "result",
                                  digest=hashlib.sha256(b"fixture").hexdigest())
    finally:
        server.close()
        client.close()
    assert (tmp_path / "result").read_bytes() == b"fixture"
    assert list(tmp_path.iterdir()) == [tmp_path / "result"]
    assert client.fileno() == -1


def image_python(tmp_path, monkeypatch):
    image = tmp_path / "image"
    image.mkdir(mode=0o755)
    executable = image / "python3.11"
    executable.write_bytes(b"immutable fixture interpreter")
    executable.chmod(0o755)
    (image / "python3").symlink_to("python3.11")
    python = image / "python"
    python.symlink_to("python3")
    monkeypatch.setattr(installer, "IMAGE_PYTHON", python)
    return python, executable


@pytest.mark.parametrize("operation", ["audit_payload", "seal_payload"])
@pytest.mark.parametrize("destination", ["payload", "python"])
def test_payload_ownership_modes_and_links_external_pivot(
        tmp_path, filesystem, monkeypatch, operation, destination):
    root = filesystem.root / "payload"
    root.mkdir(mode=0o755)
    data = root / "data"
    data.write_bytes(b"unchanged")
    data.chmod(0o644)
    python, executable = image_python(tmp_path, monkeypatch)
    outside = tmp_path / "mutable"
    outside.mkdir(mode=0o777)
    outside.chmod(0o777)
    pivot = outside / "pivot"
    pivot.symlink_to(data if destination == "payload" else python)
    (root / "link").symlink_to(pivot)
    changes = []
    monkeypatch.setattr(installer.os, "chown", lambda *a, **k: changes.append(("chown", a)))
    monkeypatch.setattr(installer.os, "chmod", lambda *a, **k: changes.append(("chmod", a)))
    with pytest.raises(installer.InstallerError):
        getattr(installer, operation)(root, allowed_targets=(python,))
    assert changes == []
    assert data.read_bytes() == b"unchanged"
    assert executable.read_bytes() == b"immutable fixture interpreter"


def test_payload_ownership_modes_and_links_immutable_interpreter_chain(
        tmp_path, filesystem, monkeypatch):
    python, executable = image_python(tmp_path, monkeypatch)
    root = filesystem.root / "venv"
    root.mkdir(mode=0o755)
    (root / "python").symlink_to(python)
    installer.seal_payload(root, allowed_targets=(python,))
    installer.audit_payload(root, allowed_targets=(python,))
    assert (root / "python").resolve() == executable


@pytest.mark.parametrize("operation", ["audit_payload", "seal_payload"])
@pytest.mark.parametrize("mutable", ["parent", "link-owner"])
def test_payload_ownership_modes_and_links_mutable_interpreter_parent(
        tmp_path, filesystem, monkeypatch, operation, mutable):
    python, _ = image_python(tmp_path, monkeypatch)
    if mutable == "parent":
        python.parent.chmod(0o777)
    else:
        lstat = Path.lstat

        def owner(path):
            info = lstat(path)
            if path == python.parent / "python3":
                return SimpleNamespace(**{**vars(info), "st_uid": 1002})
            return info

        monkeypatch.setattr(Path, "lstat", owner)
    root = filesystem.root / "venv"
    root.mkdir(mode=0o755)
    (root / "python").symlink_to(python)
    changes = []
    monkeypatch.setattr(installer.os, "chown", lambda *a, **k: changes.append(a))
    monkeypatch.setattr(installer.os, "chmod", lambda *a, **k: changes.append(a))
    with pytest.raises(installer.InstallerError):
        getattr(installer, operation)(root, allowed_targets=(python,))
    assert changes == []


@pytest.mark.parametrize("format", ["tar", "zip"])
@pytest.mark.parametrize("strip", [0, 1])
def test_archive_link_graph_alias_before_dotdot_identity(
        tmp_path, filesystem, format, strip):
    prefix = "root/" if strip else ""
    source = (tarball if format == "tar" else zipped)(tmp_path, [
        (prefix + "bin", "symlink", "alias/../tool", 0o777),
        (prefix + "alias", "symlink", "real/sub", 0o777),
        (prefix + "real/sub/", "dir", b"", 0o755),
        (prefix + "real/tool", "file", b"correct executable", 0o644),
        (prefix + "tool", "file", b"wrong executable", 0o644),
    ])
    selected = installer.extract_archive(source, filesystem.root / "payload",
                                         bin="bin", strip_components=strip)
    assert selected.read_bytes() == b"correct executable"
    assert selected.resolve() == filesystem.root / "payload/real/tool"
    assert stat.S_IMODE(selected.stat().st_mode) == 0o755
    assert stat.S_IMODE((selected.parent / "tool").stat().st_mode) == 0o644


@pytest.mark.parametrize("format", ["tar", "zip"])
@pytest.mark.parametrize("target", [
    "file/../tool", "missing/../tool", "alias/../../tool",
    "cycle/../tool", "alias/../file/../tool",
])
@pytest.mark.parametrize("reverse", [False, True])
def test_archive_link_graph_refusals_intermediate_dotdot(
        tmp_path, filesystem, monkeypatch, format, target, reverse):
    entries = [
        ("bin", "symlink", target, 0o777),
        ("file", "file", b"not a directory", 0o644),
        ("tool", "file", b"fixture", 0o755),
        ("real/", "dir", b"", 0o755),
        ("alias", "symlink", "real", 0o777),
        ("cycle", "symlink", "cycle", 0o777),
    ]
    # Only include a cycle when it is the traversal under test.
    if not target.startswith("cycle"):
        entries = [entry for entry in entries if entry[0] != "cycle"]
    source = (tarball if format == "tar" else zipped)(
        tmp_path, list(reversed(entries)) if reverse else entries)
    outside = tmp_path / "outside"
    outside.write_bytes(b"unchanged")
    artifact_transport(monkeypatch, source)
    with pytest.raises(installer.InstallerError):
        installer.install({"tools": [archive_tool(source, bin="bin")]})
    assert outside.read_bytes() == b"unchanged"
    assert not list(filesystem.root.iterdir())
    assert not list(filesystem.alias.iterdir())
