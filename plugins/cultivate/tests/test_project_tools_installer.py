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
import tarfile
import threading
from types import SimpleNamespace
import zipfile

import pytest

from mimir_cultivate import project_tools_installer as installer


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
