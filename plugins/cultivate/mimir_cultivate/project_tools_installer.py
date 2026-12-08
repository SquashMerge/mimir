"""Standalone, stdlib-only image installer and disposable worker probe.

This source is embedded by the operator, so it must not import deployment code.
Payloads contain normalized declarations, never shell programs or credentials.
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import hmac
import http.client
import ipaddress
import json
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import socket
import ssl
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from dataclasses import dataclass
from urllib.parse import quote, urljoin, urlsplit
import zipfile
import zlib


METADATA_LIMIT = 2 * 1024**2
NPM_LIMIT = 128 * 1024**2
DOWNLOAD_LIMIT = 512 * 1024**2
FILE_LIMIT = 512 * 1024**2
EXPANSION_LIMIT = 2 * 1024**3
MEMBER_LIMIT = 10000
SOCKET_TIMEOUT = 15
DOWNLOAD_TIMEOUT = 120
PROBE_TIMEOUT = 30
FIXED_PATH = "/usr/local/bin:/usr/bin:/bin"
TOOLS_ROOT = Path("/opt/mimir-tools")
CARGO_BIN = Path("/opt/cargo/bin")
ALIAS_DIR = Path("/usr/local/bin")
IMAGE_PYTHON = Path("/usr/local/bin/python")
COLLISION_DIRS = tuple(map(Path, (
    "/opt/mimir-opencode/bin", "/usr/local/bin", "/usr/bin", "/bin", "/opt/cargo/bin",
)))
RESERVED = frozenset("""
bash sh env python python3 pip pip3 uv uvx node npm npx corepack rustup rustc cargo
rustdoc rust-gdb rust-gdbgui rust-lldb cargo-fmt rustfmt cargo-clippy clippy-driver
rust-analyzer cargo-miri miri cargo-nextest sccache playwright opencode codex claude
chainlink gh factory feature-factory mimir
""".split())
RUST_PROXIES = {
    "clippy": ("cargo-clippy", "clippy-driver"),
    "rustfmt": ("cargo-fmt", "rustfmt"),
    "rust-analyzer": ("rust-analyzer",),
}


class InstallerError(ValueError):
    """A fixed, non-secret diagnostic suitable for operator output."""


def _fail(reason: str) -> None:
    raise InstallerError(reason)


def _url(url: str, allowed_host: str | None = None) -> tuple[str, str]:
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        if (parsed.scheme != "https" or not host or parsed.port not in (None, 443)
                or parsed.username is not None or parsed.password is not None
                or parsed.fragment or any(ord(c) <= 32 or ord(c) == 127 for c in url)
                or "\\" in url):
            _fail("https policy")
        host = host.encode("idna").decode("ascii")
        if (len(host) > 253 or not re.fullmatch(
                r"[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?", host)
                or any(not label or len(label) > 63 or label.startswith("-")
                       or label.endswith("-") for label in host.split("."))):
            _fail("https policy")
        if allowed_host is not None and host.lower() != allowed_host:
            _fail("https host policy")
        return host, (parsed.path or "/") + ("?" + parsed.query if parsed.query else "")
    except InstallerError:
        raise
    except (ValueError, UnicodeError):
        _fail("https policy")


def _public_addresses(host: str, timeout: float = SOCKET_TIMEOUT) -> list[tuple[int, tuple]]:
    results = queue.Queue(maxsize=1)

    def resolve():
        try:
            results.put(socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM))
        except OSError:
            results.put(None)

    # getaddrinfo has no timeout API. A stalled resolver must not retain this process.
    threading.Thread(target=resolve, daemon=True).start()
    try:
        answer = results.get(timeout=timeout)
    except queue.Empty:
        _fail("download timeout")
    if answer is None:
        _fail("https address policy")
    addresses = []
    for family, _, _, _, address in answer:
        ip = ipaddress.ip_address(address[0])
        if not ip.is_global or ip.is_multicast or ip.is_reserved or (ip.version == 6 and ip.ipv4_mapped is not None
                                and not ip.ipv4_mapped.is_global):
            _fail("https address policy")
        if family not in (socket.AF_INET, socket.AF_INET6):
            _fail("https address policy")
        addresses.append((family, address))
    if not addresses:
        _fail("https address policy")
    return addresses


class _BoundHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, address: tuple[int, tuple], timeout: float):
        super().__init__(host, timeout=timeout, context=ssl.create_default_context())
        self.address = address
        self.expired = False

    def connect(self) -> None:
        # Never call create_connection(host): that would resolve DNS a second time.
        family, address = self.address
        if self.expired:
            _fail("download timeout")
        raw = socket.socket(family, socket.SOCK_STREAM)
        self.sock = raw
        try:
            raw.settimeout(self.timeout)
            raw.connect(address)
            if self.expired:
                _fail("download timeout")
            self.sock = self._context.wrap_socket(
                raw, server_hostname=self.host, do_handshake_on_connect=False)
            self.sock.do_handshake()
        except BaseException:
            raw.close()
            raise

    def getresponse(self):
        # HTTPConnection detaches self.sock for close-delimited responses. The
        # response's makefile still owns this transport until its body is closed.
        self.transport = self.sock
        return super().getresponse()


def _abort_connection(connection) -> None:
    connection.expired = True
    sock = _body_transport(connection)
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def _body_transport(connection):
    return getattr(connection, "transport", None) or getattr(connection, "sock", None)


def _deadline(connection, seconds: float) -> threading.Timer:
    timer = threading.Timer(max(0, seconds), _abort_connection, args=(connection,))
    timer.daemon = True
    timer.start()
    return timer


def _open_https(host: str, path: str, timeout: float, *, headers: dict[str, str] | None = None):
    started = time.monotonic()
    addresses = _public_addresses(host, timeout)
    remaining = timeout - (time.monotonic() - started)
    if remaining <= 0:
        _fail("download timeout")
    connection = _BoundHTTPSConnection(host, addresses[0], remaining)
    timer = _deadline(connection, remaining)
    response = None
    try:
        connection.request("GET", path, headers={**(headers or {}), "Accept-Encoding": "identity"})
        response = connection.getresponse()
        if time.monotonic() - started >= timeout:
            _fail("download timeout")
        return connection, response
    except BaseException:
        if response is not None:
            response.close()
        connection.close()
        raise
    finally:
        timer.cancel()


def _download_https(url: str, destination: Path, *, limit: int = DOWNLOAD_LIMIT,
                    algorithm: str = "sha256", digest: str | None = None,
                    allowed_host: str | None = None,
                    initial_headers: dict[str, str] | None = None) -> Path:
    """Stream privately; publish only a complete response with the expected digest."""
    started = time.monotonic()
    temporary = None
    try:
        for redirects in range(6):
            host, path = _url(url, allowed_host)
            remaining = DOWNLOAD_TIMEOUT - (time.monotonic() - started)
            if remaining <= 0:
                _fail("download timeout")
            # Release API credentials belong to the first request only. GitHub's
            # signed asset redirect is followed without any caller-supplied headers.
            headers = {"headers": initial_headers} if redirects == 0 and initial_headers else {}
            connection, response = _open_https(host, path, min(SOCKET_TIMEOUT, remaining), **headers)
            timer = _deadline(connection, DOWNLOAD_TIMEOUT - (time.monotonic() - started))
            try:
                if response.status in (301, 302, 303, 307, 308):
                    location = response.getheader("Location")
                    if redirects == 5 or not location:
                        _fail("redirect policy")
                    if any(ord(c) <= 32 or ord(c) == 127 for c in location):
                        _fail("redirect policy")
                    url = urljoin(url, location)
                    _url(url, allowed_host)
                    continue
                if response.status != 200:
                    _fail("download status")
                length = response.getheader("Content-Length")
                if length is not None and (not length.isdecimal() or int(length) > limit):
                    _fail("download size")
                with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as output:
                    temporary = Path(output.name)
                    hasher = hashlib.new(algorithm)
                    size = 0
                    while True:
                        remaining = DOWNLOAD_TIMEOUT - (time.monotonic() - started)
                        if remaining <= 0:
                            _fail("download timeout")
                        if getattr(response, "isclosed", lambda: False)():
                            break
                        transport = _body_transport(connection)
                        if transport is not None:
                            transport.settimeout(min(SOCKET_TIMEOUT, remaining))
                        chunk = response.read(min(65536, limit - size + 1))
                        if time.monotonic() - started >= DOWNLOAD_TIMEOUT:
                            _fail("download timeout")
                        if not chunk:
                            break
                        size += len(chunk)
                        if size > limit:
                            _fail("download size")
                        output.write(chunk)
                        hasher.update(chunk)
                    if length is not None and size != int(length):
                        _fail("download incomplete")
                if digest is not None and not hmac.compare_digest(hasher.hexdigest(), digest):
                    _fail("download digest")
                # Exclusive destination creation, including broken-symlink collisions.
                os.link(temporary, destination, follow_symlinks=False)
                return destination
            finally:
                timer.cancel()
                response.close()
                connection.close()
        _fail("redirect policy")
    except InstallerError:
        raise
    except (OSError, ValueError, http.client.HTTPException):
        raise InstallerError("download failed") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _name(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._+-]{0,127}", value):
        _fail("command policy")
    return value


def _logical_name(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,213}", value):
        _fail("logical name policy")
    return value


def _immutable(path: Path, *, executable: bool = False) -> os.stat_result:
    info = path.lstat()
    if (info.st_uid != 0 or info.st_gid != 0 or info.st_mode & 0o7022
            or not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode))
            or (executable and (not stat.S_ISREG(info.st_mode)
                                or info.st_mode & 0o111 != 0o111))):
        _fail("permissions")
    return info


def _ancestors(path: Path) -> None:
    for parent in reversed(path.absolute().parents):
        _immutable(parent)


def _rust_proxy(command: str) -> None:
    anchor = CARGO_BIN / "rustup"
    _ancestors(anchor)
    anchor_info = _immutable(anchor, executable=True)
    current = CARGO_BIN
    info = _immutable(current)
    pending = [command]
    dereferences = 0
    while pending:
        if not stat.S_ISDIR(info.st_mode):
            _fail("rust proxy")
        part = pending.pop(0)
        if part in ("", "."):
            continue
        if part == "..":
            if current == CARGO_BIN:
                _fail("rust proxy")
            candidate = current.parent
        else:
            candidate = current / part
        info = candidate.lstat()
        _immutable_hop(candidate, info)
        if stat.S_ISLNK(info.st_mode):
            dereferences += 1
            if dereferences > 40:
                _fail("rust proxy")
            target = os.readlink(candidate)
            if target.startswith("/"):
                if target != str(CARGO_BIN) and not target.startswith(str(CARGO_BIN) + "/"):
                    _fail("rust proxy")
                pending = target[len(str(CARGO_BIN)):].lstrip("/").split("/") + pending
                current = CARGO_BIN
            else:
                pending = target.split("/") + pending
            info = current.lstat()
        else:
            current = candidate
    _immutable(current, executable=True)
    if (info.st_dev, info.st_ino) != (anchor_info.st_dev, anchor_info.st_ino):
        _fail("rust proxy")


def check_collisions(tools: list[dict]) -> None:
    commands = set()
    names = set()
    try:
        for tool in tools:
            name = _logical_name(tool["name"])
            if name in names or os.path.lexists(TOOLS_ROOT / name):
                _fail("payload collision")
            names.add(name)
            rust = tool["kind"] == "rustup-component"
            exports = (RUST_PROXIES.get(name, ()) if rust
                       else tool.get("commands", [tool.get("command", name)]))
            if tool["kind"] == "archive":
                if tuple(exports) != (name,):
                    _fail("command policy")
                exports = (name,)
            if not exports:
                _fail("rust component")
            for command in exports:
                _name(command)
                if command in commands or (command in RESERVED and not rust):
                    _fail("command collision")
                commands.add(command)
                for directory in COLLISION_DIRS:
                    occupant = directory / command
                    if not os.path.lexists(occupant):
                        continue
                    if rust and directory == CARGO_BIN:
                        _rust_proxy(command)
                    elif rust and directory == ALIAS_DIR:
                        info = occupant.lstat()
                        if (not stat.S_ISLNK(info.st_mode) or info.st_uid != 0
                                or info.st_gid != 0
                                or os.readlink(occupant) != str(CARGO_BIN / command)):
                            _fail("command collision")
                        _rust_proxy(command)
                    else:
                        _fail("command collision")
    except OSError:
        raise InstallerError("command collision") from None


def _parts(value: str, *, link: bool = False, leading_dot: bool = False) -> tuple[str, ...]:
    if (not value or len(value.encode("utf-8")) > 1024 or "\\" in value
            or value.startswith("/") or re.match(r"^[A-Za-z]:", value)
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        _fail("archive path")
    if leading_dot and value.startswith("./"):
        value = value[2:]
    parts = tuple(value.split("/"))
    if len(parts) > 32 or any(not p or p == "." or (p == ".." and not link) for p in parts):
        _fail("archive path")
    return parts


@dataclass
class _Member:
    original: tuple[str, ...]
    path: tuple[str, ...]
    kind: str
    mode: int
    data: bytes = b""
    link: str = ""
    target: tuple[str, ...] = ()


class _ExpansionReader:
    """Bound decompressed headers as well as files before tarfile processes them."""

    def __init__(self, stream):
        self.stream = stream
        self.size = 0

    def read(self, size: int = -1) -> bytes:
        if size < 0:
            size = EXPANSION_LIMIT - self.size + 1
        data = self.stream.read(min(size, EXPANSION_LIMIT - self.size + 1))
        self.size += len(data)
        if self.size > EXPANSION_LIMIT:
            _fail("archive expansion")
        return data


def _zip_inventory_bound(source: Path) -> None:
    # Check the central-directory count before ZipFile allocates its entry objects.
    with source.open("rb") as stream:
        size = stream.seek(0, os.SEEK_END)
        stream.seek(max(0, size - 65557))
        tail = stream.read()
        offset = tail.rfind(b"PK\x05\x06")
        if offset < 0 or len(tail) - offset < 22:
            _fail("archive invalid")
        end = struct.unpack("<4s4H2LH", tail[offset:offset + 22])
        if offset + 22 + end[7] != len(tail) or end[1] or end[2]:
            _fail("archive invalid")
        count, directory_size = end[4], end[5]
        if count == 65535 or directory_size == 0xffffffff or end[6] == 0xffffffff:
            absolute_end = size - len(tail) + offset
            if absolute_end < 20:
                _fail("archive invalid")
            stream.seek(absolute_end - 20)
            locator = struct.unpack("<4sLQL", stream.read(20))
            if locator[0] != b"PK\x06\x07" or locator[1] or locator[3] != 1:
                _fail("archive invalid")
            stream.seek(locator[2])
            record = stream.read(56)
            if len(record) != 56:
                _fail("archive invalid")
            large = struct.unpack("<4sQ2H2L4Q", record)
            if large[0] != b"PK\x06\x06" or large[4] or large[5]:
                _fail("archive invalid")
            count, directory_size = large[7], large[8]
        if count > MEMBER_LIMIT:
            _fail("archive members")
        if directory_size > EXPANSION_LIMIT:
            _fail("archive expansion")


def _scan_archive(source: Path, strip: int) -> list[_Member]:
    if type(strip) is not int or not 0 <= strip <= 16:
        _fail("archive strip")
    members = []
    originals = set()
    total = 0

    def add(name, kind, mode, size, reader, link=""):
        nonlocal total
        if len(originals) >= MEMBER_LIMIT:
            _fail("archive members")
        if name.endswith("/") and kind == "dir":
            name = name[:-1]
        original = _parts(name, leading_dot=True)
        if original in originals:
            _fail("archive duplicate")
        originals.add(original)
        # Header processing counts even for discarded directory entries.
        total += len(name.encode("utf-8")) + 512
        if size < 0 or size > FILE_LIMIT or total + size > EXPANSION_LIMIT:
            _fail("archive expansion")
        data = b""
        if reader is not None:
            chunks = []
            actual = 0
            while True:
                chunk = reader.read(min(65536, FILE_LIMIT - actual + 1))
                if not chunk:
                    break
                actual += len(chunk)
                total += len(chunk)
                if actual > FILE_LIMIT or total > EXPANSION_LIMIT or actual > size:
                    _fail("archive expansion")
                chunks.append(chunk)
            if actual != size:
                _fail("archive incomplete")
            data = b"".join(chunks)
        if total > EXPANSION_LIMIT:
            _fail("archive expansion")
        if kind == "zip-link":
            try:
                link = data.decode("utf-8", errors="strict")
            except UnicodeError:
                _fail("archive link")
            data = b""
            kind = "symlink"
        if kind in ("symlink", "hardlink"):
            _parts(link, link=True)
        path = original[strip:]
        if not path:
            if kind != "dir":
                _fail("archive strip")
            return
        members.append(_Member(original, path, kind, mode, data, link))

    try:
        with source.open("rb") as stream:
            magic = stream.read(4)
        if magic.startswith(b"\x1f\x8b"):
            with gzip.open(source, "rb") as compressed, tarfile.open(
                    fileobj=_ExpansionReader(compressed), mode="r|") as archive:
                # Streaming iteration bounds header processing before a full inventory is built.
                for entry in archive:
                    if entry.sparse is not None or any(key.startswith("GNU.sparse")
                                                       for key in entry.pax_headers):
                        _fail("archive type")
                    if entry.isdir():
                        kind = "dir"
                    elif entry.isfile():
                        kind = "file"
                    elif entry.issym():
                        kind = "symlink"
                    elif entry.islnk():
                        kind = "hardlink"
                    else:
                        _fail("archive type")
                    reader = archive.extractfile(entry) if kind == "file" else None
                    try:
                        add(entry.name, kind, entry.mode, entry.size if reader else 0,
                            reader, entry.linkname)
                    finally:
                        if reader is not None:
                            reader.close()
        elif magic.startswith(b"PK"):
            _zip_inventory_bound(source)
            with zipfile.ZipFile(source) as archive:
                if len(archive.infolist()) > MEMBER_LIMIT:
                    _fail("archive members")
                for entry in archive.infolist():
                    if entry.orig_filename != entry.filename or "\x00" in entry.orig_filename:
                        _fail("archive path")
                    mode = entry.external_attr >> 16
                    filetype = stat.S_IFMT(mode)
                    if entry.is_dir() and filetype in (0, stat.S_IFDIR):
                        kind = "dir"
                    elif filetype == stat.S_IFLNK:
                        kind = "zip-link"
                    elif not entry.is_dir() and filetype in (0, stat.S_IFREG):
                        kind = "file"
                    else:
                        _fail("archive type")
                    with archive.open(entry) as reader:
                        add(entry.orig_filename, kind, mode, entry.file_size, reader)
        else:
            _fail("archive format")
    except InstallerError:
        raise
    except (OSError, ValueError, EOFError, struct.error, tarfile.TarError,
            zipfile.BadZipFile, RuntimeError, NotImplementedError, zlib.error):
        raise InstallerError("archive invalid") from None
    return members


def _graph(members: list[_Member], strip: int) -> dict[tuple[str, ...], _Member]:
    graph = {}
    originals = {(): _Member((), (), "dir", 0o755)}
    for member in members:
        if member.path in graph:
            _fail("archive duplicate")
        graph[member.path] = member
        originals[member.original] = member
    for inventory in (originals, graph):
        for path in list(inventory):
            for length in range(1, len(path)):
                parent = path[:length]
                if parent not in inventory:
                    inventory[parent] = _Member(parent, parent, "dir", 0o755)
                elif inventory[parent].kind != "dir":
                    _fail("archive ancestor")

    def resolve_link(path, floor, budget, active, hard=False):
        if path in active:
            _fail("archive link graph")
        node = originals[path]
        if hard and node.kind == "symlink":
            _fail("archive hardlink")
        hard = hard or node.kind == "hardlink"
        budget[0] += 1
        if budget[0] > 40:
            _fail("archive link graph")
        current = path[:-1] if node.kind == "symlink" else ()
        # Expand each component before processing the next one, including '..'.
        # Lexical cancellation would erase symlink and non-directory traversal.
        for part in _parts(node.link, link=True):
            if originals[current].kind != "dir":
                _fail("archive link graph")
            if part == "..":
                if len(current) <= len(floor):
                    _fail("archive link escape")
                current = current[:-1]
                continue
            current += (part,)
            if (current not in originals
                    or current[:len(floor)] != floor[:len(current)]):
                _fail("archive link graph")
            child = originals[current]
            if child.kind in ("symlink", "hardlink"):
                current = resolve_link(current, floor, budget, active | {path}, hard)
        if hard and originals[current].kind != "file":
            _fail("archive hardlink")
        return current

    for member in members:
        if member.kind in ("symlink", "hardlink"):
            floor = member.original[:strip]
            target = resolve_link(member.original, floor, [0], set())
            if len(target) <= strip or target[:strip] != floor:
                _fail("archive link strip")
            member.target = target[strip:]
            if member.target not in graph:
                _fail("archive link graph")
            if member.kind == "hardlink" and graph[member.target].kind != "file":
                _fail("archive hardlink")

    # Directory containment edges matter: a link to a directory containing itself is cyclic.
    visiting = set()
    done = set()
    children = {}
    for path in graph:
        children.setdefault(path[:-1], []).append(path)

    for start in graph:
        stack = [(start, False)]
        while stack:
            path, leaving = stack.pop()
            if leaving:
                visiting.remove(path)
                done.add(path)
            elif path not in done:
                if path in visiting:
                    _fail("archive link cycle")
                visiting.add(path)
                stack.append((path, True))
                node = graph[path]
                if node.kind in ("symlink", "hardlink"):
                    stack.append((node.target, False))
                elif node.kind == "dir":
                    stack.extend((child, False) for child in children.get(path, ()))
    return graph


def _directory_fd(root: Path, parts: tuple[str, ...]) -> int:
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                            dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _write_file(root: Path, parts: tuple[str, ...], data: bytes, mode: int) -> None:
    parent = _directory_fd(root, parts[:-1])
    try:
        descriptor = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             mode, dir_fd=parent)
        with os.fdopen(descriptor, "wb") as output:
            output.write(data)
    finally:
        os.close(parent)


def _walk_links(path: Path) -> tuple[Path, list[tuple[Path, os.stat_result]]]:
    """Resolve components without erasing intermediate symlinks or '..'."""
    if not path.is_absolute():
        path = Path.cwd() / path
    pending = list(path.parts[1:])
    current = Path("/")
    info = current.lstat()
    hops = [(current, info)]
    dereferences = 0
    while pending:
        if not stat.S_ISDIR(info.st_mode):
            _fail("payload links")
        part = pending.pop(0)
        if part in ("", "."):
            continue
        candidate = current.parent if part == ".." else current / part
        info = candidate.lstat()
        hops.append((candidate, info))
        if stat.S_ISLNK(info.st_mode):
            dereferences += 1
            if dereferences > 40:
                _fail("payload links")
            target = os.readlink(candidate)
            if target.startswith("/"):
                current = Path("/")
            info = current.lstat()
            pending = target.split("/") + pending
        else:
            current = candidate
    return current, hops


def _immutable_hop(path: Path, info: os.stat_result) -> None:
    if stat.S_ISLNK(info.st_mode):
        if info.st_uid != 0 or info.st_gid != 0:
            _fail("permissions")
    else:
        _immutable(path)


def _contained(root: Path, path: Path, allowed: tuple[Path, ...] = ()) -> Path:
    try:
        resolved, hops = _walk_links(path)
        ancestors = set(root.parents)
        external = [(hop, info) for hop, info in hops
                    if not hop.is_relative_to(root) and hop not in ancestors]
        if external:
            if not allowed:
                _fail("payload links")
            # Authorize the actual image-interpreter chain, not another pivot
            # which happens to arrive at its final executable today.
            python, interpreter_hops = _walk_links(IMAGE_PYTHON)
            if (resolved != python or any(target not in (IMAGE_PYTHON, python)
                                          for target in allowed)):
                _fail("payload links")
            for hop, info in interpreter_hops:
                if hop not in ancestors:
                    _immutable_hop(hop, info)
            interpreter_paths = {hop for hop, _ in interpreter_hops}
            for hop, info in external:
                if hop not in interpreter_paths:
                    _fail("payload links")
                _immutable_hop(hop, info)
            _immutable(python, executable=True)
    except (OSError, RuntimeError):
        _fail("payload links")
    return resolved


def _audit_link_graph(root: Path, entries: list[Path], allowed: tuple[Path, ...]) -> None:
    edges = {}
    children = {}
    for path in entries:
        children.setdefault(path.parent, []).append(path)
    for path in entries:
        if path.is_symlink():
            edges[path] = [_contained(root, path, allowed)]
        elif path.is_dir():
            edges[path] = children.get(path, [])
        else:
            edges[path] = []
    visiting = set()
    done = set()
    stack = [(root, False)]
    while stack:
        path, leaving = stack.pop()
        if leaving:
            visiting.remove(path)
            done.add(path)
        elif path not in done:
            if path in visiting:
                _fail("payload link cycle")
            visiting.add(path)
            stack.append((path, True))
            stack.extend((child, False) for child in edges.get(path, ()))


def seal_payload(root: Path, *, allowed_targets: tuple[Path, ...] = ()) -> None:
    """Validate the whole tree before no-follow ownership/mode changes."""
    _ancestors(root)
    if root.is_symlink() or not root.is_dir():
        _fail("payload links")
    entries = [root]
    for directory, dirs, files in os.walk(root, followlinks=False):
        entries.extend(Path(directory) / name for name in dirs + files)
    _audit_link_graph(root, entries, allowed_targets)
    inodes = {}
    for path in entries:
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode):
            target = _contained(root, path, allowed_targets)
            if not target.is_relative_to(root.resolve()):
                _ancestors(target)
                _immutable(target)
        elif not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
            _fail("payload type")
        elif stat.S_ISREG(info.st_mode):
            key = (info.st_dev, info.st_ino)
            inodes[key] = inodes.get(key, 0) + 1
    for path in entries:
        info = path.lstat()
        if stat.S_ISREG(info.st_mode) and info.st_nlink != inodes[(info.st_dev, info.st_ino)]:
            _fail("payload hardlinks")
    for path in entries:
        info = path.lstat()
        os.chown(path, 0, 0, follow_symlinks=False)
        if not stat.S_ISLNK(info.st_mode):
            os.chmod(path, 0o755 if stat.S_ISDIR(info.st_mode) or info.st_mode & 0o111
                     else 0o644, follow_symlinks=False)
    audit_payload(root, allowed_targets=allowed_targets)


def audit_payload(root: Path, *, allowed_targets: tuple[Path, ...] = ()) -> None:
    _ancestors(root)
    if root.is_symlink():
        _fail("payload links")
    entries = [root]
    for directory, dirs, files in os.walk(root, followlinks=False):
        entries.extend(Path(directory) / name for name in dirs + files)
        for path in [Path(directory)] + [Path(directory) / name for name in dirs + files]:
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                if info.st_uid != 0 or info.st_gid != 0:
                    _fail("permissions")
                target = _contained(root, path, allowed_targets)
                _immutable(target)
                if not target.is_relative_to(root.resolve()):
                    _ancestors(target)
            else:
                _immutable(path)
    _audit_link_graph(root, entries, allowed_targets)


def extract_archive(source: Path, destination: Path, *, bin: str,
                    strip_components: int = 0) -> Path:
    """Prevalidate the full graph, then materialize without writing through links."""
    selected = _parts(bin)
    if source.stat().st_size > DOWNLOAD_LIMIT:
        _fail("download size")
    members = _scan_archive(source, strip_components)
    graph = _graph(members, strip_components)
    if selected not in graph:
        _fail("archive bin")
    final = selected
    for _ in range(41):
        node = graph[final]
        if node.kind in ("hardlink", "symlink"):
            final = node.target
        else:
            break
    if graph[final].kind != "file":
        _fail("archive bin")
    _ancestors(destination)
    stage = Path(tempfile.mkdtemp(prefix=".payload-", dir=destination.parent))
    try:
        for path, node in sorted(graph.items(), key=lambda pair: len(pair[0])):
            if node.kind == "dir":
                parent = _directory_fd(stage, path[:-1])
                try:
                    os.mkdir(path[-1], 0o755, dir_fd=parent)
                finally:
                    os.close(parent)
            elif node.kind == "file":
                _write_file(stage, path, node.data,
                            0o755 if node.mode & 0o111 or path == final else 0o644)
        for path, node in graph.items():
            parent = _directory_fd(stage, path[:-1])
            try:
                if node.kind == "hardlink":
                    target_parent = _directory_fd(stage, node.target[:-1])
                    try:
                        os.link(node.target[-1], path[-1], src_dir_fd=target_parent,
                                dst_dir_fd=parent, follow_symlinks=False)
                    finally:
                        os.close(target_parent)
                elif node.kind == "symlink":
                    relative = os.path.relpath(stage.joinpath(*node.target),
                                               stage.joinpath(*path[:-1]))
                    os.symlink(relative, path[-1], dir_fd=parent)
            finally:
                os.close(parent)
        seal_payload(stage)
        if os.path.lexists(destination):
            _fail("payload collision")
        os.rename(stage, destination)
        return destination.joinpath(*selected)
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def install_archive(tool: dict, *, asset_directory: Path | None = None) -> None:
    name = _name(tool["name"])
    check_collisions([tool])
    _ancestors(TOOLS_ROOT)
    TOOLS_ROOT.mkdir(mode=0o755, exist_ok=True)
    _immutable(TOOLS_ROOT)
    _ancestors(ALIAS_DIR / name)
    _ancestors(TOOLS_ROOT / name)
    tool_root = TOOLS_ROOT / name
    tool_root.mkdir(mode=0o755)
    alias = ALIAS_DIR / name
    alias_created = False
    try:
        with tempfile.TemporaryDirectory(prefix=".download-", dir=TOOLS_ROOT) as temporary:
            digest = tool.get("sha256")
            if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
                _fail("download digest")
            if tool.get("offline") is True:
                if asset_directory is None:
                    _fail("offline asset missing")
                source = asset_directory / f"project_tools_asset_{digest}.bin"
                with source.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                        _fail("offline asset digest")
            else:
                source = Path(temporary) / "artifact"
                _download_https(tool["url"], source, digest=digest)
            payload = tool_root / "payload"
            if tool["bin"] == ".":
                if type(tool.get("strip_components", 0)) is not int or tool.get("strip_components", 0) != 0:
                    _fail("archive strip")
                if source.stat().st_size == 0:
                    _fail("archive empty")
                payload.mkdir(mode=0o755)
                target = payload / name
                _write_file(payload, (name,), source.read_bytes(), 0o755)
                seal_payload(payload)
            else:
                target = extract_archive(source, payload, bin=tool["bin"],
                                         strip_components=tool.get("strip_components", 0))
        private_bin = tool_root / "bin"
        private_bin.mkdir(mode=0o755)
        os.symlink(os.path.relpath(target, private_bin), private_bin / name)
        seal_payload(tool_root)
        os.symlink(str(private_bin / name), alias)
        alias_created = True
        os.chown(alias, 0, 0, follow_symlinks=False)
    except BaseException:
        if alias_created:
            alias.unlink()
        shutil.rmtree(tool_root)
        raise


def _executable(path: Path) -> None:
    _, hops = _walk_links(path)
    for hop, info in hops:
        _immutable_hop(hop, info)
        if stat.S_ISDIR(info.st_mode) and not info.st_mode & 0o001:
            _fail("permissions")
    _immutable(path.resolve(strict=True), executable=True)


def _environment(home: Path) -> dict[str, str]:
    env = {"PATH": FIXED_PATH, "HOME": str(home), "TMPDIR": str(home),
           "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"}
    for key, leaf in (("XDG_CONFIG_HOME", "config"), ("XDG_CACHE_HOME", "cache"),
                      ("XDG_DATA_HOME", "data"), ("XDG_STATE_HOME", "state")):
        directory = home / leaf
        directory.mkdir(mode=0o700)
        env[key] = str(directory)
    return env


def _run_install(argv: list[str], env: dict[str, str], *, worker: bool = False,
                 capture: bool = False) -> bytes:
    # A file, rather than a pipe, avoids deadlocking on a noisy child. Bound
    # diagnostic reads and never include child output in an operator error.
    with tempfile.TemporaryFile() as output:
        process = subprocess.Popen(
            argv, env=env, cwd="/", stdin=subprocess.DEVNULL,
            stdout=output if capture else subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, shell=False, start_new_session=True,
            **({"user": 1002, "group": 1002, "extra_groups": []} if worker else {}),
        )
        try:
            code = process.wait(timeout=DOWNLOAD_TIMEOUT)
        except subprocess.TimeoutExpired:
            _fail("install timeout")
        finally:
            _retire(process)
        if code:
            _fail("install exit")
        output.seek(0)
        data = output.read(METADATA_LIMIT + 1)
        if len(data) > METADATA_LIMIT:
            _fail("metadata size")
        return data


def _tool_root(tool: dict) -> Path:
    check_collisions([tool])
    _ancestors(TOOLS_ROOT)
    TOOLS_ROOT.mkdir(mode=0o755, exist_ok=True)
    _immutable(TOOLS_ROOT)
    root = TOOLS_ROOT / _logical_name(tool["name"])
    _ancestors(root)
    root.mkdir(mode=0o755)
    os.chown(root, 0, 0)
    os.chmod(root, 0o755)
    return root


def _export(root: Path, command: str, target: Path) -> None:
    command = _name(command)
    private_bin = root / "bin"
    private_bin.mkdir(mode=0o755)
    os.symlink(os.path.relpath(target, private_bin), private_bin / command)
    seal_payload(root, allowed_targets=(IMAGE_PYTHON,) if (root / "venv").exists() else ())
    alias = ALIAS_DIR / command
    _ancestors(alias)
    os.symlink(str(private_bin / command), alias)
    try:
        os.chown(alias, 0, 0, follow_symlinks=False)
    except BaseException:
        alias.unlink()
        raise


def _json_object(data: bytes) -> dict:
    if len(data) > METADATA_LIMIT:
        _fail("metadata size")

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                _fail("metadata duplicate")
            result[key] = value
        return result

    try:
        value = json.loads(data, object_pairs_hook=unique,
                           parse_constant=lambda value: _fail("metadata"))
    except InstallerError:
        raise
    except (ValueError, UnicodeError, RecursionError):
        _fail("metadata")
    if not isinstance(value, dict):
        _fail("metadata")
    return value


def _json_file(path: Path) -> dict:
    with path.open("rb") as stream:
        return _json_object(stream.read(METADATA_LIMIT + 1))


def _npm_bin(metadata: dict, tool: dict) -> tuple[str, ...]:
    bins = metadata.get("bin")
    if isinstance(bins, str):
        bins = {tool["package"].split("/")[-1]: bins}
    selected = bins.get(tool["bin"]) if isinstance(bins, dict) else None
    if not isinstance(selected, str):
        _fail("npm bin")
    return _parts(selected, leading_dot=True)


def _npm_preflight(source: Path, tool: dict) -> None:
    with source.open("rb") as stream:
        if stream.read(2) != b"\x1f\x8b":
            _fail("npm archive format")
    members = _scan_archive(source, 0)
    if not members or any(member.path[0] != "package" for member in members):
        _fail("npm archive root")
    stripped = []
    for member in members:
        if len(member.path) == 1:
            if member.kind != "dir":
                _fail("npm archive root")
        else:
            stripped.append(_Member(member.original, member.path[1:], member.kind,
                                    member.mode, member.data, member.link))
    graph = _graph(stripped, 1)
    manifest = graph.get(("package.json",))
    if manifest is None or manifest.kind != "file":
        _fail("npm package metadata")
    metadata = _json_object(manifest.data)
    if metadata.get("name") != tool["package"] or metadata.get("version") != tool["version"]:
        _fail("npm package identity")
    selected = graph.get(_npm_bin(metadata, tool))
    if selected is None or selected.kind != "file":
        _fail("npm bin")


def _npm_identity(tool: dict) -> None:
    if (not re.fullmatch(r"(?:@[a-z0-9][a-z0-9._-]*/)?[a-z0-9][a-z0-9._-]*",
                         tool["package"])
            or not re.fullmatch(
                r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
                r"(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?", tool["version"])):
        _fail("npm identity")


def install_npm(tool: dict, *, toolchain: str) -> None:
    """Pin the top tarball; npm resolves dependencies without lifecycle scripts.

    Dependency transport/integrity is npm's responsibility, not the bounded
    downloader's. The retained lock records that build-time resolution.
    """
    _npm_identity(tool)
    try:
        digest = base64.b64decode(tool["integrity"].removeprefix("sha512-"), validate=True)
        if (len(digest) != 64
                or tool["integrity"] != "sha512-" + base64.b64encode(digest).decode()):
            _fail("download digest")
    except ValueError:
        _fail("download digest")
    npm = {"node": Path("/usr/local/bin/npm"), "rust": Path("/usr/bin/npm"),
           "python": Path("/usr/bin/npm")}.get(toolchain)
    if npm is None:
        _fail("toolchain")
    _executable(npm)
    root = _tool_root(tool)
    try:
        with tempfile.TemporaryDirectory(prefix=".npm-", dir=TOOLS_ROOT) as temporary:
            staging = Path(temporary)
            artifact_dir = staging / "verified"
            artifact_dir.mkdir(mode=0o700)
            metadata_path = artifact_dir / "metadata.json"
            endpoint = ("https://registry.npmjs.org/"
                        + quote(tool["package"], safe="") + "/" + quote(tool["version"], safe=""))
            _download_https(endpoint, metadata_path, limit=METADATA_LIMIT,
                            allowed_host="registry.npmjs.org")
            metadata = _json_file(metadata_path)
            if (metadata.get("name") != tool["package"]
                    or metadata.get("version") != tool["version"]
                    or not isinstance(metadata.get("dist"), dict)
                    or metadata["dist"].get("integrity") != tool["integrity"]
                    or not isinstance(metadata["dist"].get("tarball"), str)):
                _fail("npm metadata identity")
            artifact = artifact_dir / "package.tgz"
            _download_https(metadata["dist"]["tarball"], artifact, limit=NPM_LIMIT,
                            algorithm="sha512", digest=digest.hex(),
                            allowed_host="registry.npmjs.org")
            _npm_preflight(artifact, tool)
            for config in ("user.npmrc", "global.npmrc"):
                _write_file(artifact_dir, (config,), b"", 0o640)
                os.chown(artifact_dir / config, 0, 1002)
                os.chmod(artifact_dir / config, 0o640)
            os.chown(staging, 0, 1002)
            os.chmod(staging, 0o710)
            os.chown(artifact_dir, 0, 1002)
            os.chmod(artifact_dir, 0o710)
            os.chown(artifact, 0, 1002)
            os.chmod(artifact, 0o640)
            prefix = root / "npm"
            prefix.mkdir(mode=0o700)
            os.chown(prefix, 1002, 1002)
            with tempfile.TemporaryDirectory(prefix=".npm-home-", dir=TOOLS_ROOT) as private:
                home = Path(private)
                env = _environment(home)
                cache = home / "npm-cache"
                cache.mkdir(mode=0o700)
                for directory, _, _files in os.walk(home):
                    os.chown(directory, 1002, 1002)
                env.update(npm_config_cache=str(cache),
                           npm_config_userconfig=str(artifact_dir / "user.npmrc"),
                           npm_config_globalconfig=str(artifact_dir / "global.npmrc"),
                           GIT_CONFIG_NOSYSTEM="1",
                           GIT_CONFIG_GLOBAL="/dev/null", GIT_TERMINAL_PROMPT="0")
                _run_install([
                    str(npm), "install", "--prefix", str(prefix), "--ignore-scripts",
                    "--omit=dev", "--no-audit", "--no-fund", "--package-lock=true",
                    "--registry=https://registry.npmjs.org", str(artifact),
                ], env, worker=True)
        # The process group is gone before any root traversal of its output.
        seal_payload(root)
        package_root = prefix / "node_modules" / tool["package"]
        manifest = package_root / "package.json"
        _contained(root, manifest)
        _immutable(manifest)
        metadata = _json_file(manifest)
        if metadata.get("name") != tool["package"] or metadata.get("version") != tool["version"]:
            _fail("npm installed identity")
        target = package_root.joinpath(*_npm_bin(metadata, tool))
        resolved = _contained(package_root, target)
        _immutable(resolved, executable=True)
        if not stat.S_ISREG(target.lstat().st_mode):
            _fail("npm bin")
        _export(root, tool["bin"], target)
    except BaseException:
        shutil.rmtree(root)
        raise


def uv_requirements(tool: dict) -> str:
    """Serialize the typed, exact hashed closure, never requirements syntax."""
    rows = [tool, *tool.get("dependency", [])]
    seen = set()
    lines = []
    for row in rows:
        package, version, hashes = row["package"], row["version"], row["hashes"]
        if (not isinstance(package, str)
                or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", package)
                or package in seen or not isinstance(version, str)
                or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*(?:(?:a|b|rc)[0-9]+)?"
                                    r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?", version)
                or not isinstance(hashes, list) or not hashes
                or any(not isinstance(h, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", h)
                       for h in hashes) or len(set(hashes)) != len(hashes)):
            _fail("uv requirements")
        seen.add(package)
        lines.append(package + "==" + version + "".join(" --hash=" + h for h in sorted(hashes)))
    return "\n".join(sorted(lines)) + "\n"


# -I -S keeps site-packages off sys.path and suppresses .pth execution. Only
# stdlib metadata readers inspect the explicit directory; no entry point loads.
UV_METADATA = """
import importlib.metadata as m, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
site = root / 'lib' / ('python%d.%d' % sys.version_info[:2]) / 'site-packages'
print(json.dumps([{'name': d.metadata['Name'], 'version': d.version,
                  'scripts': {e.name: e.value for e in d.entry_points
                              if e.group == 'console_scripts'}}
                 for d in m.distributions(path=[str(site)])]))
"""


def install_uv(tool: dict, *, uv_version: str) -> None:
    if uv_version != "0.11.0" or tool.get("interpreter", str(IMAGE_PYTHON)) != str(IMAGE_PYTHON):
        _fail("uv compatibility")
    requirements = uv_requirements(tool)
    uv = Path("/usr/local/bin/uv")
    _executable(uv)
    _executable(IMAGE_PYTHON)
    root = _tool_root(tool)
    try:
        requirements_path = root / "requirements.txt"
        _write_file(root, ("requirements.txt",), requirements.encode(), 0o644)
        venv = root / "venv"
        with tempfile.TemporaryDirectory(prefix=".uv-home-", dir=TOOLS_ROOT) as private:
            home = Path(private)
            env = _environment(home)
            cache = home / "uv-cache"
            cache.mkdir(mode=0o700)
            env["UV_CACHE_DIR"] = str(cache)
            prefix = [str(uv), "--no-config", "--no-python-downloads", "--no-preview"]
            _run_install([*prefix, "venv", "--no-project", "--no-relocatable",
                          "--python", str(IMAGE_PYTHON), str(venv)], env)
            _run_install([*prefix, "pip", "install", "--python", str(venv / "bin/python"),
                          "--require-hashes", "--only-binary", ":all:", "--default-index",
                          "https://pypi.org/simple", "--requirements", str(requirements_path)], env)
            seal_payload(root, allowed_targets=(IMAGE_PYTHON,))
            python = venv / "bin/python"
            if _contained(root, python, (IMAGE_PYTHON,)) != IMAGE_PYTHON.resolve(strict=True):
                _fail("uv interpreter")
            _executable(python)
            raw = _run_install([str(python), "-I", "-S", "-c", UV_METADATA, str(venv)],
                               env, capture=True)
        try:
            distributions = json.loads(raw)
            installed = {}
            main = None
            for distribution in distributions:
                name = re.sub(r"[-_.]+", "-", distribution["name"]).lower()
                if name in installed:
                    _fail("uv installed closure")
                installed[name] = distribution["version"]
                if name == tool["package"]:
                    main = distribution
            declared = {row["package"]: row["version"]
                        for row in [tool, *tool.get("dependency", [])]}
            if installed != declared or main is None:
                _fail("uv installed closure")
            entry = main["scripts"][tool["bin"]]
            if not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*"
                                r":[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", entry):
                _fail("uv console script")
        except (ValueError, TypeError, KeyError):
            _fail("uv metadata")
        target = venv / "bin" / _name(tool["bin"])
        _contained(root, target)
        if not stat.S_ISREG(target.lstat().st_mode):
            _fail("uv console script")
        _immutable(target, executable=True)
        _export(root, tool["bin"], target)
    except BaseException:
        shutil.rmtree(root)
        raise


def install_rust(tool: dict, *, toolchain: str, toolchain_version: str) -> None:
    name = tool["name"]
    if (toolchain != "rust" or name not in RUST_PROXIES
            or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", toolchain_version)
            or tool.get("toolchain_version", toolchain_version) != toolchain_version
            or tool.get("component", name) != name):
        _fail("rust component")
    check_collisions([tool])
    rustup = CARGO_BIN / "rustup"
    _ancestors(rustup)
    _immutable(rustup, executable=True)
    with tempfile.TemporaryDirectory(prefix="mimir-rust-") as private:
        env = _environment(Path(private))
        env.update(RUSTUP_HOME="/opt/rustup", CARGO_HOME="/opt/cargo",
                   RUSTUP_TOOLCHAIN=toolchain_version)
        _run_install([str(rustup), "component", "add", "--toolchain",
                      toolchain_version, name], env)
        installed = _run_install([str(rustup), "component", "list", "--installed",
                                  "--toolchain", toolchain_version], env, capture=True)
    if not any(re.fullmatch(re.escape(name) + r"(?:-[a-zA-Z0-9_.-]+)?", line)
               for line in installed.decode("ascii", errors="replace").splitlines()):
        _fail("rust component missing")
    check_collisions([tool])
    for command in RUST_PROXIES[name]:
        _rust_proxy(command)
    for command in RUST_PROXIES[name]:
        alias = ALIAS_DIR / command
        if not os.path.lexists(alias):
            _ancestors(alias)
            os.symlink(str(CARGO_BIN / command), alias)
            os.chown(alias, 0, 0, follow_symlinks=False)


def install(payload: dict, *, asset_directory: Path | None = None) -> None:
    """Install normalized ``payload["tools"]``; unrelated provenance is ignored.

    Toolchain identity and reviewed uv version accompany the typed tool entries.
    """
    tools = payload["tools"]
    check_collisions(tools)
    for tool in tools:
        if tool["kind"] == "uv-tool" and payload.get("uv_version") != "0.11.0":
            _fail("uv compatibility")
        if tool["kind"] == "rustup-component" and (
                payload.get("toolchain") != "rust"
                or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+",
                                    payload.get("toolchain_version", ""))):
            _fail("rust component")
    for tool in tools:
        if tool["kind"] == "archive":
            if tool.get("offline") is True:
                install_archive(tool, asset_directory=asset_directory)
            else:
                install_archive(tool)
        elif tool["kind"] == "npm":
            install_npm(tool, toolchain=payload["toolchain"])
        elif tool["kind"] == "uv-tool":
            install_uv(tool, uv_version=payload["uv_version"])
        elif tool["kind"] == "rustup-component":
            install_rust(tool, toolchain=payload["toolchain"],
                         toolchain_version=payload["toolchain_version"])
        else:
            _fail("unsupported installer kind")


def _probe_target(command: Path, approved: Path) -> None:
    _ancestors(command)
    target = command.resolve(strict=True)
    if target != approved.resolve(strict=True):
        _fail("path")
    _ancestors(target)
    _immutable(target, executable=True)
    current = command
    for _ in range(40):
        info = current.lstat()
        if info.st_uid != 0 or info.st_gid != 0:
            _fail("permissions")
        if not stat.S_ISLNK(info.st_mode):
            return
        next_path = Path(os.readlink(current))
        current = next_path if next_path.is_absolute() else current.parent / next_path
        _ancestors(current)
    _fail("path")


def _retire(process: subprocess.Popen) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def probe(payload: dict) -> dict:
    """Check ``tools=[{name, prefix, target, version_args}]`` without a shell.

    ``prefix`` is literal argv (defaulting to the command/name); ``target`` is
    the approved resolved executable path. Only explicitly supplied Rust home
    variables from ``environment`` supplement the private fixed environment.
    Return only the first logical tool and a fixed reason, never child output.
    """
    for check in payload["tools"]:
        name = _logical_name(check["name"])
        if os.getuid() != 1002 or os.getgid() != 1002:
            return {"name": name, "reason": "uid"}
        try:
            prefix = check.get("prefix", [check.get("command", name)])
            command = Path(prefix[0])
            if not command.is_absolute():
                if "/" in prefix[0]:
                    _fail("path")
                found = shutil.which(prefix[0], path=FIXED_PATH)
                if found is None:
                    _fail("path")
                command = Path(found)
            _probe_target(command, Path(check["target"]))
        except InstallerError as error:
            return {"name": name, "reason": "permissions" if str(error) == "permissions" else "path"}
        except (OSError, RuntimeError):
            return {"name": name, "reason": "path"}
        with tempfile.TemporaryDirectory(prefix="mimir-tool-probe-") as temporary:
            home = Path(temporary)
            env = {"PATH": FIXED_PATH, "HOME": temporary, "TMPDIR": temporary,
                   "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"}
            for key in ("RUSTUP_HOME", "CARGO_HOME", "RUSTUP_TOOLCHAIN"):
                if key in payload.get("environment", {}):
                    env[key] = payload["environment"][key]
            for key, leaf in (("XDG_CONFIG_HOME", "config"), ("XDG_CACHE_HOME", "cache"),
                              ("XDG_DATA_HOME", "data"), ("XDG_STATE_HOME", "state")):
                (home / leaf).mkdir(mode=0o700)
                env[key] = str(home / leaf)
            try:
                process = subprocess.Popen(
                    [str(command), *prefix[1:], *check.get("version_args", ["--version"])],
                    env=env, cwd="/tmp", stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    start_new_session=True, shell=False,
                )
            except OSError:
                return {"name": name, "reason": "exit"}
            try:
                code = process.wait(timeout=PROBE_TIMEOUT)
            except subprocess.TimeoutExpired:
                _retire(process)
                return {"name": name, "reason": "timeout"}
            _retire(process)
            if code:
                return {"name": name, "reason": "exit"}
    return {"ok": True}


def main(argv: list[str] | None = None, *, asset_directory: Path | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    try:
        operation, encoded = args
        if len(encoded) > 1024 * 1024:
            _fail("payload size")
        payload = json.loads(base64.b64decode(encoded, validate=True))
        if operation == "install":
            install(payload, asset_directory=asset_directory)
        elif operation == "probe":
            result = probe(payload)
            print(json.dumps(result))
            return 0 if result.get("ok") else 1
        else:
            _fail("operation")
    except (InstallerError, OSError, ValueError, KeyError, TypeError):
        print(json.dumps({"reason": "installation failed"}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
