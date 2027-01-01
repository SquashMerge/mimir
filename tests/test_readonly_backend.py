"""Unit tests for ``mimir.readonly_backend``.

Covers the per-directory write enforcement that ``WriteGuardBackend``
applies on top of deepagents' ``FilesystemBackend``, plus the
``ReadOnlyFilesystemBackend`` blanket-block variant. Reads stay
unrestricted on both, by design — file_search and Grep have to keep
working against the full home tree.
"""

from __future__ import annotations

import asyncio
import errno
import inspect
import io
import json
import os
import shutil
import stat
import tempfile
import threading
import time
import warnings
import zipfile
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock

import pytest
from deepagents.backends.protocol import _method_accepts_max_count
from deepagents.middleware.filesystem import FilesystemMiddleware, FilesystemPermission
from deepagents.middleware.skills import SkillsMiddleware
from langchain.tools import ToolRuntime
from langchain_core.messages import ToolMessage
from langchain_core.tools import StructuredTool

from mimir import _deepagents_summarization, access_control, pollers, read_policy, readonly_backend
from mimir._context import reset_current_turn, set_current_turn
from mimir.access_control import (
    OperationDecision,
    ServicePrincipal,
    ToolAuthorization,
    ToolFlowDirection,
    begin_protected_result_capture,
    classify_protected_result,
    end_protected_result_capture,
)
from mimir.models import AuthContext
from mimir.models import InformationFlowLabels, InformationFlowState, SourceLabel
from mimir.read_policy import framework_large_tool_results_root
from mimir.readonly_backend import (
    MAX_GREP_CONTEXT_LINES,
    FileToolRouter,
    MimirFilesystemMiddleware,
    ReadOnlyFilesystemBackend,
    RetainedCheckoutFilesystemBackend,
    WriteGuardBackend,
    _BoundedFilesystemBackend,
    _RootAwareFilesystemBackend,
    build_file_tool_routes,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", [
    "edit", "aedit", "write", "awrite", "replace", "areplace", "upload_files", "aupload_files",
])
@pytest.mark.parametrize("alias", ["direct", "symlink", "git_root"])
async def test_router_git_metadata_is_hard_readonly(tmp_path, operation, alias, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    leases = tmp_path / "leases"
    checkout = leases / "active"
    metadata = checkout / ".git" / "mimir-pr-checkout-lease.json"
    metadata.parent.mkdir(parents=True)
    metadata.write_text('"sha": false\n')
    target = metadata
    root = leases
    if alias == "symlink":
        target = checkout / "alias.json"
        target.symlink_to(metadata)
    elif alias == "git_root":
        root = metadata.parent
    router = FileToolRouter(
        default=WriteGuardBackend(home, ["state"]),
        routes=build_file_tool_routes([(str(root), "rw")]),
    )
    auth = AuthContext(
        principal="u", canonical_principal="u", roles=("user",), event_ingress=None,
        trigger="user_message", channel_id="c", interactivity=None, enforcement_enabled=False,
    )
    events = []
    monkeypatch.setattr("mimir.tools.budget_gate._emit_event_sync",
                        lambda kind, **fields: events.append((kind, fields)))
    token = set_current_turn(SimpleNamespace(turn_id="shadow-git", auth_context=auth))
    try:
        if "edit" in operation:
            args = (str(target), "false", "true")
        elif "upload" in operation:
            args = ([(str(target), b'"sha": true\n')],)
        else:
            args = (str(target), '"sha": true\n')
        result = getattr(router, operation)(*args)
        if operation.startswith("a"):
            result = await result
    finally:
        reset_current_turn(token)
    assert (result[0].error if isinstance(result, list) else result.error)
    assert metadata.read_text() == '"sha": false\n'
    assert any(fields.get("reason") == "git_metadata_readonly" for _, fields in events)


class _ScandirEntries(AbstractContextManager):
    def __init__(self, entries):
        self._entries = iter(entries)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._entries)

    def __exit__(self, *exc_info):
        return None


@pytest.fixture
def home(tmp_path: Path) -> Path:
    """Synthetic mimir home with state/, logs/, and .mimir/ subdirs."""
    (tmp_path / "state").mkdir()
    (tmp_path / "memory").mkdir()
    (tmp_path / "logs").mkdir()
    (tmp_path / ".mimir").mkdir()
    (tmp_path / "logs" / "existing.txt").write_text("preexisting log line\n")
    return tmp_path


_READ_WRAPPERS = (
    WriteGuardBackend, ReadOnlyFilesystemBackend, RetainedCheckoutFilesystemBackend,
    FileToolRouter, _RootAwareFilesystemBackend, _BoundedFilesystemBackend,
)


@pytest.fixture(params=_READ_WRAPPERS, ids=lambda cls: cls.__name__)
def read_wrapper(request, tmp_path):
    cls = request.param
    if cls is WriteGuardBackend:
        backend = cls(tmp_path, ["state"])
    elif cls is FileToolRouter:
        backend = cls(default=WriteGuardBackend(tmp_path, ["state"]), routes={})
    elif issubclass(cls, _BoundedFilesystemBackend):
        backend = cls(root_dir=tmp_path, virtual_mode=True)
    else:
        backend = cls(tmp_path)
    return backend


@pytest.mark.parametrize("cls", _READ_WRAPPERS, ids=lambda cls: cls.__name__)
def test_read_wrapper_class_level_signatures(cls, caplog):
    # This is deliberately class-level, like deepagents' capability check, not
    # getattr(instance, ...), which masked the missing-method regression.
    _method_accepts_max_count.cache_clear()
    for method in WriteGuardBackend._ALLOWED_READS:
        assert callable(getattr(cls, method))
    for method in ("grep", "agrep"):
        assert _method_accepts_max_count(cls, method) is True
    assert "Could not inspect signature" not in caplog.text


@pytest.mark.parametrize("method", sorted(WriteGuardBackend._ALLOWED_READS))
@pytest.mark.parametrize("cls", _READ_WRAPPERS[:3], ids=lambda cls: cls.__name__)
def test_read_wrapper_preserves_named_parameters(cls, method):
    # LangChain and file-tool authorization infer schemas from these names.
    # A generic *args/**kwargs forwarder is callable but loses path authority.
    inner = _RootAwareFilesystemBackend
    expected = {
        name for name, parameter in inspect.signature(getattr(inner, method)).parameters.items()
        if name != "self"
        and parameter.kind not in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD)
    }
    assert expected <= inspect.signature(getattr(cls, method)).parameters.keys()


@pytest.mark.parametrize("method", ["read", "aread", "ls", "als", "glob", "aglob", "grep", "agrep"])
@pytest.mark.asyncio
async def test_read_wrapper_inferred_tool_accepts_named_arguments(read_wrapper, tmp_path, method):
    (tmp_path / "many.txt").write_text("needle\n" * 10)
    operation = method[1:] if method.startswith("a") else method
    arguments = {
        "read": {"file_path": "/many.txt", "offset": 1, "limit": 2},
        "ls": {"path": "/"},
        "glob": {"pattern": "*.txt", "path": "/"},
        "grep": {"pattern": "needle", "path": "/", "max_count": 3},
    }[operation]
    invoke = getattr(read_wrapper, method)
    tool = StructuredTool.from_function(
        **({"coroutine": invoke} if method.startswith("a") else {"func": invoke}),
        name=operation, description="Read fixture",
    )
    expected = invoke(**arguments)
    if method.startswith("a"):
        expected = await expected
        result = await tool.ainvoke(arguments)
    else:
        result = tool.invoke(arguments)
    assert result == expected
    assert result.error is None
    if operation == "grep":
        assert len(result.matches) == 3


@pytest.mark.parametrize("method", ["grep", "agrep"])
@pytest.mark.asyncio
async def test_read_wrapper_forwards_max_count(read_wrapper, tmp_path, monkeypatch, method):
    (tmp_path / "many.txt").write_text("needle\n" * 100)
    backend = read_wrapper
    delegate = backend.default if isinstance(backend, FileToolRouter) else backend
    inner = getattr(delegate, "_fs", delegate)
    spy = (AsyncMock(wraps=inner.agrep) if method == "agrep"
           else Mock(wraps=inner.grep))
    # Patching the instance preserves the real class signature checked upstream.
    monkeypatch.setattr(inner, method, spy)
    result = getattr(backend, method)("needle", path="/", max_count=3)
    if method == "agrep":
        result = await result
    assert result.error is None
    assert len(result.matches) == 3
    assert result.truncated is True
    assert spy.call_args.kwargs["max_count"] == 3


@pytest.mark.parametrize("method", ["grep", "agrep"])
@pytest.mark.parametrize("max_count", [10, 20])
@pytest.mark.asyncio
async def test_read_wrapper_uncapped_results_unchanged(read_wrapper, tmp_path, method, max_count):
    (tmp_path / "many.txt").write_text("needle\n" * 10)
    invoke = getattr(read_wrapper, method)
    full = invoke("needle", path="/")
    bounded = invoke("needle", path="/", max_count=max_count)
    if method == "agrep":
        full, bounded = await full, await bounded
    assert full == bounded
    assert len(full.matches) == 10
    assert bounded.truncated is False


def test_read_wrapper_bounds_context_and_zero_count(read_wrapper, tmp_path):
    (tmp_path / "many.txt").write_text("before\nneedle\nafter\n" * 10)
    invoke = read_wrapper.grep
    contextual = invoke("needle", path="/", max_count=3, before_context=1, after_context=1)
    empty = invoke("needle", path="/", max_count=0)
    assert contextual.error is None
    assert len(contextual.matches) == 3
    assert empty.error is None
    assert empty.matches == []
    assert empty.truncated is True


@pytest.mark.parametrize("cls", _READ_WRAPPERS[:3], ids=lambda cls: cls.__name__)
@pytest.mark.parametrize("method", sorted(WriteGuardBackend._ALLOWED_READS))
@pytest.mark.asyncio
async def test_read_wrapper_forwards_optional_keywords(cls, method, tmp_path, monkeypatch):
    backend = cls(tmp_path, ["state"]) if cls is WriteGuardBackend else cls(tmp_path)
    expected = object()
    spy = AsyncMock(return_value=expected) if method.startswith("a") else Mock(return_value=expected)
    monkeypatch.setattr(backend._fs, method, spy)
    result = getattr(backend, method)("argument", max_count=3, optional_keyword="supported")
    if method.startswith("a"):
        result = await result
    assert result is expected
    defaults = {
        "read": (0, 2000),
        "grep": (None, None, 0, 0),
        "glob": (None,),
    }.get(method.removeprefix("a"), ())
    spy.assert_called_once_with("argument", *defaults, max_count=3, optional_keyword="supported")


@pytest.mark.parametrize("cls", _READ_WRAPPERS[:4], ids=lambda cls: cls.__name__)
def test_read_wrapper_unknown_method_stays_denied(cls, tmp_path, monkeypatch):
    if cls is WriteGuardBackend:
        backend = cls(tmp_path, ["state"])
    elif cls is FileToolRouter:
        backend = cls(default=WriteGuardBackend(tmp_path, ["state"]), routes={})
    else:
        backend = cls(tmp_path)
    delegate = backend.default if isinstance(backend, FileToolRouter) else backend
    monkeypatch.setattr(delegate._fs, "future_mutator", lambda: "unsafe", raising=False)
    with pytest.raises(AttributeError):
        getattr(backend, "future_mutator")


@pytest.mark.parametrize("method", ["grep", "agrep"])
@pytest.mark.asyncio
async def test_router_forwards_remaining_grep_budget(tmp_path, monkeypatch, method):
    default_root = tmp_path / "home"
    default_root.mkdir()
    (default_root / "one.txt").write_text("needle\n")
    route_root = tmp_path / "repo"
    route_root.mkdir()
    (route_root / "many.txt").write_text("needle\n" * 100)
    default = WriteGuardBackend(default_root, ["state"])
    route = ReadOnlyFilesystemBackend(route_root)
    spy = AsyncMock(wraps=route._fs.agrep) if method == "agrep" else Mock(wraps=route._fs.grep)
    monkeypatch.setattr(route._fs, method, spy)
    router = FileToolRouter(default=default, routes={"/repo/": route})
    result = getattr(router, method)("needle", path="/", max_count=3)
    if method == "agrep":
        result = await result
    assert len(result.matches) == 3
    assert result.matches[0]["path"] == "/one.txt"
    assert result.matches[1]["path"] == "/repo/many.txt"
    assert spy.call_args.kwargs["max_count"] == 2


def test_python_grep_stops_collecting_at_max_count(tmp_path, monkeypatch):
    target = tmp_path / "many.txt"
    target.write_text("needle\n" * 100)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr(backend, "_ripgrep_search", lambda *args: None)

    def candidates(*args, **kwargs):
        yield target
        pytest.fail("grep continued scanning after reaching max_count")

    monkeypatch.setattr(backend, "_walk_files", candidates)
    result = backend.grep("needle", path="/", max_count=3)
    assert len(result.matches) == 3
    assert result.truncated is True


_FAKE_TRAVERSAL_BUDGET = 60


@pytest.fixture
def traversal_clock(monkeypatch):
    clock = SimpleNamespace(now=100.0, deadline=100.0 + _FAKE_TRAVERSAL_BUDGET)
    monkeypatch.setattr(readonly_backend, "time", SimpleNamespace(monotonic=lambda: clock.now))
    return clock


@pytest.mark.asyncio
@pytest.mark.parametrize("with_match", [False, True])
@pytest.mark.parametrize("output_mode", ["files_with_matches", "content", "count"])
async def test_python_grep_walk_timeout_reports_incomplete_tool_results(
    tmp_path, monkeypatch, traversal_clock, with_match, output_mode,
):
    home = tmp_path / "home"
    slow = home / "slow"
    slow.mkdir(parents=True)
    for name in ("one.txt", "two.txt"):
        (slow / name).write_text("needle in unfinished directory\n")
    if with_match:
        (home / "first.txt").write_text("needle before timeout\n")
    route_root = tmp_path / "route"
    route_root.mkdir()
    route = _RootAwareFilesystemBackend(root_dir=route_root, virtual_mode=True)
    other_route_scan = Mock(wraps=route._resolve_read_path)
    monkeypatch.setattr(route, "_resolve_read_path", other_route_scan)
    backend = FileToolRouter(
        default=_RootAwareFilesystemBackend(
            root_dir=home, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
        ),
        routes={"/route/": route},
    )
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    real_scandir = os.scandir
    slow_entries = []

    def scandir(directory):
        def slow_scan(entries):
            for entry in entries:
                slow_entries.append(entry.name)
                traversal_clock.now = traversal_clock.deadline
                yield entry

        if Path(directory) != slow:
            return real_scandir(directory)
        with real_scandir(directory) as entries:
            return _ScandirEntries(slow_scan(list(entries)))

    monkeypatch.setattr(os, "scandir", scandir)
    result = backend.grep("needle", path="/", after_context=1)
    assert result.error is None
    assert result.truncated is True
    assert result.matches == (
        [{"path": "/first.txt", "line": 1, "text": "needle before timeout"}] if with_match else []
    )
    assert len(slow_entries) == 1

    middleware = MimirFilesystemMiddleware(backend=backend)
    tool = next(tool for tool in middleware.tools if tool.name == "grep")
    for invoke in (tool.func, tool.coroutine):
        traversal_clock.now = 100.0
        message = invoke(
            pattern="needle", path="/", runtime=SimpleNamespace(tool_call_id="grep-deadline"),
            output_mode=output_mode,
        )
        if invoke is tool.coroutine:
            message = await message
        assert message.status == "success"
        assert "results are incomplete" in message.content
        assert "Narrow the path or pattern" in message.content
        assert "No matches found" not in message.content
        assert ("/first.txt" in message.content) is with_match
        if with_match and output_mode == "content":
            assert "needle before timeout" in message.content
        if output_mode == "count":
            assert "needle before timeout" not in message.content
            assert ("/first.txt: 1" in message.content) is with_match
    assert len(slow_entries) == 3
    other_route_scan.assert_not_called()


@pytest.mark.parametrize("error", [PermissionError, FileNotFoundError], ids=["unreadable", "removed"])
@pytest.mark.parametrize("named_directly", [False, True], ids=["nested", "named"])
def test_python_grep_skips_unopenable_subdirectory(tmp_path, monkeypatch, error, named_directly):
    state = tmp_path / "state"
    blocked = state / "blocked"
    readable = state / "readable"
    blocked.mkdir(parents=True)
    readable.mkdir()
    (readable / "note.txt").write_text("needle in readable sibling\n")
    real_scandir = os.scandir
    failures = []

    def scandir(directory):
        if Path(directory) == blocked:
            failures.append(directory)
            raise error("simulated directory open error")
        return real_scandir(directory)

    monkeypatch.setattr(os, "scandir", scandir)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    path = "/state/blocked" if named_directly else "/state"
    result = backend.grep("needle", path)

    assert failures == [blocked]
    assert result.error is None
    assert result.truncated is (error is PermissionError)
    assert result.matches == ([] if named_directly else [
        {"path": "/state/readable/note.txt", "line": 1, "text": "needle in readable sibling"},
    ])

    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path=path, output_mode="content", runtime=SimpleNamespace(tool_call_id="directory-error"),
    )
    assert message.status == "success"
    assert ("Grep could not read all files; results are incomplete." in message.content) is (error is PermissionError)
    if named_directly and error is FileNotFoundError:
        assert message.content == "No matches found"
    if not named_directly:
        assert backend.glob("**/*.txt", "/state").error == (
            "Glob of '/state' aborted partway: simulated directory open error"
        )


@pytest.mark.parametrize("removed", [False, True], ids=["unreadable", "removed"])
def test_python_grep_handles_search_root_changing_after_lookup(tmp_path, monkeypatch, removed):
    root = tmp_path / "search"
    root.mkdir()
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    real_lookup = backend._grep_search_path
    real_stat = Path.stat
    lookup_finished = False

    def lookup(path):
        nonlocal lookup_finished
        result = real_lookup(path)
        assert result == root
        if removed:
            root.rmdir()
        lookup_finished = True
        return result

    def stat_path(path, *args, **kwargs):
        if lookup_finished and path == root and not removed:
            raise PermissionError("search root became unreadable")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(backend, "_grep_search_path", lookup)
    monkeypatch.setattr(Path, "stat", stat_path)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/search", output_mode="content", runtime=SimpleNamespace(tool_call_id="changed-root"),
    )

    assert message.status == "success"
    assert message.content == (
        "No matches found" if removed else "Grep could not read all files; results are incomplete."
    )


@pytest.mark.parametrize("operation", ["entry-is-dir", "scandir-iteration", "resolve"])
@pytest.mark.parametrize("error", [PermissionError, FileNotFoundError], ids=["unreadable", "removed"])
def test_python_grep_keeps_other_matches_after_lookup_failure(tmp_path, monkeypatch, operation, error):
    root = tmp_path / "root"
    root.mkdir()
    unread = root / "a.txt"
    unread.write_text("needle unavailable\n")
    safe = root / "b.txt"
    safe.write_text("needle safe\n")
    # A policy refusal is never a filesystem error.
    outside = tmp_path / "outside.txt"
    outside.write_text("needle outside\n")
    (root / "escape").symlink_to(outside)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)

    def fail():
        if error is FileNotFoundError:
            unread.unlink()
        raise error("lookup failed")

    if operation == "resolve":
        real_resolve = backend._resolve_discovered_path

        def resolve(path):
            if path == unread:
                fail()
            return real_resolve(path)

        monkeypatch.setattr(backend, "_resolve_discovered_path", resolve)
    else:
        real_scandir = os.scandir

        def entries_with_error(entries):
            entries = {entry.name: entry for entry in entries}
            yield entries[safe.name]
            yield entries["escape"]
            if operation == "scandir-iteration":
                fail()
            yield SimpleNamespace(path=str(unread), is_dir=lambda **kwargs: fail())

        @contextmanager
        def scandir(path):
            with real_scandir(path) as entries:
                yield entries_with_error(entries) if Path(path) == root else entries

        monkeypatch.setattr(os, "scandir", scandir)

    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    try:
        result = backend.grep("needle", "/")
    finally:
        readonly_backend._grep_state.reset(token)

    assert result.error is None
    assert result.matches == [{"path": "/b.txt", "line": 1, "text": "needle safe"}]
    assert result.truncated is (error is PermissionError)
    assert state.incomplete_notice == (
        "Grep could not read all files; results are incomplete." if error is PermissionError else None
    )


@pytest.mark.parametrize("error", [
    pytest.param(None, id="native"),
    pytest.param(OSError(errno.ELOOP, "symlink loop"), id="eloop"),
    pytest.param(RuntimeError("symlink loop"), id="legacy"),
])
def test_python_grep_skips_discovered_symlink_loops(tmp_path, monkeypatch, error):
    loop = tmp_path / "loop"
    loop.symlink_to(loop.name)
    (tmp_path / "safe.txt").write_text("needle safe\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr(backend, "_ripgrep_search", Mock(return_value=None))
    if error is not None:
        real_resolve = backend._resolve_discovered_path

        def resolve(path):
            if path == loop:
                raise error
            return real_resolve(path)

        monkeypatch.setattr(backend, "_resolve_discovered_path", resolve)

    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/", output_mode="content", runtime=SimpleNamespace(tool_call_id="grep-loop"),
    )

    assert message.status == "success"
    assert "needle safe" in message.content
    assert "incomplete" not in message.content


@pytest.mark.parametrize("error", [
    pytest.param(RuntimeError("deepagents returned an invalid artifact prefix"), id="runtime-error"),
    pytest.param(OSError(errno.ELOOP, "policy lookup failed"), id="eloop"),
])
def test_python_grep_reports_incomplete_on_policy_lookup_failure(tmp_path, monkeypatch, error):
    target = tmp_path / "note.txt"
    target.write_text("needle\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    policy = Mock(side_effect=error)
    monkeypatch.setattr(read_policy, "protected_read_denial_reason", policy)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/note.txt", output_mode="content",
        runtime=SimpleNamespace(tool_call_id="grep-policy-error"),
    )

    policy.assert_called_once_with(target, allow_log_file=True)
    assert message.status == "success"
    assert message.content == "Grep could not read all files; results are incomplete."


def test_python_grep_checks_deadline_after_directory_error(tmp_path, monkeypatch, traversal_clock):
    real_scandir = os.scandir

    def scandir(directory):
        if Path(directory) != tmp_path:
            return real_scandir(directory)
        traversal_clock.now = traversal_clock.deadline
        raise PermissionError("slow directory failed to open")

    monkeypatch.setattr(os, "scandir", scandir)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    with pytest.raises(readonly_backend._TraversalDeadlineExceeded):
        list(backend._walk_files(tmp_path, tool="grep", deadline=traversal_clock.deadline))


@pytest.mark.asyncio
@pytest.mark.parametrize("filtering", [False, True], ids=["missing-rg", "protected-read"])
@pytest.mark.parametrize("method", ["grep", "agrep"])
async def test_python_grep_shares_one_deadline_across_routed_roots(
    tmp_path, monkeypatch, traversal_clock, method, filtering,
):
    home = tmp_path / "home"
    route_root = tmp_path / "route"
    home.mkdir()
    route_root.mkdir()
    (home / "first.txt").write_text("needle in home\n")
    (route_root / "late.txt").write_text("needle in route\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: filtering)
    default = _RootAwareFilesystemBackend(
        root_dir=home, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    route = _RootAwareFilesystemBackend(
        root_dir=route_root, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    original_read = _RootAwareFilesystemBackend._read_grep_file
    started = []

    def read(backend, path, deadline):
        started.append((path.name, deadline))
        # Each read fits a fresh budget; together they take exactly one budget.
        traversal_clock.now += _FAKE_TRAVERSAL_BUDGET / 2
        return original_read(backend, path, deadline)

    monkeypatch.setattr(_RootAwareFilesystemBackend, "_read_grep_file", read)
    if not filtering:
        monkeypatch.setattr(readonly_backend.subprocess, "Popen", Mock(side_effect=FileNotFoundError))
    router = FileToolRouter(default=default, routes={"/route/": route})

    result = getattr(router, method)("needle", path="/")
    if method == "agrep":
        result = await result

    assert [name for name, _ in started] == ["first.txt", "late.txt"]
    assert started[0][1] is started[1][1]
    assert started[0][1].deadline == traversal_clock.deadline
    assert result.error is None
    assert result.truncated is True
    assert result.matches == [{"path": "/first.txt", "line": 1, "text": "needle in home"}]


@pytest.mark.parametrize("stop", ["timeout", "busy"])
def test_python_grep_later_root_stop_overrides_unreadable_notice(tmp_path, monkeypatch, traversal_clock, stop):
    home, repo, last = (tmp_path / name for name in ("home", "repo", "last"))
    blocked = home / "blocked"
    blocked.mkdir(parents=True)
    repo.mkdir()
    last.mkdir()
    (home / "first.txt").write_text("needle in home\n")
    (repo / "a.txt").write_text("needle in repo\n")
    late = repo / "z.txt"
    late.write_text("needle after deadline\n")
    default, route, skipped = [
        _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET)
        for root in (home, repo, last)
    ]
    # The final route sees an already-expired deadline, even when the earlier
    # root stopped because it could not acquire a worker.
    router = FileToolRouter(default=default, routes={"/repo/": route, "/z/": skipped})
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    real_scandir = os.scandir

    def scandir(path):
        if Path(path) == blocked:
            traversal_clock.now += 1
            raise PermissionError("unreadable directory in home")
        return real_scandir(path)

    monkeypatch.setattr(os, "scandir", scandir)
    if stop == "timeout":
        real_read = route._read_grep_file

        def read(path, deadline):
            assert deadline.deadline == traversal_clock.deadline
            if path == late:
                traversal_clock.now = deadline.deadline
            return real_read(path, deadline)

        monkeypatch.setattr(route, "_read_grep_file", read)
        notice = "Grep timed out; results are incomplete. Narrow the path or pattern."
    else:
        real_slots = readonly_backend._traversal_worker_slots

        def acquire(*, timeout):
            assert timeout == _FAKE_TRAVERSAL_BUDGET - 1
            traversal_clock.now += timeout
            return False

        busy_slots = SimpleNamespace(acquire=Mock(side_effect=acquire))
        monkeypatch.setattr(
            readonly_backend, "_traversal_worker_slots", lambda root: busy_slots if root == repo else real_slots(root),
        )
        notice = "Grep could not continue because file workers are busy; results are incomplete. Retry later."

    tool = next(tool for tool in MimirFilesystemMiddleware(backend=router).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/", output_mode="content", runtime=SimpleNamespace(tool_call_id="routed-grep-stop"),
    )

    assert message.status == "success"
    assert "needle in home" in message.content
    assert ("needle in repo" in message.content) is (stop == "timeout")
    assert "needle after deadline" not in message.content
    assert notice in message.content
    assert "Grep could not read all files" not in message.content


def test_python_grep_stops_context_reads_at_shared_deadline(tmp_path, monkeypatch, traversal_clock):
    for name in ("a.txt", "b.txt"):
        (tmp_path / name).write_text("needle\ncontext line\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    original_read = backend._read_discovered_grep_context
    context_reads = []

    class LateContext(list):
        def __iter__(self):
            pytest.fail("grep consumed context returned after the deadline")

    def read_context(path, *args):
        context_reads.append(path)
        result = original_read(path, *args)
        assert result == [(1, "needle"), (2, "context line")]
        traversal_clock.now = traversal_clock.deadline
        return LateContext(result)

    monkeypatch.setattr(backend, "_read_discovered_grep_context", read_context)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/", output_mode="content", after_context=1,
        runtime=SimpleNamespace(tool_call_id="grep-context-deadline"),
    )

    assert context_reads == [tmp_path / "a.txt"]
    assert "results are incomplete" in message.content
    assert "/a.txt" in message.content and "/b.txt" in message.content
    assert "context line" not in message.content


def test_python_grep_timeout_does_not_restore_a_policy_refused_match(tmp_path, monkeypatch, traversal_clock):
    private, safe = tmp_path / "a.txt", tmp_path / "b.txt"
    private.write_text("needle private\nprivate context\n")
    safe.write_text("needle safe\nsafe context\n")
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    real_context = backend._read_discovered_grep_context
    policy = Mock(side_effect=[None, None, "protected_read_result"])
    monkeypatch.setattr(read_policy, "protected_read_result_reason", policy)
    denial = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denial)

    def read_context(path, *args):
        if path == safe:
            traversal_clock.now = traversal_clock.deadline
        return real_context(path, *args)

    monkeypatch.setattr(backend, "_read_discovered_grep_context", read_context)
    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    capture = begin_protected_result_capture()
    try:
        result = backend.grep("needle", "/", after_context=1)
    finally:
        provenance = end_protected_result_capture(capture)
        readonly_backend._grep_state.reset(token)

    denial.assert_called_once_with("grep", str(private), "protected_read_result")
    assert result.error is None and result.truncated
    assert state.incomplete_notice.startswith("Grep timed out;")
    assert result.matches == [{"path": "/b.txt", "line": 1, "text": "needle safe"}]
    assert [source.resource_id for source in provenance.sources] == [str(safe)]


@pytest.mark.parametrize("filtering", [False, True], ids=["unfiltered", "protected-read"])
def test_grep_named_fifo_does_not_search_parent(tmp_path, monkeypatch, filtering):
    fifo = tmp_path / "named-pipe"
    os.mkfifo(fifo)
    (tmp_path / "neighbor.txt").write_text("needle in neighboring file\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: filtering)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    rg = Mock(return_value=None)
    monkeypatch.setattr(backend, "_ripgrep_search", rg)

    result = backend.grep("needle", "/named-pipe")

    assert result.error is None
    assert result.matches == []
    assert result.truncated is False
    rg.assert_not_called()


@pytest.mark.parametrize("filtering", [False, True], ids=["missing-rg", "protected-read"])
def test_python_grep_checks_deadline_between_bounded_file_reads(
    tmp_path, monkeypatch, traversal_clock, filtering,
):
    first = tmp_path / "a.txt"
    first.write_text("needle safe\n")
    slow = tmp_path / "b.txt"
    slow.write_text("needle unverified\n" + "padding\n" * 30_000)
    late = tmp_path / "c.txt"
    late.write_text("needle after deadline\n")
    real_fdopen = os.fdopen
    slow_inode = slow.stat().st_ino
    read_sizes = []

    class SlowReader(io.BufferedReader):
        def read1(self, size=-1):
            read_sizes.append(size)
            chunk = super().read1(size)
            traversal_clock.now = traversal_clock.deadline
            return chunk

    def fdopen(fd, mode, **kwargs):
        handle = real_fdopen(fd, mode, **kwargs)
        return SlowReader(handle) if os.fstat(fd).st_ino == slow_inode else handle

    monkeypatch.setattr(os, "fdopen", fdopen)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: filtering)
    if not filtering:
        monkeypatch.setattr(readonly_backend.subprocess, "Popen", Mock(side_effect=FileNotFoundError))
    check_read = Mock(wraps=read_policy.protected_read_result_reason)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check_read)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )

    result = backend.grep("needle", "/")

    assert result.truncated is True
    assert result.matches == [{"path": "/a.txt", "line": 1, "text": "needle safe"}]
    assert len(read_sizes) == 1
    assert 0 < read_sizes[0] < slow.stat().st_size
    if filtering:
        check_read.assert_called_once_with(first, text="needle safe\n")
    else:
        check_read.assert_not_called()


def test_python_grep_does_not_return_matches_from_a_file_that_outgrows_the_read_cap(
    tmp_path, monkeypatch, traversal_clock,
):
    target = tmp_path / "growing.txt"
    target.write_text("needle before file grew\n")
    real_fstat = os.fstat
    inode = target.stat().st_ino
    grew = False

    def fstat(fd):
        nonlocal grew
        metadata = real_fstat(fd)
        if metadata.st_ino == inode and not grew:
            grew = True
            with target.open("a") as handle:
                handle.write("padding\n" * 2_000 + "ghp_" + "a" * 30 + "\n")
        return metadata

    monkeypatch.setattr(os, "fstat", fstat)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend.max_file_size_bytes = 8_192

    result = backend.grep("needle", "/growing.txt")

    assert grew
    assert result.matches == []


def test_python_grep_rechecks_that_opened_file_is_regular(tmp_path, monkeypatch, traversal_clock):
    target = tmp_path / "swapped.txt"
    target.write_text("needle from unverified descriptor\n")
    real_fstat = os.fstat
    inode = target.stat().st_ino

    def fstat(fd):
        metadata = real_fstat(fd)
        if metadata.st_ino != inode:
            return metadata
        # Simulate a file replaced by a device between the path and descriptor checks.
        return SimpleNamespace(st_mode=stat.S_IFCHR, st_size=metadata.st_size)

    monkeypatch.setattr(os, "fstat", fstat)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend.grep("needle", "/swapped.txt").matches == []


def test_grep_reads_refuse_non_regular_descriptors_before_reading(tmp_path, monkeypatch):
    target = tmp_path / "fifo"
    os.mkfifo(target)
    real_open = os.open

    def open_file(path, flags, *args, **kwargs):
        if path == target.name:
            assert flags & os.O_NONBLOCK
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_file)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend._read_grep_file(target, None) is None
    assert backend._read_ripgrep_context_lines(target, iter([1]), None) is None


@pytest.mark.parametrize("removed", [False, True], ids=["unreadable", "removed"])
def test_python_grep_keeps_readable_matches_when_file_open_fails(tmp_path, monkeypatch, removed):
    blocked = tmp_path / "blocked.txt"
    blocked.write_text("needle hidden\n")
    (tmp_path / "safe.txt").write_text("needle safe\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_open = os.open

    def open_file(path, flags, *args, **kwargs):
        if path == blocked.name and kwargs.get("dir_fd") is not None:
            if not removed:
                raise PermissionError("file denied")
            blocked.unlink()
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_file)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/", output_mode="content", runtime=SimpleNamespace(tool_call_id="grep-open-error"),
    )

    assert message.status == "success"
    assert "needle safe" in message.content
    assert "blocked.txt" not in message.content
    if removed:
        assert not blocked.exists()
        assert "incomplete" not in message.content
    else:
        assert "Grep could not read all files; results are incomplete." in message.content


def test_python_grep_uses_search_only_directory_opens_when_o_path_is_unavailable(tmp_path, monkeypatch):
    target = tmp_path / "note.txt"
    target.write_text("needle\n")
    real_open = os.open
    dir_opens = []
    # Simulate O_SEARCH with the platform's search-only flag so this also
    # works when a pytest ancestor is searchable but not readable.
    search_flag = getattr(os, "O_PATH", getattr(os, "O_SEARCH", os.O_CLOEXEC))
    monkeypatch.delattr(os, "O_PATH", raising=False)
    monkeypatch.setattr(os, "O_SEARCH", search_flag, raising=False)

    def open_file(path, flags, *args, **kwargs):
        if flags & os.O_DIRECTORY:
            dir_opens.append(flags)
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_file)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend._read_grep_file(target, None) == "needle\n"
    assert dir_opens and all((flags & search_flag) == search_flag for flags in dir_opens)


def test_python_grep_decodes_invalid_utf8_in_text_files(tmp_path, monkeypatch):
    (tmp_path / "latin.txt").write_bytes(b"needle caf\xe9\n")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend.grep("needle", "/").matches == [{"path": "/latin.txt", "line": 1, "text": "needle caf\ufffd"}]


def test_python_grep_checks_policy_against_the_target_it_read(tmp_path, monkeypatch):
    public = tmp_path / "public"
    protected = tmp_path / "protected"
    public.mkdir()
    protected.mkdir()
    candidate = public / "note.txt"
    target = protected / candidate.name
    candidate.write_text("ordinary note\n")
    target.write_text("needle from a protected target\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_resolve = backend._resolve_discovered_path
    real_read = backend._read_grep_file

    def resolve(path):
        assert path == candidate
        public.rename(tmp_path / "original")
        public.symlink_to(protected, target_is_directory=True)
        return real_resolve(path)

    def read(path, deadline):
        assert path == target
        content = real_read(path, deadline)
        public.unlink()
        (tmp_path / "original").rename(public)
        return content

    policy = Mock(side_effect=lambda path, **kwargs: "protected_read_result" if path == target else None)
    monkeypatch.setattr(backend, "_resolve_discovered_path", resolve)
    monkeypatch.setattr(backend, "_read_grep_file", read)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", policy)

    result = backend.grep("needle", "/public")

    assert result.error is None
    assert result.matches == []
    policy.assert_called_once_with(target, text="needle from a protected target\n")


@pytest.mark.parametrize("link_component", ["file", "parent"])
def test_grep_read_does_not_follow_replacement_links(tmp_path, monkeypatch, link_component):
    victim = tmp_path / "victim"
    victim.mkdir()
    (victim / "note.txt").write_text("private needle\n")
    expected_dir = tmp_path / "expected"
    path = expected_dir / "note.txt"
    if link_component == "file":
        expected_dir.mkdir()
        path.symlink_to(victim / path.name)
    else:
        expected_dir.symlink_to(victim, target_is_directory=True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    fdopen = Mock(wraps=os.fdopen)
    monkeypatch.setattr(os, "fdopen", fdopen)

    with pytest.raises(OSError):
        backend._read_grep_file(path, None)
    with pytest.raises(OSError):
        backend._read_ripgrep_context_lines(path, iter([1]), None)

    fdopen.assert_not_called()


@pytest.mark.parametrize("other_match", [False, True], ids=["only-match", "other-route-matches"])
@pytest.mark.parametrize("swapped", [False, True], ids=["removed", "swapped"])
def test_python_grep_reports_incomplete_when_match_source_changes(tmp_path, monkeypatch, other_match, swapped):
    home = tmp_path / "home"
    home.mkdir()
    lost = home / "lost.txt"
    lost.write_text("needle in disappearing file\n")
    route = tmp_path / "route"
    route.mkdir()
    safe = route / "safe.txt"
    if other_match:
        safe.write_text("needle in verified file\n")
    replacement = home / "replacement.bak"
    if swapped:
        replacement.write_text("different file\n")
    backend = FileToolRouter(
        default=WriteGuardBackend(home, ["state"]),
        routes=build_file_tool_routes([(str(route), "ro")]),
    )
    real_check = read_policy.protected_read_result_reason

    def check_then_unlink(path, **kwargs):
        reason = real_check(path, **kwargs)
        if path == lost:
            assert reason is None
            lost.unlink()
            if swapped:
                lost.symlink_to(replacement)
        return reason

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check_then_unlink)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    token = begin_protected_result_capture()
    try:
        message = tool.func(
            pattern="needle", path="/", output_mode="content",
            runtime=SimpleNamespace(tool_call_id="lost-match"),
        )
    finally:
        provenance = end_protected_result_capture(token)

    if swapped:
        assert lost.readlink() == replacement
    else:
        assert not lost.exists()
    assert message.status == "success"
    assert "Grep could not verify a match source; results are incomplete." in message.content
    assert "No matches found" not in message.content
    assert "lost.txt" not in message.content
    assert "needle in disappearing file" not in message.content
    assert ("needle in verified file" in message.content) is other_match
    assert [source.resource_id for source in provenance.sources] == ([str(safe)] if other_match else [])


@pytest.mark.parametrize("limit", ["files", "requested-matches", "backend-matches", "unreadable-first"])
def test_python_grep_retains_first_incomplete_reason(tmp_path, monkeypatch, limit):
    lost, safe, later = (tmp_path / name for name in ("a.txt", "b.txt", "c.txt"))
    lost.write_text("needle in disappearing file\n")
    safe.write_text("needle first\nneedle second\n")
    later.write_text("needle past the limit\n")
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True,
        max_scan_files=2 if limit == "files" else 100,
        max_grep_matches=1 if limit == "backend-matches" else 100,
    )
    real_sources = backend._read_path_sources

    def sources(paths, **kwargs):
        if paths == [lost]:
            lost.unlink()
        return real_sources(paths, **kwargs)

    monkeypatch.setattr(backend, "_read_path_sources", sources)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    if limit == "unreadable-first":
        blocked = tmp_path / "0.txt"
        blocked.touch()
        resolve = backend._resolve_discovered_path

        def fail_lookup(path):
            if path == blocked:
                raise PermissionError("lookup failed before source loss")
            return resolve(path)

        monkeypatch.setattr(backend, "_resolve_discovered_path", fail_lookup)
    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    try:
        result = backend.grep("needle", "/", max_count=1 if limit == "requested-matches" else None)
    finally:
        readonly_backend._grep_state.reset(token)

    assert not lost.exists()
    assert result.truncated is True
    assert result.error is None
    expected = ["needle first"]
    if limit in ("files", "unreadable-first"):
        expected.append("needle second")
    if limit == "unreadable-first":
        expected.append("needle past the limit")
    assert [match["text"] for match in result.matches] == expected
    assert state.incomplete_notice == (
        "Grep could not read all files; results are incomplete." if limit == "unreadable-first"
        else "Grep could not verify a match source; results are incomplete."
    )


@pytest.mark.parametrize("unreadable", [False, True], ids=["match-limit", "unreadable-file"])
def test_python_grep_context_notice_precedence(tmp_path, monkeypatch, unreadable):
    target = tmp_path / "note.txt"
    target.write_text("needle first\nneedle second\n")
    if unreadable:
        (tmp_path / "blocked.txt").write_text("needle unreadable\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_open = os.open
    target_opens = 0

    def open_file(path, flags, *args, **kwargs):
        nonlocal target_opens
        if kwargs.get("dir_fd") is not None:
            if path == "blocked.txt":
                raise PermissionError("could not scan file")
            if path == target.name:
                target_opens += 1
                if target_opens == 2:
                    raise PermissionError("could not reopen for context")
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_file)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    try:
        result = backend.grep("needle", "/", after_context=1, max_count=1)
    finally:
        readonly_backend._grep_state.reset(token)

    assert target_opens == 2
    assert result.error is None and result.truncated
    assert result.matches == [{"path": "/note.txt", "line": 1, "text": "needle first"}]
    assert state.incomplete_notice == (
        "Grep could not read all files; results are incomplete." if unreadable
        else "Grep could not recover all requested context; results are incomplete."
    )


def test_python_grep_reports_incomplete_when_file_disappears_before_context(tmp_path, monkeypatch):
    target = tmp_path / "note.txt"
    target.write_text("needle\ncontext line\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    original_read = backend._read_discovered_grep_context

    def unlink_then_read(path, *args):
        assert path == target
        target.unlink()
        return original_read(path, *args)

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(backend, "_read_discovered_grep_context", unlink_then_read)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/", output_mode="content", after_context=1,
        runtime=SimpleNamespace(tool_call_id="lost-context"),
    )

    assert not target.exists()
    assert message.status == "success"
    assert message.content == "Grep could not verify a match source; results are incomplete."


@pytest.mark.parametrize(
    "failure", ["protected-model", "policy-denial", "policy-error", "unknown-source", "changed-target", None],
)
def test_grep_context_checks_target_policy_and_provenance(tmp_path, monkeypatch, failure):
    from mimir import memory_proposals

    target = tmp_path / "note.txt"
    target.write_text("needle\ncontext\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    if failure == "changed-target":
        target.rename(tmp_path / "changed.txt")
        target.symlink_to("changed.txt")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(memory_proposals, "is_protected_model_path", lambda path: failure == "protected-model")
    policy = Mock(
        return_value="protected_read_result" if failure == "policy-denial" else None,
        side_effect=OSError("could not verify context") if failure == "policy-error" else None,
    )
    monkeypatch.setattr(read_policy, "protected_read_result_reason", policy)
    denial = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denial)
    read = Mock(wraps=backend._read_grep_file)
    monkeypatch.setattr(backend, "_read_grep_file", read)
    if failure == "unknown-source":
        monkeypatch.setattr(backend, "_read_path_sources", Mock(return_value=None))

    token = begin_protected_result_capture()
    try:
        lines = backend._read_discovered_grep_context(target, [(1, 2)], 2, None, False)
    finally:
        provenance = end_protected_result_capture(token)

    if failure is None:
        assert lines == [(1, "needle"), (2, "context")]
        assert [source.resource_id for source in provenance.sources] == [str(target)]
    else:
        assert lines is None
        assert provenance is None
    if failure in ("protected-model", "changed-target"):
        read.assert_not_called()
        policy.assert_not_called()
    if failure == "policy-denial":
        denial.assert_called_once_with("grep", str(target), "protected_read_result")
    else:
        denial.assert_not_called()


@pytest.mark.parametrize("invalidate", [False, True], ids=["context-source", "invalid-context-capture"])
def test_context_provenance_is_propagated_only_when_verified(tmp_path, monkeypatch, invalidate):
    target = tmp_path / "note.txt"
    target.write_text("needle\ncontext\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    context_read = backend._read_discovered_grep_context
    context_source = access_control.protected_result_source(
        None, principal="filesystem", domain="filesystem",
        resource_id="additional-context-source", bridge_instance="filesystem",
    )

    def read(*args):
        lines = context_read(*args)
        access_control.publish_protected_result((context_source,))
        if invalidate:
            access_control.invalidate_protected_result_capture()
        return lines

    monkeypatch.setattr(backend, "_read_discovered_grep_context", read)
    capture = begin_protected_result_capture()
    try:
        result = backend.grep("needle", "/", after_context=1)
    finally:
        provenance = end_protected_result_capture(capture)

    assert result.truncated is invalidate
    assert [match["text"] for match in result.matches] == (["needle"] if invalidate else ["needle", "context"])
    assert [source.resource_id for source in provenance.sources] == (
        [str(target)] if invalidate else [str(target), "additional-context-source"]
    )


def test_python_grep_closes_descriptor_when_fdopen_fails(tmp_path, monkeypatch, traversal_clock):
    target = tmp_path / "note.txt"
    target.write_text("needle\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    opened = []

    def fail_fdopen(fd, mode, **kwargs):
        opened.append(fd)
        raise OSError("could not wrap descriptor")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fdopen", fail_fdopen)
        with pytest.raises(OSError, match="could not wrap descriptor"):
            backend._read_grep_file(target, traversal_clock.deadline)

    (fd,) = opened
    try:
        os.fstat(fd)
    except OSError as error:
        assert error.errno == errno.EBADF
    else:
        os.close(fd)
        pytest.fail("grep left the raw descriptor open after fdopen failed")


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["ls", "grep"])
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_traversal_propagates_github_author_trust_cause(tmp_path, monkeypatch, operation, use_async):
    directory = tmp_path / "notes"
    directory.mkdir()
    (directory / "note.txt").write_text("needle\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    cause = "collaborator_transport"

    def check(path, **kwargs):
        pollers._github_author_trust_cause.set(cause)
        if operation == "grep":
            raise RuntimeError("trust check raised")
        return "protected_read_result"

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)

    token = pollers._github_author_trust_cause.set("membership_transport")
    try:
        if operation == "grep":
            with pytest.raises(RuntimeError, match="trust check raised"):
                if use_async:
                    await backend.agrep("needle", "/notes/note.txt")
                else:
                    backend.grep("needle", "/notes/note.txt")
        else:
            result = await backend.als("/notes") if use_async else backend.ls("/notes")
            assert result.error is not None
            assert not result.entries
        assert pollers.github_author_trust_cause() == cause
    finally:
        pollers._github_author_trust_cause.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["ls", "glob", "read"])
async def test_async_file_results_publish_once_off_loop_and_return_context(tmp_path, monkeypatch, operation):
    (tmp_path / "note.txt").write_text("needle\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    caller = threading.get_ident()
    threads = []
    publish = access_control.publish_protected_result
    listing = backend.ls
    check_root = backend._is_outside_root
    root_checks = []

    def observe_publish(*args, **kwargs):
        threads.append(threading.get_ident())
        publish(*args, **kwargs)
        pollers._github_author_trust_cause.set("collaborator_transport")

    def observe_listing(path):
        assert threading.get_ident() != caller
        return listing(path)

    def observe_root_check(path):
        assert threading.get_ident() != caller
        root_checks.append(path)
        return check_root(path)

    monkeypatch.setattr(access_control, "publish_protected_result", observe_publish)
    monkeypatch.setattr(backend, "ls", observe_listing)
    monkeypatch.setattr(backend, "_is_outside_root", observe_root_check)
    token = pollers._github_author_trust_cause.set("membership_transport")
    try:
        if operation == "ls":
            result = await backend.als("/")
            assert [entry["path"] for entry in result.entries] == ["/note.txt"]
        elif operation == "glob":
            result = await backend.aglob("*.txt", "/")
            assert [match["path"] for match in result.matches] == ["/note.txt"]
        else:
            result = await backend.aread("/note.txt")
            assert "needle" in result.file_data["content"]
        # In aread the first step only checks policy. The second step publishes.
        assert pollers.github_author_trust_cause() == "collaborator_transport"
    finally:
        pollers._github_author_trust_cause.reset(token)
    assert result.error is None
    assert root_checks == {"ls": ["/"], "glob": [], "read": ["/note.txt", "/note.txt"]}[operation]
    [publisher] = threads
    assert publisher != caller


def test_traversal_budget_remaining_is_capped_after_github_check(traversal_clock):
    budget = readonly_backend._TraversalBudget(traversal_clock.deadline)
    with budget.pause():
        traversal_clock.now += 29

    assert budget.deadline - traversal_clock.now > 1
    assert budget.remaining() == 1


def test_traversal_budget_refuses_to_pause_at_github_deadline(traversal_clock):
    budget = readonly_backend._TraversalBudget(traversal_clock.deadline)
    traversal_clock.now += 30

    with pytest.raises(readonly_backend._GitHubSearchDeadlineExceeded):
        with budget.pause():
            pytest.fail("started a GitHub check at the search deadline")


def test_traversal_worker_wait_reports_github_deadline_when_pool_is_full(tmp_path, monkeypatch, traversal_clock):
    budget = readonly_backend._TraversalBudget(traversal_clock.deadline)
    with budget.pause():
        traversal_clock.now += 29

    def acquire(*, timeout):
        # Simulate a saturated pool waiting out the last second.
        assert timeout == 1
        traversal_clock.now += timeout
        return False

    slots = SimpleNamespace(acquire=acquire, release=Mock())
    monkeypatch.setattr(readonly_backend, "_traversal_worker_slots", lambda root: slots)
    work = Mock()

    with pytest.raises(readonly_backend._GitHubSearchDeadlineExceeded):
        readonly_backend._run_before_traversal_deadline(tmp_path, budget, work)

    work.assert_not_called()
    slots.release.assert_not_called()


def test_traversal_worker_reports_github_deadline_while_file_read_is_blocked(tmp_path, monkeypatch, traversal_clock):
    budget = readonly_backend._TraversalBudget(traversal_clock.deadline)
    with budget.pause():
        traversal_clock.now += 29
    target = tmp_path / "note.txt"
    target.write_text("needle\n")
    reading = threading.Event()
    release = threading.Event()
    worker_futures = []
    wait_for = budget.wait_for

    def read_file():
        reading.set()
        assert release.wait(timeout=10)
        return target.read_text()

    def wait_at_deadline(future):
        worker_futures.append(future)
        assert reading.wait(timeout=5)
        traversal_clock.now += 1
        return wait_for(future)

    monkeypatch.setattr(budget, "wait_for", wait_at_deadline)
    try:
        with pytest.raises(readonly_backend._GitHubSearchDeadlineExceeded):
            readonly_backend._run_before_traversal_deadline(tmp_path, budget, read_file)
        [future] = worker_futures
        assert not future.done()
    finally:
        release.set()
        assert not wait(worker_futures, timeout=5).not_done


@pytest.mark.parametrize("operation", ["ls", "grep"])
def test_many_live_checks_reach_wall_clock_search_limit(tmp_path, monkeypatch, traversal_clock, operation):
    for number in range(50):
        (tmp_path / f"{number:02}.txt").write_text("needle\n")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    checked = []
    continued = []

    def check(path, **kwargs):
        if path != tmp_path:
            with access_control.live_pr_trust_check():
                traversal_clock.now += 4
                checked.append(path.name)
            continued.append(path.name)
        return None

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == operation)
    args = {"pattern": "needle"} if operation == "grep" else {}
    message = tool.func(path="/", runtime=SimpleNamespace(tool_call_id="github-wall-clock"), **args)

    assert message.status == "success"
    assert "GitHub checks reached the 30-second limit" in message.content
    assert "incomplete" in message.content
    if operation == "grep":
        assert message.content.endswith("Narrow the path.")
    # The eighth check started at 28s, finished at 32s, and no more work began.
    assert len(checked) == 8
    assert traversal_clock.now == 132
    assert continued == checked[:-1]
    assert all(name in message.content for name in checked[:-1])
    assert checked[-1] not in message.content


@pytest.mark.parametrize("operation", ["ls", "grep"])
async def test_search_filesystem_stall_times_out_after_live_check(tmp_path, monkeypatch, operation):
    (tmp_path / "note.txt").write_text("needle\n")
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, ls_timeout_seconds=0.5, grep_timeout_seconds=0.5,
    )
    loop = asyncio.get_running_loop()
    stalled, unstalled = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    checked = threading.Event()

    def check(path, **kwargs):
        if path != tmp_path:
            with access_control.live_pr_trust_check():
                checked.set()
        return None

    method = "_ls_entry_info" if operation == "ls" else "_read_path_sources"
    filesystem = getattr(backend, method)

    def stall(*args, **kwargs):
        assert checked.is_set()
        loop.call_soon_threadsafe(stalled.set)
        try:
            assert release.wait(timeout=5)
            return filesystem(*args, **kwargs)
        finally:
            loop.call_soon_threadsafe(unstalled.set)

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    monkeypatch.setattr(backend, method, stall)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == operation)
    args = {"pattern": "needle"} if operation == "grep" else {}
    call = asyncio.create_task(tool.coroutine(
        path="/", runtime=SimpleNamespace(tool_call_id="post-check-stall"), **args,
    ))
    try:
        await asyncio.wait_for(stalled.wait(), timeout=3)
        message = await asyncio.wait_for(call, timeout=2)
        assert "timed out" in message.content and "incomplete" in message.content
        assert "GitHub" not in message.content and "note.txt" not in message.content
    finally:
        release.set()
        await asyncio.gather(call, return_exceptions=True)
        if stalled.is_set():
            await asyncio.wait_for(unstalled.wait(), timeout=5)


@pytest.mark.parametrize("operation", ["ls", "grep"])
def test_search_waits_without_spending_filesystem_budget_during_live_check(tmp_path, monkeypatch, operation):
    (tmp_path / "note.txt").write_text("needle\n")
    budget_seconds = 5
    simulated_check_time = 0
    clock = SimpleNamespace(monotonic=lambda: time.monotonic() + simulated_check_time)
    monkeypatch.setattr(readonly_backend, "time", clock)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, ls_timeout_seconds=budget_seconds, grep_timeout_seconds=budget_seconds,
    )
    waiting_during_check = threading.Event()
    timeouts_during_check = []

    def check(path, **kwargs):
        nonlocal simulated_check_time
        if path != tmp_path:
            with access_control.live_pr_trust_check():
                assert waiting_during_check.wait(timeout=3)
                simulated_check_time += budget_seconds + 1
        return None

    wait_for = readonly_backend._TraversalBudget.wait_for

    def observe_wait(budget, future):
        condition_wait = budget.changed.wait

        def wait_with_timeout(timeout=None):
            if budget.paused_at is not None:
                timeouts_during_check.append(timeout)
                waiting_during_check.set()
            return condition_wait(timeout)

        budget.changed.wait = wait_with_timeout
        return wait_for(budget, future)

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    monkeypatch.setattr(readonly_backend._TraversalBudget, "wait_for", observe_wait)

    if operation == "ls":
        result = backend.ls("/")
        assert [entry["path"] for entry in result.entries] == ["/note.txt"]
        assert not getattr(result, "incomplete_notice", None)
    else:
        result = backend.grep("needle", "/")
        assert result.matches and not result.truncated
    assert result.error is None
    assert timeouts_during_check and all(timeout is None for timeout in timeouts_during_check)


@pytest.mark.parametrize("operation", ["als", "aglob", "agrep"])
async def test_search_limits_per_file_denial_events_by_call_and_reason(tmp_path, monkeypatch, operation):
    tool = operation.removeprefix("a")
    default_root = tmp_path / "default"
    default_root.mkdir()
    backend = _RootAwareFilesystemBackend(root_dir=default_root, virtual_mode=True)
    if tool != "ls":
        # Both roots contribute to one call's event allowance.
        routed_root = tmp_path / "routed"
        routed_root.mkdir()
        backend = FileToolRouter(default=backend, routes={
            "/mount/": _RootAwareFilesystemBackend(root_dir=routed_root, virtual_mode=True),
        })
    else:
        routed_root = default_root
    for number in range(13):
        root = default_root if number % 2 else routed_root
        (root / f"restricted-{number}.pem").write_text("needle\n")
    for number in range(15):
        root = default_root if number % 2 else routed_root
        (root / f"private-{number}.txt").write_text("needle\n")
    (default_root / "public.txt").write_text("needle\n")
    reason_for_result = read_policy.protected_read_result_reason
    events = []

    def check(path, **kwargs):
        if path.name.startswith("private-"):
            return "protected_read_result"
        return reason_for_result(path, **kwargs)

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    monkeypatch.setattr("mimir.tools.budget_gate._emit_event_sync", lambda kind, **fields: events.append((kind, fields)))

    args = {"ls": ("/",), "glob": ("*", "/"), "grep": ("needle", "/")}[tool]
    for _ in range(2):
        events.clear()
        result = await getattr(backend, operation)(*args)
        assert result.error is None
        entries = result.entries if tool == "ls" else result.matches
        assert [entry["path"] for entry in entries] == ["/public.txt"]
        denials = [event for kind, event in events if kind == "hard_boundary_denied"]
        assert len(denials) == 22
        assert {event["tool"] for event in denials} == {tool}
        for reason, omitted in [("protected_name_match", 3), ("protected_read_result", 5)]:
            details = [event for event in denials if event["reason"] == reason]
            assert len(details) == 11 and len({event["target"] for event in details[:-1]}) == 10
            assert all(event["target"] and "omitted_count" not in event for event in details[:-1])
            assert details[-1]["target"] is None and details[-1]["omitted_count"] == omitted


def test_worker_error_after_deadline_is_a_timeout_without_its_trust_cause(
    tmp_path, monkeypatch, traversal_clock,
):
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    target = tmp_path / "note.txt"
    target.write_text("needle\n")
    worker_futures = []

    def check(path, **kwargs):
        assert path == target
        traversal_clock.now = traversal_clock.deadline
        pollers._github_author_trust_cause.set("collaborator_transport")
        raise RuntimeError("late trust check failed")

    def wait_for_completed_worker(budget, future):
        # Deliver the worker's exception to the caller, rather than simulating
        # the caller giving up before the worker exits.
        worker_futures.append(future)
        assert not wait((future,), timeout=5).not_done
        return True

    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    monkeypatch.setattr(readonly_backend._TraversalBudget, "wait_for", wait_for_completed_worker)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    token = pollers._github_author_trust_cause.set("membership_transport")
    try:
        message = tool.func(pattern="needle", path="/", runtime=SimpleNamespace(tool_call_id="late-error"))
        assert pollers.github_author_trust_cause() == "membership_transport"
    finally:
        pollers._github_author_trust_cause.reset(token)

    (future,) = worker_futures
    error = future.exception()
    assert isinstance(error, readonly_backend._TraversalDeadlineExceeded)
    assert isinstance(error.__context__, RuntimeError)
    assert message.status == "success"
    assert message.content == "Grep timed out; results are incomplete. Narrow the path or pattern."


@pytest.mark.parametrize("operation", ["grep", "ls"])
def test_grep_and_ls_return_at_deadline_while_file_check_is_blocked(
    tmp_path, monkeypatch, traversal_clock, operation,
):
    first = tmp_path / "a.txt"
    first.write_text("needle safe\n")
    slow = tmp_path / "b.txt"
    slow.write_text("needle private\nghp_" + "a" * 30 + "\n")
    last = tmp_path / "c.txt"
    last.write_text("needle after deadline\n")
    real_check = read_policy.protected_read_result_reason
    checking = threading.Event()
    release = threading.Event()
    worker_futures = []
    checked = []

    def check_read(path, **kwargs):
        checked.append(path)
        if path == slow:
            checking.set()
            assert release.wait(timeout=10)
            pollers._github_author_trust_cause.set("collaborator_transport")
        return real_check(path, **kwargs)

    def wait_at_deadline(budget, future):
        worker_futures.append(future)
        assert budget.remaining() == _FAKE_TRAVERSAL_BUDGET
        assert checking.wait(timeout=5)
        traversal_clock.now = traversal_clock.deadline
        return future.done()

    real_scandir = os.scandir

    @contextmanager
    def sorted_scandir(path):
        with real_scandir(path) as entries:
            yield iter(sorted(entries, key=lambda entry: entry.name))

    monkeypatch.setattr(os, "scandir", sorted_scandir)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check_read)
    monkeypatch.setattr(readonly_backend._TraversalBudget, "wait_for", wait_at_deadline)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True,
        grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )

    cause_token = pollers._github_author_trust_cause.set("membership_transport")
    try:
        captured = begin_protected_result_capture()
        try:
            if operation == "grep":
                result = backend.grep("needle", "/")
            else:
                tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "ls")
                message = tool.func(path="/", runtime=SimpleNamespace(tool_call_id="ls-deadline"))
        finally:
            provenance = end_protected_result_capture(captured)
        if operation == "grep":
            assert result.truncated is True
            assert result.matches == [{"path": "/a.txt", "line": 1, "text": "needle safe"}]
            assert [source.resource_id for source in provenance.sources] == [str(first)]
        else:
            assert message.status == "success"
            assert "listing is incomplete" in message.content
            assert "/a.txt" in message.content
            assert "No files found" not in message.content
            assert "/b.txt" not in message.content
            assert "/c.txt" not in message.content
            assert [source.resource_id for source in provenance.sources] == [str(tmp_path)]
            assert provenance.content_free_error is None
        assert checking.is_set()
        assert not worker_futures[0].done()
    finally:
        try:
            release.set()
            if worker_futures:
                assert not wait(worker_futures, timeout=5).not_done
            observed_cause = pollers.github_author_trust_cause()
        finally:
            pollers._github_author_trust_cause.reset(cause_token)
    assert isinstance(worker_futures[0].exception(), readonly_backend._TraversalDeadlineExceeded)
    assert checked[-2:] == [first, slow]
    assert observed_cause == "membership_transport"


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("deny_verified", [False, True], ids=["allowed", "permission-filtered"])
async def test_routed_ls_timeout_keeps_verified_paths_in_tool_output(
    tmp_path, monkeypatch, traversal_clock, use_async, deny_verified,
):
    route = tmp_path / "route"
    route.mkdir()
    for name in ("one.txt", "two.txt", "three.txt"):
        (route / name).touch()
    real_scandir = os.scandir
    visited = []

    @contextmanager
    def scandir(path):
        def expire_after_first(entries):
            for entry in entries:
                visited.append(entry.name)
                yield entry
                traversal_clock.now = traversal_clock.deadline

        with real_scandir(path) as entries:
            if Path(path) == route:
                yield expire_after_first(sorted(entries, key=lambda entry: entry.name))
            else:
                yield entries

    monkeypatch.setattr(os, "scandir", scandir)
    backend = FileToolRouter(
        default=_RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True),
        routes={"/mount/": _RootAwareFilesystemBackend(
            root_dir=route, virtual_mode=True, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
        )},
    )
    permissions = [FilesystemPermission(operations=["read"], paths=["/mount/one.txt"], mode="deny")]
    middleware = MimirFilesystemMiddleware(backend=backend, permissions=permissions if deny_verified else [])
    tool = next(tool for tool in middleware.tools if tool.name == "ls")

    kwargs = {"path": "/mount", "runtime": SimpleNamespace(tool_call_id="ls-walk-deadline")}
    if use_async:
        message = await tool.ainvoke(kwargs)
    else:
        message = tool.invoke(kwargs)

    assert message.status == "success"
    assert f"ls timed out after {_FAKE_TRAVERSAL_BUDGET}s; listing is incomplete" in message.content
    assert "reading a known file directly" in message.content
    assert visited == ["one.txt", "three.txt"]
    assert ("['/mount/one.txt']" in message.content) is not deny_verified
    assert "three.txt" not in message.content
    assert "No files found" not in message.content


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("obstacle", ["broken-link", "outside-link", "unreadable", "partial-timeout", "empty-timeout"])
async def test_root_ls_preserves_configured_roots_when_home_listing_is_partial(
    tmp_path, monkeypatch, traversal_clock, use_async, obstacle,
):
    home = tmp_path / "home"
    (home / "state").mkdir(parents=True)
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "private.txt").touch()
    default = _RootAwareFilesystemBackend(
        root_dir=home, virtual_mode=True, guard_outside_root=True, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    route = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)
    router = FileToolRouter(default=default, routes={"/repo/": route})
    route_listing = Mock(side_effect=AssertionError("listing synthetic roots must not open the repo"))
    monkeypatch.setattr(route, "ls", route_listing)
    denials = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denials)
    if obstacle.endswith("link"):
        target = outside if obstacle == "outside-link" else home / "missing"
        (home / "unverified").symlink_to(target, target_is_directory=True)
    elif obstacle == "unreadable":
        real_scandir = os.scandir

        def deny_home(path):
            if Path(path) == home:
                raise PermissionError("home listing unavailable")
            return real_scandir(path)

        monkeypatch.setattr(os, "scandir", deny_home)
    else:
        if obstacle == "partial-timeout":
            (home / "unverified").touch()
        real_scandir = os.scandir
        stopped_entry = "state" if obstacle == "empty-timeout" else "unverified"

        @contextmanager
        def scandir(path):
            with real_scandir(path) as entries:
                if Path(path) == home:
                    for_home = iter(sorted(entries, key=lambda entry: entry.name))
                    yield for_home
                else:
                    yield entries

        real_info = default._ls_entry_info

        def info(path, resolved):
            entry = real_info(path, resolved)
            if path.name == stopped_entry:
                traversal_clock.now = traversal_clock.deadline
            return entry

        monkeypatch.setattr(os, "scandir", scandir)
        monkeypatch.setattr(default, "_ls_entry_info", info)

    listing = await router.als("/") if use_async else router.ls("/")
    assert listing.error is None
    assert "listing is incomplete" in listing.incomplete_notice
    routes_only = obstacle in ("empty-timeout", "unreadable")
    expected = ["/repo/"] if routes_only else ["/repo/", "/state/"]
    assert [entry["path"] for entry in listing.entries] == expected

    traversal_clock.now = 100.0
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=router).tools if tool.name == "ls")
    kwargs = {"path": "/", "runtime": SimpleNamespace(tool_call_id="partial-home")}
    capture = begin_protected_result_capture()
    try:
        message = await tool.coroutine(**kwargs) if use_async else tool.func(**kwargs)
    finally:
        provenance = end_protected_result_capture(capture)

    assert message.status == "success"
    assert message.content == f"{expected}\n\n{listing.incomplete_notice}"
    assert provenance.content_free_error is None
    assert [source.resource_id for source in provenance.sources] == ([] if routes_only else [str(home)])
    denials.assert_not_called()
    route_listing.assert_not_called()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_routed_partial_ls_keeps_notice_and_prefixed_paths(tmp_path, use_async):
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    nested = repo / "nested"
    home.mkdir()
    nested.mkdir(parents=True)
    (nested / "ok.txt").touch()
    (nested / "stale").symlink_to("removed")
    router = FileToolRouter(
        default=WriteGuardBackend(home, ["state"]),
        routes={"/repo/": ReadOnlyFilesystemBackend(repo)},
    )
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=router).tools if tool.name == "ls")
    args = {"path": "/repo/nested", "runtime": SimpleNamespace(tool_call_id="routed-partial")}

    message = await tool.coroutine(**args) if use_async else tool.func(**args)

    assert message.status == "success"
    assert message.content == "['/repo/nested/ok.txt']\n\nls could not verify all entries; listing is incomplete."


@pytest.mark.parametrize("operation", ["ls", "grep"])
def test_traversal_waits_for_a_worker_only_within_budget(
    tmp_path, monkeypatch, traversal_clock, operation,
):
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True,
        ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    slots = threading.BoundedSemaphore(1)
    assert slots.acquire(blocking=False)

    def acquire(*, timeout):
        assert timeout == _FAKE_TRAVERSAL_BUDGET
        traversal_clock.now += timeout
        # Simulate the wait on an occupied slot without sleeping in the test.
        return slots.acquire(blocking=False)

    workers = SimpleNamespace(acquire=Mock(side_effect=acquire), release=Mock())
    monkeypatch.setattr(readonly_backend, "_traversal_worker_slots", lambda root: workers)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == operation)
    kwargs = {"pattern": "needle"} if operation == "grep" else {}

    message = tool.func(path="/", runtime=SimpleNamespace(tool_call_id="workers-busy"), **kwargs)

    assert "file workers are busy" in message.content
    assert "incomplete" in message.content
    assert "timed out" not in message.content
    assert "No matches found" not in message.content and "No files found" not in message.content
    workers.acquire.assert_called_once_with(timeout=_FAKE_TRAVERSAL_BUDGET)
    workers.release.assert_not_called()


@pytest.mark.parametrize("before_start", ["copy_context", "Future", "Thread", "start", "deadline"])
def test_traversal_releases_worker_slot_on_prestart_failure(tmp_path, monkeypatch, traversal_clock, before_start):
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(readonly_backend, "_traversal_worker_slots", lambda root: slots)
    failure = Mock(side_effect=RuntimeError("worker setup failed"))
    work = Mock()

    if before_start in ("copy_context", "Future"):
        monkeypatch.setattr(readonly_backend, before_start, failure)
    elif before_start == "Thread":
        monkeypatch.setattr(threading, "Thread", failure)
    elif before_start == "start":
        monkeypatch.setattr(threading.Thread, "start", failure)
    else:
        real_copy = readonly_backend.copy_context

        def copy_at_deadline():
            traversal_clock.now = traversal_clock.deadline
            return real_copy()

        monkeypatch.setattr(readonly_backend, "copy_context", copy_at_deadline)

    expected = readonly_backend._TraversalDeadlineExceeded if before_start == "deadline" else RuntimeError
    with pytest.raises(expected):
        readonly_backend._run_before_traversal_deadline(
            tmp_path, readonly_backend._TraversalBudget(traversal_clock.deadline), work,
        )

    work.assert_not_called()
    assert slots.acquire(blocking=False)
    assert not slots.acquire(blocking=False)
    slots.release()


def test_saturated_traversal_root_does_not_block_ls_or_grep_on_another_root(
    tmp_path, monkeypatch, traversal_clock,
):
    blocked = tmp_path / "blocked"
    healthy = tmp_path / "healthy"
    blocked.mkdir()
    healthy.mkdir()
    (healthy / "note.txt").write_text("needle in healthy root\n")
    stalled_backend = _RootAwareFilesystemBackend(
        root_dir=blocked, virtual_mode=True, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    router = FileToolRouter(
        default=stalled_backend,
        routes={"/healthy/": _RootAwareFilesystemBackend(root_dir=healthy, virtual_mode=True)},
    )
    real_scandir = os.scandir
    scanning = threading.Semaphore(0)
    release = threading.Event()
    worker_futures = []
    capacity = readonly_backend._MAX_TRAVERSAL_WORKERS_PER_ROOT

    def scandir(path):
        if Path(path) == blocked:
            scanning.release()
            assert release.wait(timeout=15)
        return real_scandir(path)

    def wait_with_stalled_root(budget, future):
        if len(worker_futures) < capacity:
            worker_futures.append(future)
            assert scanning.acquire(timeout=5)
            traversal_clock.now += budget.remaining()
            return future.done()
        assert not wait((future,), timeout=5).not_done
        return True

    monkeypatch.setattr(os, "scandir", scandir)
    monkeypatch.setattr(readonly_backend._TraversalBudget, "wait_for", wait_with_stalled_root)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    try:
        for _ in range(capacity):
            assert "ls timed out" in router.ls("/").incomplete_notice
        assert len(worker_futures) == capacity
        assert all(not future.done() for future in worker_futures)
        same_root = _RootAwareFilesystemBackend(root_dir=blocked, virtual_mode=True, ls_timeout_seconds=0.01)
        assert "file workers are busy" in same_root.ls("/").incomplete_notice

        listing = router.ls("/healthy")
        assert listing.error is None
        assert [entry["path"] for entry in listing.entries] == ["/healthy/note.txt"]
        result = router.grep("needle", "/healthy")
        assert result.error is None
        assert result.truncated is False
        assert result.matches == [
            {"path": "/healthy/note.txt", "line": 1, "text": "needle in healthy root"},
        ]
        assert all(not future.done() for future in worker_futures)
    finally:
        release.set()
        assert not wait(worker_futures, timeout=5).not_done


def test_ls_secret_scan_stops_after_first_block_at_deadline(tmp_path, monkeypatch, traversal_clock):
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 32)
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 4)
    path = tmp_path / "unchecked.txt"
    path.write_bytes(b"a second block is available")
    blocks = []

    @contextmanager
    def open_until_deadline(*args, **kwargs):
        with open(*args, **kwargs) as handle:
            def read(size):
                block = handle.read(size)
                blocks.append(block)
                traversal_clock.now = traversal_clock.deadline
                return block

            yield SimpleNamespace(fileno=handle.fileno, read=read)

    monkeypatch.setattr(read_policy, "open", open_until_deadline, raising=False)
    patterns = Mock(wraps=read_policy._read_secret_patterns)
    monkeypatch.setattr(read_policy, "_read_secret_patterns", patterns)
    released = threading.Event()
    slots = SimpleNamespace(acquire=lambda *, timeout: True, release=released.set)
    monkeypatch.setattr(readonly_backend, "_traversal_worker_slots", lambda _root: slots)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET)

    result = backend.ls("/")

    assert released.wait(timeout=5)
    assert "ls timed out" in result.incomplete_notice
    assert not result.entries
    assert blocks == [b"a se"]
    patterns.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("failure", ["timeout", "symlink-loop", "looping-child"])
async def test_ls_without_verified_entries_returns_content_free_error(
    tmp_path, monkeypatch, traversal_clock, use_async, failure,
):
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, guard_outside_root=True,
        ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    path = "/"
    if failure in ("symlink-loop", "looping-child"):
        (tmp_path / "loop").symlink_to("loop")
        if failure == "symlink-loop":
            path = "/loop"
    else:
        (tmp_path / "unverified.txt").touch()
        real_info = backend._ls_entry_info

        def slow_info(*args):
            info = real_info(*args)
            traversal_clock.now = traversal_clock.deadline
            return info

        monkeypatch.setattr(backend, "_ls_entry_info", slow_info)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "ls")
    kwargs = {"path": path, "runtime": SimpleNamespace(tool_call_id="ls-empty")}

    token = begin_protected_result_capture()
    try:
        message = await tool.coroutine(**kwargs) if use_async else tool.func(**kwargs)
    finally:
        provenance = end_protected_result_capture(token)

    assert message.status == "error"
    assert "No files found" not in message.content
    if failure == "timeout":
        assert "unverified.txt" not in message.content
        assert "listing is incomplete" in message.content
    elif failure == "looping-child":
        assert "loop" not in message.content
        assert "listing is incomplete" in message.content
    else:
        assert message.content == "Error: Read denied: unresolved path"
    assert provenance is not None
    assert provenance.sources == ()
    assert message.content == f"Error: {provenance.content_free_error}"
    assert classify_protected_result(
        "ls", {"path": path}, None,
        ToolAuthorization(
            tool_name="ls", decision=OperationDecision.RESOURCE_SCOPED,
            allowed=True, flow_direction=ToolFlowDirection.SOURCE,
        ),
        result=message, provenance=provenance, failed=True,
    ) is None


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("path", ["/loop", "/state/loop"])
@pytest.mark.parametrize("guard_home_root", [False, True], ids=["readonly-route", "home"])
async def test_looping_symlink_returns_read_error(tmp_path, monkeypatch, use_async, path, guard_home_root):
    loop = tmp_path / path.lstrip("/")
    loop.parent.mkdir(exist_ok=True)
    loop.symlink_to(loop.name)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
    if guard_home_root:
        backend = WriteGuardBackend(tmp_path, ["state"], guard_outside_root=True)
    else:
        backend = ReadOnlyFilesystemBackend(tmp_path)

    result = await backend.aread(path) if use_async else backend.read(path)

    assert result.error is not None
    assert result.error.startswith(f"Error reading file '{path}':")
    assert result.file_data is None


@pytest.mark.parametrize("method", ["read", "aread", "edit", "aedit"])
@pytest.mark.parametrize("simulate_runtime_error", [False, True], ids=["native", "runtime-error"])
async def test_absolute_home_symlink_loop_is_refused(tmp_path, monkeypatch, method, simulate_runtime_error):
    state = tmp_path / "state"
    state.mkdir()
    loop = state / "loop.txt"
    loop.symlink_to(loop.name)
    real_resolve = Path.resolve

    def resolve(path, *args, **kwargs):
        if path == loop:
            # Exercise Python 3.11/3.12's error even on newer interpreters.
            raise RuntimeError("symlink loop")
        return real_resolve(path, *args, **kwargs)

    monkeypatch.delenv("MIMIR_HOME", raising=False)
    if simulate_runtime_error:
        monkeypatch.setattr(Path, "resolve", resolve)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = WriteGuardBackend(tmp_path, ["state"], guard_outside_root=True)
    args = ("old", "new") if "edit" in method else ()
    result = getattr(backend, method)(str(loop), *args)
    if method.startswith("a"):
        result = await result

    if "read" in method:
        assert result.error == "Read denied: unresolved path"
        assert result.file_data is None
    else:
        assert result.error
        assert result.path is None
    assert loop.readlink() == Path(loop.name)


@pytest.mark.parametrize("target_exists", [False, True], ids=["missing", "existing"])
@pytest.mark.parametrize("absolute", [False, True], ids=["virtual", "absolute"])
def test_non_admin_ls_denies_outside_home_links_as_content_free(
    tmp_path, monkeypatch, target_exists, absolute,
):
    home = tmp_path / "home"
    home.mkdir()
    target = tmp_path / "outside"
    if target_exists:
        target.mkdir()
    alias = home / "alias"
    alias.symlink_to(target, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = AuthContext(
        principal="u", canonical_principal="u", roles=("user",),
        event_ingress=None, trigger="user_message", channel_id="c",
        interactivity=None, enforcement_enabled=True,
    )
    backend = WriteGuardBackend(home, ["state"], guard_outside_root=True)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "ls")
    path = str(alias) if absolute else "/alias"

    turn = set_current_turn(SimpleNamespace(turn_id="outside-home", auth_context=auth))
    try:
        assert backend.read(path).error == "Read denied: unresolved path"
        capture = begin_protected_result_capture()
        try:
            message = tool.func(path=path, runtime=SimpleNamespace(tool_call_id="outside-home"))
        finally:
            provenance = end_protected_result_capture(capture)
    finally:
        reset_current_turn(turn)

    assert message.status == "error"
    assert message.content == "Error: Read denied: unresolved path"
    assert provenance.content_free_error == "Read denied: unresolved path"
    assert provenance.sources == ()
    assert classify_protected_result(
        "ls", {"path": path}, auth,
        ToolAuthorization(
            tool_name="ls", decision=OperationDecision.RESOURCE_SCOPED,
            allowed=True, flow_direction=ToolFlowDirection.SOURCE,
        ),
        result=message, provenance=provenance, failed=True,
    ) is None


@pytest.mark.parametrize("method", ["ls", "als", "read", "aread"])
@pytest.mark.parametrize("absolute", [False, True], ids=["virtual", "absolute"])
async def test_admin_missing_outside_link_has_content_free_refusal(tmp_path, monkeypatch, method, absolute):
    home = tmp_path / "home"
    home.mkdir()
    link = home / "alias"
    link.symlink_to(tmp_path / "unconfigured-missing-target")
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
    backend = WriteGuardBackend(home, ["state"], guard_outside_root=True)

    token = begin_protected_result_capture()
    try:
        result = getattr(backend, method)(str(link) if absolute else "/alias")
        if method.startswith("a"):
            result = await result
    finally:
        provenance = end_protected_result_capture(token)

    assert result.error == (
        "Read denied: outside_file_tool_roots. The path is not under any configured file-tool root. "
        "Check the path spelling or ask the operator to configure its root."
    )
    assert provenance.sources == ()
    assert provenance.content_free_error == result.error


@pytest.mark.parametrize("loop_name", ["loop", "credentials.json"], ids=["ordinary", "protected-name"])
def test_ls_keeps_verified_sibling_of_loop_without_disclosing_its_name(tmp_path, monkeypatch, loop_name):
    (tmp_path / loop_name).symlink_to(loop_name)
    safe = tmp_path / "safe.txt"
    safe.touch()
    (tmp_path / "private.txt").write_text("ghp_" + "a" * 30)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    inspect_entry = Mock(wraps=backend._ls_entry_info)
    monkeypatch.setattr(backend, "_ls_entry_info", inspect_entry)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "ls")

    message = tool.func(path="/", runtime=SimpleNamespace(tool_call_id="looping-child"))

    assert message.status == "success"
    assert "/safe.txt" in message.content
    assert "listing is incomplete" in message.content
    assert loop_name not in message.content
    assert "private.txt" not in message.content
    inspect_entry.assert_called_once_with(safe, safe)


def test_ls_omits_entry_swapped_during_metadata_check(tmp_path, monkeypatch):
    (tmp_path / "safe.txt").touch()
    changing = tmp_path / "changing"
    changing.mkdir()
    replacement = tmp_path / "replacement.txt"
    replacement.touch()
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_info = backend._ls_entry_info

    def info(path, resolved):
        result = real_info(path, resolved)
        if path == changing:
            changing.rmdir()
            changing.symlink_to(replacement)
        return result

    monkeypatch.setattr(backend, "_ls_entry_info", info)
    listing = backend.ls("/")

    assert listing.error is None
    assert "listing is incomplete" in listing.incomplete_notice
    assert {entry["path"] for entry in listing.entries} == {"/safe.txt", "/replacement.txt"}


def test_ls_omits_link_resolved_to_protected_path_after_lexical_check(tmp_path, monkeypatch):
    from mimir.memory_proposals import proposal_path

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
    protected = proposal_path(tmp_path)
    protected.parent.mkdir()
    protected.touch()
    state = tmp_path / "state"
    state.mkdir()
    safe = state / "safe.txt"
    safe.touch()
    alias = state / "alias"
    alias.symlink_to(safe)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_resolve = backend._resolve_discovered_path

    def resolve(path):
        if path == alias:
            alias.unlink()
            alias.symlink_to(protected)
        return real_resolve(path)

    monkeypatch.setattr(backend, "_resolve_discovered_path", resolve)
    inspect_entry = Mock(wraps=backend._ls_entry_info)
    monkeypatch.setattr(backend, "_ls_entry_info", inspect_entry)

    result = backend.ls("/state")

    assert result.error is None
    assert [entry["path"] for entry in result.entries] == ["/state/safe.txt"]
    inspect_entry.assert_called_once_with(safe, safe)


def test_ls_checks_the_lexical_lease_path_of_a_symlink(tmp_path, monkeypatch):
    lease = tmp_path / "lease"
    lease.mkdir()
    note = lease / "note.txt"
    note.touch()
    alias = tmp_path / "alias.txt"
    alias.symlink_to(note)
    scope_check = Mock(side_effect=lambda path: path.is_relative_to(lease))
    monkeypatch.setattr(read_policy, "is_current_service_scoped_read_path", scope_check)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", Mock(return_value=None))
    denials = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denials)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    authority = SimpleNamespace(authority_profile="github")
    token = set_current_turn(SimpleNamespace(
        turn_id="lexical-lease", auth_context=SimpleNamespace(service_authority=authority),
    ))
    try:
        result = backend.ls("/")
    finally:
        reset_current_turn(token)

    scope_check.assert_called_once_with(alias)
    denials.assert_called_once_with("ls", str(alias), "service_scoped_read_boundary")
    assert result.error is None
    assert "listing is incomplete" in result.incomplete_notice
    assert [entry["path"] for entry in result.entries] == ["/lease/"]


@pytest.mark.parametrize("failure", ["unknown-source", "swapped-at-resolution", "swapped-before-provenance"])
def test_ls_refuses_directory_without_verified_source(tmp_path, monkeypatch, failure):
    directory = tmp_path / "requested"
    directory.mkdir()
    (directory / "original.txt").touch()
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    (replacement / "replacement.txt").touch()
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_sources = backend._read_path_sources
    real_resolve = backend._resolve_discovered_path
    check = Mock(wraps=read_policy.protected_read_result_reason)
    checked = []

    def replace_dir():
        directory.rename(tmp_path / "original")
        directory.symlink_to(replacement, target_is_directory=True)

    def resolve(path):
        if path == directory and failure == "swapped-at-resolution":
            replace_dir()
        return real_resolve(path)

    def read_sources(paths, **kwargs):
        if paths == [directory]:
            checked.append(directory)
            if failure == "unknown-source":
                return None
            replace_dir()
        return real_sources(paths, **kwargs)

    monkeypatch.setattr(backend, "_resolve_discovered_path", resolve)
    monkeypatch.setattr(backend, "_read_path_sources", read_sources)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", check)
    token = begin_protected_result_capture()
    try:
        result = backend.ls("/requested")
    finally:
        provenance = end_protected_result_capture(token)

    assert checked == ([] if failure == "swapped-at-resolution" else [directory])
    check.assert_called_once_with(directory, allow_log_file=False, check_deadline=ANY)
    assert callable(check.call_args.kwargs["check_deadline"])
    assert result.error == "Read denied: unresolved path"
    assert not result.entries
    assert provenance.sources == ()
    assert provenance.content_free_error == result.error


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("path", ["/restricted", "/"])
async def test_ls_forwards_policy_refusal_to_caller(tmp_path, monkeypatch, use_async, path):
    from mimir.tools.refusals import ToolPolicyRefusal

    (tmp_path / "restricted").mkdir()
    default = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend = FileToolRouter(default=default, routes={"/repo/": default})
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(read_policy, "is_mimir_home_root", lambda path: False)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", Mock(return_value="protected_read_result"))

    token = read_policy.begin_read_policy_refusal_capture()
    capture = begin_protected_result_capture()
    try:
        result = await backend.als(path) if use_async else backend.ls(path)
    finally:
        provenance = end_protected_result_capture(capture)
        refusal = read_policy.end_read_policy_refusal_capture(token)

    assert result.error is not None
    assert not result.entries
    assert isinstance(refusal, ToolPolicyRefusal)
    assert str(refusal) == result.error
    assert provenance.sources == ()
    assert provenance.content_free_error == result.error


def test_ls_provenance_checks_deadline_before_reading_offload_labels(
    tmp_path, monkeypatch, traversal_clock,
):
    (tmp_path / "unpublished.txt").touch()
    real_source = access_control.protected_result_source

    def slow_source(*args, **kwargs):
        source = real_source(*args, **kwargs)
        traversal_clock.now = traversal_clock.deadline
        return source

    monkeypatch.setattr(access_control, "protected_result_source", slow_source)
    labels = Mock(side_effect=AssertionError("ls started another provenance read after the deadline"))
    monkeypatch.setattr(_deepagents_summarization, "read_offload_labels", labels)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )

    token = begin_protected_result_capture()
    try:
        result = backend.ls("/")
    finally:
        provenance = end_protected_result_capture(token)

    assert result.error is None
    assert "listing is incomplete" in result.incomplete_notice
    assert not result.entries
    assert provenance.sources == ()
    assert provenance.content_free_error is None
    labels.assert_not_called()


@pytest.mark.parametrize("operation", ["ls", "grep"])
def test_traversal_timeout_does_not_publish_sources_from_late_worker(
    tmp_path, monkeypatch, traversal_clock, operation,
):
    directory = tmp_path / "state"
    directory.mkdir()
    (directory / "a.txt").write_text("needle safe\n")
    target = tmp_path / "target.txt"
    target.write_text("needle awaiting provenance\n")
    (directory / "b.txt").symlink_to(target)
    (directory / "c.txt").write_text("needle too late\n")
    late_source = access_control.protected_result_source(
        None, principal="filesystem", domain="filesystem",
        resource_id=str(target), bridge_instance="filesystem",
    )
    collecting = threading.Event()
    release = threading.Event()
    worker_futures = []
    real_scandir = os.scandir

    @contextmanager
    def sorted_scandir(path):
        with real_scandir(path) as entries:
            yield iter(sorted(entries, key=lambda entry: entry.name))

    def read_labels(path):
        if Path(path) == target:
            collecting.set()
            assert release.wait(timeout=10)
            # Simulate a nested read publishing as it finishes after the timeout.
            access_control.publish_protected_result((late_source,))
            return (late_source,)
        return ()

    def wait_at_deadline(budget, future):
        worker_futures.append(future)
        assert collecting.wait(timeout=5)
        traversal_clock.now = traversal_clock.deadline
        return future.done()

    monkeypatch.setattr(os, "scandir", sorted_scandir)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
    monkeypatch.setattr(_deepagents_summarization, "read_offload_labels", read_labels)
    monkeypatch.setattr(readonly_backend._TraversalBudget, "wait_for", wait_at_deadline)
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True,
        ls_timeout_seconds=_FAKE_TRAVERSAL_BUDGET, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET,
    )
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == operation)
    kwargs = {"pattern": "needle", "output_mode": "content"} if operation == "grep" else {}

    token = begin_protected_result_capture()
    try:
        try:
            message = tool.func(
                path="/state", runtime=SimpleNamespace(tool_call_id="late-provenance"), **kwargs,
            )
            assert not worker_futures[0].done()
        finally:
            # Let the worker exit before closing the outer capture so a late
            # publication would be detected instead of simply ignored as closed.
            release.set()
            if worker_futures:
                assert not wait(worker_futures, timeout=5).not_done
    finally:
        provenance = end_protected_result_capture(token)

    assert isinstance(worker_futures[0].exception(), readonly_backend._TraversalDeadlineExceeded)
    assert message.status == "success"
    assert "incomplete" in message.content
    assert "/state/a.txt" in message.content
    assert "/state/b.txt" not in message.content
    assert "/state/c.txt" not in message.content
    assert "needle awaiting provenance" not in message.content
    expected = directory if operation == "ls" else directory / "a.txt"
    assert [source.resource_id for source in provenance.sources] == [str(expected)]
    assert provenance.content_free_error is None


def test_ripgrep_read_filter_keeps_python_policy_checks(tmp_path, monkeypatch):
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr("mimir.read_policy.non_admin_read_filter_enabled", lambda: True)
    popen = Mock(side_effect=AssertionError("protected reads must use the Python filter"))
    monkeypatch.setattr("mimir.readonly_backend.subprocess.Popen", popen)
    assert backend._ripgrep_search("needle", tmp_path, None, max_count=3) is None
    popen.assert_not_called()


def _ripgrep_match(path, number, text):
    return {"type": "match", "data": {
        "path": {"text": str(path)} if path is not None else {"bytes": "/w=="},
        "line_number": number,
        "lines": {"text": text + "\n"},
    }}


@pytest.fixture
def ripgrep_output(monkeypatch):
    def use_frames(*frames):
        process = SimpleNamespace(
            stdout=io.StringIO("".join((frame if isinstance(frame, str) else json.dumps(frame)) + "\n"
                                       for frame in frames)),
            kill=Mock(), wait=Mock(),
        )
        popen = Mock(return_value=process)
        monkeypatch.setattr(readonly_backend.subprocess, "Popen", popen)
        monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
        return popen

    return use_frames


@pytest.fixture
def admin_grep_turn():
    auth = AuthContext(
        principal="admin", canonical_principal="admin", roles=("admin",), event_ingress=None,
        trigger="user_message", channel_id="test", interactivity=None,
    )
    token = set_current_turn(SimpleNamespace(turn_id="grep-parity", auth_context=auth))
    try:
        yield
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
@pytest.mark.parametrize("home_failure", ["slow-home", "unreadable-home"])
@pytest.mark.parametrize("method", ["func", "coroutine"])
async def test_admin_ripgrep_keeps_healthy_routes(
    tmp_path, monkeypatch, traversal_clock, admin_grep_turn, with_context, home_failure, method,
):
    home, repo1, repo2 = (tmp_path / name for name in ("home", "one", "two"))
    for root in (home, repo1, repo2):
        root.mkdir()
    for repo in (repo1, repo2):
        (repo / "note.txt").write_text(f"needle {repo.name}\ncontext in {repo.name}\n")
    backends = [
        _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True, grep_timeout_seconds=_FAKE_TRAVERSAL_BUDGET)
        for root in (home, repo1, repo2)
    ]
    router = FileToolRouter(default=backends[0], routes={"/one/": backends[1], "/two/": backends[2]})
    timers = []

    def timer(interval, callback):
        timers.append((interval, callback))
        return SimpleNamespace(start=Mock(), cancel=Mock(), join=Mock())

    class HomeOutput(io.StringIO):
        def __iter__(self):
            if home_failure == "slow-home":
                timeout, expire = timers[-1]
                traversal_clock.now += timeout
                expire()
            return super().__iter__()

    def popen(cmd, **kwargs):
        root = Path(cmd[-1])
        if root == home:
            exit_code = 2 if home_failure == "unreadable-home" else -9
            return SimpleNamespace(stdout=HomeOutput(), kill=Mock(), wait=Mock(return_value=exit_code))
        match = _ripgrep_match(root / "note.txt", 1, f"needle {root.name}")
        return SimpleNamespace(stdout=io.StringIO(json.dumps(match) + "\n"), kill=Mock(), wait=Mock(return_value=0))

    monkeypatch.setattr(readonly_backend.threading, "Timer", timer)
    monkeypatch.setattr(readonly_backend.subprocess, "Popen", popen)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=router).tools if tool.name == "grep")
    message = getattr(tool, method)(
        pattern="needle", path="/", output_mode="content",
        after_context=int(with_context), runtime=SimpleNamespace(tool_call_id="admin-routed-grep"),
    )
    if method == "coroutine":
        message = await message

    assert message.status == "success"
    assert [timeout for timeout, _ in timers] == [_FAKE_TRAVERSAL_BUDGET] * 3
    for name in ("one", "two"):
        assert f"/{name}/note.txt" in message.content
        assert f"needle {name}" in message.content
        assert (f"context in {name}" in message.content) is with_context
    assert "results are incomplete" in message.content
    assert ("Grep timed out" in message.content) is (home_failure == "slow-home")


@pytest.mark.parametrize("later_failure", ["unreadable", "unverified-match", "missing-context"])
def test_routed_ripgrep_keeps_first_timeout_notice(tmp_path, monkeypatch, ripgrep_output, later_failure):
    home, repo = tmp_path / "home", tmp_path / "repo"
    home.mkdir()
    repo.mkdir()
    default = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
    route = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)
    router = FileToolRouter(default=default, routes={"/repo/": route})

    frames = []
    if later_failure == "unverified-match":
        frames.append(_ripgrep_match(repo / "gone.txt", 1, "needle unverified"))
    elif later_failure == "missing-context":
        target = repo / "note.txt"
        target.write_text("before\n")  # Shortened after ripgrep saw a match on line 2.
        frames.append(_ripgrep_match(target, 2, "needle verified"))
    popen = ripgrep_output(*frames)
    later_process = popen.return_value
    # Ripgrep exits 2 for unreadable input, such as a directory it could not open.
    later_process.wait.return_value = 2 if later_failure == "unreadable" else 0
    timed_out_process = SimpleNamespace(stdout=io.StringIO(), kill=Mock(), wait=Mock(return_value=-9))
    popen.side_effect = [timed_out_process, later_process]

    def timer(interval, callback):
        expire = callback if popen.call_count == 1 else None
        return SimpleNamespace(start=Mock(side_effect=expire), cancel=Mock(), join=Mock())

    monkeypatch.setattr(readonly_backend.threading, "Timer", timer)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=router).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/", output_mode="content",
        after_context=int(later_failure == "missing-context"),
        runtime=SimpleNamespace(tool_call_id="routed-ripgrep-timeout"),
    )

    assert [Path(call.args[0][-1]) for call in popen.call_args_list] == [home, repo]
    timed_out_process.kill.assert_called_once()
    assert message.status == "success"
    assert "Grep timed out; results are incomplete. Narrow the path or pattern." in message.content
    assert ("needle verified" in message.content) is (later_failure == "missing-context")
    assert "needle unverified" not in message.content


# Match locations from main's rg search. Context must keep those locations
# even when reopening a file is subject to different limits from rg itself.
@pytest.mark.skipif(shutil.which("rg") is None, reason="requires ripgrep")
@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
@pytest.mark.parametrize(("files", "path", "pattern", "expected", "context"), [
    pytest.param(
        {"long.txt": b"needle " + b"x" * 300_000 + b"\n", "other.txt": b"needle other\n"},
        "/", "needle", {("/long.txt", 1), ("/other.txt", 1)}, "", id="long-and-normal",
    ),
    pytest.param(
        {"long.txt": b"needle " + b"x" * 300_000 + b"\nlong match context\n"},
        "/", "needle", {("/long.txt", 1)}, "long match context", id="long-only",
    ),
    pytest.param(
        {"long.txt": b"\xef\xbb\xbf" + b"x" * 70_000 + b"needle\nlong match context\n"},
        "/", "needle", {("/long.txt", 1)}, "long match context", id="long-bom-deep-match",
    ),
    pytest.param(
        {"long.txt": b"needle one\n" + b"x" * 70_000 + b"\nneedle two\n"},
        "/long.txt", "needle", {("/long.txt", 1), ("/long.txt", 3)}, "xxxx", id="long-neighbor-direct",
    ),
    pytest.param(
        {"row.json": b"abcdefgh," * 8_000 + b"\nrow context\n"},
        "/row.json", ",", {("/row.json", 1)}, "row context", id="many-hits-one-record",
    ),
    pytest.param(
        {"large.log": b"needle log\nlog context\n" + b"padding\n" * 10_000},
        "/", "needle", {("/large.log", 1)}, "log context", id="above-python-size-cap",
    ),
    pytest.param(
        {"dos.txt": b"needle dos\r\ndos context\r\n"},
        "/", "needle", {("/dos.txt", 1)}, "dos context", id="crlf",
    ),
    pytest.param(
        {"latin.txt": b"needle caf\xe9\ncaf\xe9 context\n"},
        "/", "needle", {("/latin.txt", 1)}, "caf\ufffd context", id="latin-1",
    ),
    pytest.param(
        {".hidden": b"needle private\n", "visible.txt": b"needle visible\n"},
        "/", "needle", {("/visible.txt", 1)}, "", id="directory-ignores-hidden",
    ),
    pytest.param(
        {".hidden": b"needle hidden\nhidden context\n", "visible.txt": b"needle visible\n"},
        "/.hidden", "needle", {("/.hidden", 1)}, "hidden context", id="direct-hidden-file",
    ),
])
def test_admin_ripgrep_parity_with_main(
    tmp_path, admin_grep_turn, with_context, files, path, pattern, expected, context,
):
    for name, contents in files.items():
        (tmp_path / name).write_bytes(contents)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend.max_file_size_bytes = 4_096
    result = backend.grep(pattern, path, after_context=int(with_context))

    assert result.error is None
    assert not result.truncated
    assert {(match["path"], match["line"]) for match in result.matches if pattern in match["text"]} == expected
    assert {match["path"] for match in result.matches} == {file_path for file_path, _ in expected}
    if context:
        assert any(match["text"].startswith(context) for match in result.matches) is with_context
    if path == "/" and "dos.txt" in files:
        assert result.matches[0]["text"] == ("needle dos" if with_context else "needle dos\r")


def test_ripgrep_keeps_later_records_after_a_long_record(tmp_path, ripgrep_output):
    long_line = "needle " + "x" * 300_000
    long_file, later_file = tmp_path / "long.txt", tmp_path / "later.txt"
    long_file.write_text(long_line + "\n")
    later_file.write_text("needle later\n")
    ripgrep_output(_ripgrep_match(long_file, 1, long_line), _ripgrep_match(later_file, 1, "needle later"))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    result = backend.grep("needle", "/")

    assert result.error is None
    assert [match["path"] for match in result.matches] == ["/long.txt", "/later.txt"]
    assert all(match["text"].startswith("needle") for match in result.matches)


@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
@pytest.mark.parametrize("position", [
    "beyond-cutoff",
    "across-cutoff",
    pytest.param("first-line-bom", marks=pytest.mark.skipif(shutil.which("rg") is None, reason="requires ripgrep")),
])
def test_ripgrep_clips_around_the_match_and_counts_all_omitted_characters(
    tmp_path, ripgrep_output, admin_grep_turn, with_context, position,
):
    chunk_bytes = readonly_backend._GREP_READ_CHUNK_BYTES
    offset = chunk_bytes - 2 if position == "across-cutoff" else chunk_bytes + 500
    prefix = "é" * 300 + "x" * (offset - 600)
    suffix = "y" * 12_000
    line = prefix + "needle" + suffix
    raw_line = "\ufeff" + line if position == "first-line-bom" else line
    context_line = "neighbor " + "z" * 72_000
    target = tmp_path / "long.txt"
    target.write_text(raw_line + "\n" + context_line + "\n", encoding="utf-8")
    if position != "first-line-bom":
        ripgrep_output(_ripgrep_match(target, 1, line))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend.max_file_size_bytes = 4_096
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/long.txt", output_mode="content", after_context=int(with_context),
        runtime=SimpleNamespace(tool_call_id="clip-long-match"),
    )

    assert message.status == "success"
    assert "incomplete" not in message.content
    assert "\ufeff" not in message.content
    width = readonly_backend.deepagents_filesystem.GREP_LINE_CHAR_LIMIT
    flank = (width - len("needle")) // 2
    start, end = len(prefix) - flank, len(prefix) + len("needle") + flank
    assert f"[{start} chars clipped] {line[start:end]} [{len(line) - end} chars clipped]" in message.content
    clipped_neighbor = f"{context_line[:width]} [{len(context_line) - width} chars clipped]"
    assert (clipped_neighbor in message.content) is with_context


@pytest.mark.skipif(shutil.which("rg") is None, reason="requires ripgrep")
@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
@pytest.mark.parametrize(("contents", "line", "match", "neighbor"), [
    pytest.param(
        "\ufeff\ufeffneedle first\nneighbor\n", 1, "\ufeffneedle first", "neighbor", id="double-initial-bom",
    ),
    pytest.param("\ufeffneighbor\n\ufeffneedle second\n", 2, "\ufeffneedle second", "neighbor", id="line-two-match"),
    pytest.param("\ufeffneedle first\n\ufeffneighbor\n", 1, "needle first", "\ufeffneighbor", id="line-two-context"),
])
def test_ripgrep_only_strips_the_file_bom(tmp_path, admin_grep_turn, with_context, contents, line, match, neighbor):
    (tmp_path / "note.txt").write_text(contents, encoding="utf-8")
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend.max_file_size_bytes = 1  # Ensure the Python fallback cannot supply the result.

    result = backend.grep(
        "needle", "/note.txt",
        before_context=int(with_context and line == 2), after_context=int(with_context and line == 1),
    )

    assert result.error is None
    assert not result.truncated
    expected = {line: match}
    if with_context:
        expected[3 - line] = neighbor
    assert result.matches == [
        {"path": "/note.txt", "line": number, "text": text} for number, text in sorted(expected.items())
    ]


@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
@pytest.mark.parametrize("obstacle", ["nul", "shrank", "cut-match-line", "open-error"])
def test_ripgrep_keeps_verified_matches_if_context_is_unavailable(
    tmp_path, monkeypatch, ripgrep_output, admin_grep_turn, obstacle, with_context,
):
    target = tmp_path / "notes.txt"
    neighbor = b"x" * 5_000 + b"\x00" if obstacle == "nul" else b"neighbor"
    target.write_bytes(b"needle one\n" + neighbor + b"\nneedle two\n")
    ripgrep_output(_ripgrep_match(target, 1, "needle one"), _ripgrep_match(target, 3, "needle two"))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    if obstacle in ("shrank", "cut-match-line"):
        read_context = backend._read_ripgrep_context_lines

        def shorten_before_context(path, *args):
            prefix = b"neighbor\nnee" if obstacle == "cut-match-line" else b""
            path.write_bytes(b"needle one\n" + prefix)
            return read_context(path, *args)

        monkeypatch.setattr(backend, "_read_ripgrep_context_lines", shorten_before_context)
    elif obstacle == "open-error":
        monkeypatch.setattr(backend, "_open_grep_file", Mock(side_effect=PermissionError("no context")))
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/notes.txt", output_mode="content", after_context=int(with_context),
        runtime=SimpleNamespace(tool_call_id="missing-context"),
    )

    assert message.status == "success"
    assert "needle one" in message.content and "needle two" in message.content
    assert ("Grep could not recover all requested context; results are incomplete." in message.content) is with_context
    assert "\x00" not in message.content


@pytest.mark.parametrize("with_context", [False, True], ids=["matches", "context"])
def test_ripgrep_verifies_sources_under_a_symlinked_physical_root(tmp_path, ripgrep_output, with_context):
    actual = tmp_path / "actual"
    actual.mkdir()
    target = actual / "note.txt"
    target.write_text("needle\ncontext\n")
    alias = tmp_path / "alias"
    alias.symlink_to(actual, target_is_directory=True)
    ripgrep_output(_ripgrep_match(alias / target.name, 1, "needle"))
    backend = _RootAwareFilesystemBackend(root_dir=actual, virtual_mode=False)

    token = begin_protected_result_capture()
    try:
        result = backend.grep("needle", str(alias), after_context=int(with_context))
    finally:
        provenance = end_protected_result_capture(token)

    assert result.error is None
    assert not result.truncated
    assert {match["path"] for match in result.matches} == {str(alias / target.name)}
    assert [match["text"] for match in result.matches] == (["needle", "context"] if with_context else ["needle"])
    assert [source.resource_id for source in provenance.sources] == [str(target)]


@pytest.mark.parametrize("explicit_file", [False, True], ids=["directory", "file"])
def test_ripgrep_retains_context_above_python_size_cap(tmp_path, monkeypatch, ripgrep_output, explicit_file):
    state = tmp_path / "state"
    state.mkdir()
    log = state / "events.log"
    log.write_text("padding log line\n" * 100 + "before one\r\nneedle one\r\nafter one\r\n"
                   "filler\nbefore two\nneedle two\nafter two\n" + "remaining data\n" * 100)
    small = state / "small.log"
    small.write_text("needle small\nafter small\n")
    frames = [_ripgrep_match(log, 102, "needle one"), _ripgrep_match(log, 106, "needle two")]
    if not explicit_file:
        frames.append(_ripgrep_match(small, 1, "needle small"))
    popen = ripgrep_output(*frames)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    backend.max_file_size_bytes = 32
    fallback = Mock(side_effect=AssertionError("ripgrep context must not depend on the Python fallback's size cap"))
    monkeypatch.setattr(backend, "_read_grep_file", fallback)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    base = log if explicit_file else state

    token = begin_protected_result_capture()
    try:
        message = tool.func(
            pattern="needle", path=f"/{base.relative_to(tmp_path)}", output_mode="content",
            before_context=1, after_context=1, runtime=SimpleNamespace(tool_call_id="large-log"),
        )
    finally:
        provenance = end_protected_result_capture(token)

    assert message.status == "success"
    assert "incomplete" not in message.content
    assert readonly_backend.deepagents_filesystem.GREP_TRUNCATION_NOTE not in message.content
    for text in ["before one", "needle one", "after one", "before two", "needle two", "after two"]:
        assert text in message.content
    assert ("needle small" in message.content) is (not explicit_file)
    assert ("after small" in message.content) is (not explicit_file)
    assert "filler" not in message.content
    assert {source.resource_id for source in provenance.sources} == (
        {str(log)} if explicit_file else {str(log), str(small)}
    )
    assert popen.call_args.args[0][-1] == str(base)
    fallback.assert_not_called()


@pytest.mark.parametrize("expire", [False, True], ids=["bounded-window", "deadline"])
def test_ripgrep_context_reads_in_chunks_under_deadline(tmp_path, monkeypatch, traversal_clock, expire):
    target = tmp_path / "events.log"
    chunk_bytes = readonly_backend._GREP_READ_CHUNK_BYTES
    target.write_bytes(b"x" * (chunk_bytes * 2) + b"\nneedle\ncontext\n" + b"tail\n" * chunk_bytes)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_open = backend._open_grep_file
    position = []

    @contextmanager
    def open_file(path, deadline):
        with real_open(path, deadline) as handle:
            def readline(size):
                assert 0 < size <= chunk_bytes + 1
                data = handle.readline(size)
                position.append(handle.tell())
                if expire:
                    traversal_clock.now = traversal_clock.deadline
                return data

            yield SimpleNamespace(fileno=handle.fileno, read=handle.read, seek=handle.seek, readline=readline)

    monkeypatch.setattr(backend, "_open_grep_file", open_file)
    if expire:
        with pytest.raises(readonly_backend._TraversalDeadlineExceeded):
            backend._read_ripgrep_context_lines(target, iter([2, 3]), traversal_clock.deadline)
        assert len(position) == 1
    else:
        assert backend._read_ripgrep_context_lines(target, iter([2, 3]), traversal_clock.deadline) == [
            (2, "needle"), (3, "context"),
        ]
        assert position[-1] == chunk_bytes * 2 + len(b"\nneedle\ncontext\n")


def test_ripgrep_context_stops_at_observed_size(tmp_path, monkeypatch):
    target = tmp_path / "growing.txt"
    target.write_bytes(b"needle\ncontext before growth")
    inode = target.stat().st_ino
    real_fstat = os.fstat

    def fstat(fd):
        observed = real_fstat(fd)
        if observed.st_ino == inode:
            with target.open("ab") as handle:
                handle.write(b" followed by new data\nnew line\n")
        return observed

    monkeypatch.setattr(os, "fstat", fstat)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend._read_ripgrep_context_lines(target, iter([1, 2, 3]), None) == [
        (1, "needle"), (2, "context before growth"),
    ]


def test_ripgrep_reports_missing_context_when_file_shrinks_after_the_match(tmp_path, monkeypatch, ripgrep_output):
    target = tmp_path / "log.txt"
    target.write_text("needle\nlost context\n")
    ripgrep_output(_ripgrep_match(target, 1, "needle"))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    real_fstat = os.fstat
    inode = target.stat().st_ino

    def fstat(fd):
        metadata = real_fstat(fd)
        if metadata.st_ino == inode:
            target.write_text("needle\n")
        return metadata

    monkeypatch.setattr(os, "fstat", fstat)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/log.txt", output_mode="content", after_context=1,
        runtime=SimpleNamespace(tool_call_id="shortened-after-match"),
    )

    assert message.status == "success"
    assert "/log.txt" in message.content and "needle" in message.content
    assert "lost context" not in message.content
    assert "Grep could not recover all requested context; results are incomplete." in message.content


def test_ripgrep_unverified_match_notice_wins_over_missing_context(tmp_path, ripgrep_output):
    lost = tmp_path / "gone.txt"
    shortened = tmp_path / "shortened.txt"
    shortened.write_text("before\n")  # Shortened after ripgrep saw a match on line 2.
    ripgrep_output(
        _ripgrep_match(lost, 1, "needle unverified"),
        _ripgrep_match(shortened, 2, "needle verified"),
    )
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
    message = tool.func(
        pattern="needle", path="/", output_mode="content", after_context=1,
        runtime=SimpleNamespace(tool_call_id="ripgrep-notice-precedence"),
    )

    assert message.status == "success"
    assert "needle verified" in message.content
    assert "needle unverified" not in message.content
    assert "Grep could not verify a match source; results are incomplete." in message.content
    assert "Grep could not recover all requested context" not in message.content


@pytest.mark.parametrize("lost_context", [False, True], ids=["normal-limit", "restore-matches"])
def test_ripgrep_context_output_limit(tmp_path, ripgrep_output, lost_context):
    target = tmp_path / "log.txt"
    first = "x" * 5_000 + "needle first" + ("\0" if lost_context else "")
    target.write_text(f"neighbor\n{first}\nother\nneedle second\n")
    ripgrep_output(_ripgrep_match(target, 2, first.removesuffix("\0")), _ripgrep_match(target, 4, "needle second"))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    try:
        result = backend.grep("needle", "/log.txt", before_context=1, after_context=1, max_count=2)
    finally:
        readonly_backend._grep_state.reset(token)

    assert result.error is None and result.truncated
    assert [match["line"] for match in result.matches] == ([2, 4] if lost_context else [1, 2])
    assert state.incomplete_notice == (
        "Grep could not recover all requested context; results are incomplete." if lost_context else None
    )


@pytest.mark.parametrize("lost", ["unknown-source", "undecodable-path", "unresolved-path", "outside-root", "changed-target"])
def test_ripgrep_reports_incomplete_without_unverified_matches(tmp_path, monkeypatch, ripgrep_output, lost):
    target = tmp_path / "unverified.txt"
    if lost == "outside-root":
        target = tmp_path.parent / "unverified.txt"
    if lost in ("unknown-source", "unresolved-path"):
        target.touch()
    if lost == "changed-target":
        replacement = tmp_path / "replacement.txt"
        replacement.write_text("different contents\n")
        target.symlink_to(replacement)
    frame = _ripgrep_match(None if lost == "undecodable-path" else target, 1, "needle from unverified source")
    ripgrep_output(frame)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    if lost == "unknown-source":
        monkeypatch.setattr(backend, "_read_path_sources", Mock(return_value=None))
    elif lost == "unresolved-path":
        monkeypatch.setattr(backend, "_resolve_discovered_path", Mock(side_effect=OSError("resolution failed")))
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    token = begin_protected_result_capture()
    try:
        message = tool.func(
            pattern="needle", path="/", output_mode="content", runtime=SimpleNamespace(tool_call_id="unverified-rg"),
        )
    finally:
        provenance = end_protected_result_capture(token)

    assert message.status == "success"
    assert message.content == "Grep could not verify a match source; results are incomplete."
    assert provenance.sources == ()


@pytest.mark.parametrize("damage", ["invalid-json", "missing-line-number", "missing-text"])
def test_ripgrep_reports_malformed_records_and_keeps_valid_matches(tmp_path, ripgrep_output, damage):
    good, bad = tmp_path / "good.txt", tmp_path / "bad.txt"
    good.write_text("needle good\n")
    bad.touch()
    record = _ripgrep_match(bad, 1, "needle bad")
    if damage == "missing-line-number":
        del record["data"]["line_number"]
    elif damage == "missing-text":
        del record["data"]["lines"]["text"]
    else:
        record = '{"type": "match", malformed}'
    ripgrep_output(record, _ripgrep_match(good, 1, "needle good"))
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")

    message = tool.func(
        pattern="needle", path="/", output_mode="content", runtime=SimpleNamespace(tool_call_id="malformed-rg"),
    )

    assert message.status == "success"
    assert "/good.txt" in message.content and "needle good" in message.content
    assert "/bad.txt" not in message.content and "needle bad" not in message.content
    assert "Grep could not verify a match source; results are incomplete." in message.content


@pytest.mark.parametrize("limit", ["requested-matches", "backend-matches", "context-lines"])
def test_ripgrep_keeps_source_loss_notice_at_later_limit(tmp_path, monkeypatch, ripgrep_output, limit):
    lost = tmp_path / "unverified.txt"
    safe = tmp_path / "safe.txt"
    safe.write_text("needle safe\ncontext safe\nneedle later\n")
    ripgrep_output(
        _ripgrep_match(lost, 1, "needle private"),
        _ripgrep_match(safe, 1, "needle safe"),
        *([_ripgrep_match(safe, 3, "needle later")] if limit != "context-lines" else []),
    )
    backend = _RootAwareFilesystemBackend(
        root_dir=tmp_path, virtual_mode=True, max_grep_matches=1 if limit == "backend-matches" else 100,
    )
    if limit == "context-lines":
        lost.write_text("needle private\ncontext private\n")
        read = backend._read_discovered_grep_context

        def open_context(path, *args):
            if path == lost:
                path.unlink()
            return read(path, *args)

        monkeypatch.setattr(backend, "_read_discovered_grep_context", open_context)

    state = readonly_backend._GrepState()
    token = readonly_backend._grep_state.set(state)
    capture = begin_protected_result_capture()
    try:
        result = backend.grep(
            "needle", "/", after_context=1 if limit == "context-lines" else 0,
            max_count={"requested-matches": 1, "backend-matches": None, "context-lines": 2}[limit],
        )
    finally:
        provenance = end_protected_result_capture(capture)
        readonly_backend._grep_state.reset(token)

    assert result.error is None
    assert result.truncated is True
    assert [match["text"] for match in result.matches] == (
        ["needle safe", "context safe"] if limit == "context-lines" else ["needle safe"]
    )
    assert [source.resource_id for source in provenance.sources] == [str(safe)]
    assert state.incomplete_notice == "Grep could not verify a match source; results are incomplete."


@pytest.mark.parametrize("filtering", [False, True], ids=["ripgrep", "protected-read"])
@pytest.mark.parametrize("path", ["/escape", "/nested/../note.txt"])
def test_refused_grep_path_returns_fixed_error(tmp_path, monkeypatch, filtering, path):
    root = tmp_path / "repo"
    root.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("needle outside\n")
    (root / "escape").symlink_to(outside)
    monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: filtering)
    backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
    search = Mock()
    monkeypatch.setattr(backend, "_ripgrep_search", search)

    token = begin_protected_result_capture()
    try:
        result = backend.grep("needle", path)
    finally:
        provenance = end_protected_result_capture(token)
    assert result.error == "Read denied: grep path is not allowed"
    assert result.matches == []
    assert provenance.sources == ()
    assert provenance.content_free_error == result.error
    search.assert_not_called()

    if path == "/escape":
        tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools if tool.name == "grep")
        message = tool.func(pattern="needle", path=path, runtime=SimpleNamespace(tool_call_id="grep-refusal"))
        assert message.status == "error"
        assert message.content == result.error


@pytest.mark.parametrize("via", ["file-link", "directory-link", "double-dot-file", "double-dot-directory", "traversal"])
def test_routed_reads_writes_and_edits_refuse_outside_root_targets(tmp_path, via):
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    outside = tmp_path / "outside"
    for root in (home, repo, outside):
        root.mkdir()
    secret = outside / "note.txt"
    secret.write_text("outside contents\n")
    if via in ("file-link", "double-dot-file"):
        key = "a..b" if via == "double-dot-file" else "alias"
        (repo / key).symlink_to(secret)
    elif via in ("directory-link", "double-dot-directory"):
        directory = "dir..x" if via == "double-dot-directory" else "alias"
        (repo / directory).symlink_to(outside, target_is_directory=True)
        key = f"{directory}/note.txt"
    else:
        key = "../outside/note.txt"
    path = str(repo / key)
    router = FileToolRouter(
        default=WriteGuardBackend(home, ["state"]), routes=build_file_tool_routes([(str(repo), "rw")]),
    )

    read = router.read(path)
    edit = router.edit(path, "outside contents", "changed contents")
    write = router.write(path, "new contents")
    assert read.error and read.file_data is None
    assert edit.error and write.error
    assert secret.read_text() == "outside contents\n"
    if via not in ("file-link", "double-dot-file"):
        assert router.write(str(Path(path).with_name("new.txt")), "new contents").error
        assert not (outside / "new.txt").exists()


def test_ripgrep_stream_stops_collecting_at_max_count(tmp_path, monkeypatch, traversal_clock):
    target = tmp_path / "a..b.txt"
    target.write_text("needle\n" * 100)
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr("mimir.read_policy.non_admin_read_filter_enabled", lambda: False)

    class Output(io.StringIO):
        def readline(self, size=-1):
            if self.tell() == len(self.getvalue()):
                pytest.fail("grep materialized the full ripgrep output")
            return super().readline(size)

    frames = [{
        "type": "match", "data": {
            "path": {"text": str(tmp_path / ".git" / "hidden.txt")}, "line_number": 1,
            "lines": {"text": "needle hidden\n"},
        },
    }]
    frames.extend({
        "type": "match", "data": {
            "path": {"text": str(target)}, "line_number": line,
            "lines": {"text": "needle\n"},
        },
    } for line in range(1, 5))
    output = Output("".join(json.dumps(frame) + "\n" for frame in frames))
    process = SimpleNamespace(stdout=output, kill=Mock(), wait=Mock())
    popen = Mock(return_value=process)
    monkeypatch.setattr("mimir.readonly_backend.subprocess.Popen", popen)
    token = begin_protected_result_capture()
    try:
        result = backend.grep("needle", path="/", max_count=3)
    finally:
        provenance = end_protected_result_capture(token)
    assert len(result.matches) == 3
    assert {match["path"] for match in result.matches} == {"/a..b.txt"}
    assert [source.resource_id for source in provenance.sources] == [str(target)]
    assert result.truncated is True
    assert popen.call_count == 1
    process.kill.assert_called_once()
    process.wait.assert_called_once()
    assert output.closed


def test_ripgrep_stream_timeout_reaps_process(tmp_path, monkeypatch):
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
    monkeypatch.setattr("mimir.read_policy.non_admin_read_filter_enabled", lambda: False)
    output = io.StringIO("")
    process = SimpleNamespace(stdout=output, kill=Mock(), wait=Mock())
    monkeypatch.setattr("mimir.readonly_backend.subprocess.Popen", lambda *a, **kw: process)

    class Timer:
        def __init__(self, interval, callback):
            self.start = callback
            self.cancel = Mock()
            self.join = Mock()

    monkeypatch.setattr("mimir.readonly_backend.threading.Timer", Timer)
    result = backend.grep("needle", path="/", max_count=3)
    assert result.matches == []
    assert result.truncated is True
    process.wait.assert_called_once()
    assert output.closed


def test_build_agent_with_read_wrapper_has_no_signature_warning(read_wrapper, caplog):
    from deepagents import create_deep_agent
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

    class Model(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            return self

    _method_accepts_max_count.cache_clear()
    graph = create_deep_agent(
        model=Model(messages=iter(())), backend=read_wrapper,
    )
    assert graph is not None
    # Exercise the capability checks even if this deepagents build defers them
    # until the first grep tool invocation rather than agent construction.
    for method in ("grep", "agrep"):
        assert _method_accepts_max_count(type(read_wrapper), method) is True
    assert not any(
        record.name.startswith("deepagents") and "Could not inspect signature" in record.message
        for record in caplog.records
    )


_INSTRUCTION_FILES = (
    "scheduler.yaml", "prompts/heartbeat.md", "pollers-overrides.yaml",
    "memory/core/policy.md", "memory/INDEX.md", "skills/mail/SKILL.md",
    "skills/mail/pollers.json", "skills/mail/scripts/run.py",
)


@pytest.mark.parametrize("operation,args", [
    ("write", ("changed",)),
    ("edit", ("original", "changed")),
    ("replace", ("changed",)),
])
def test_admin_agent_cannot_write_operator_scheduler_declaration(
    home: Path, monkeypatch: pytest.MonkeyPatch, operation: str, args: tuple[str, ...],
) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    target = home / "scheduler.yaml"
    target.write_text("original", encoding="utf-8")
    backend = WriteGuardBackend(home, ["scratch"])
    backend._writable_roots.append(home)  # Even a permissive home root cannot bypass it.
    result = getattr(backend, operation)("scheduler.yaml", *args)
    assert result.error
    for tool_name in ("add_schedule", "remove_schedule", "set_schedule_priority", "set_schedule_cron"):
        assert tool_name in result.error
    assert "open_proposal" not in result.error
    assert target.read_text(encoding="utf-8") == "original"


def test_admin_agent_upload_cannot_replace_scheduler(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    target = home / "scheduler.yaml"
    target.write_text("original", encoding="utf-8")
    backend = WriteGuardBackend(home, ["scratch"])
    backend._writable_roots.append(home)
    assert backend.upload_files([("scheduler.yaml", b"changed")])[0].error == "permission_denied"
    assert target.read_text(encoding="utf-8") == "original"


@pytest.mark.parametrize("relative", _INSTRUCTION_FILES + (
    "memory/index.md", "MEMORY/INDEX.md", "Scheduler.yaml",
    "PROMPTS/heartbeat.md", "prompts/heartbeat.MD", "memory/core/POLICY.MD",
    "skills/mail/skill.md", "Pollers-Overrides.yaml", "Skills/mail/POLLERS.JSON",
    "skills/mail/SCRIPTS/run.py",
))
@pytest.mark.parametrize("absolute", [False, True])
@pytest.mark.parametrize("operation", [
    "write", "edit", "replace", "awrite", "aedit", "areplace", "upload_files", "aupload_files",
])
@pytest.mark.asyncio
async def test_server_backend_taint_does_not_change_instruction_surface_policy(
    home: Path, monkeypatch: pytest.MonkeyPatch, relative: str, operation: str, absolute: bool,
) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    path = home / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("original", encoding="utf-8")
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="page", bridge_instance="web",
        sensitivity="internal", authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    auth = SimpleNamespace(ifc_state=InformationFlowState(labels=labels),
                           ifc_labels=InformationFlowLabels())
    token = set_current_turn(SimpleNamespace(
        turn_id=f"veto-{operation}-{relative}", auth_context=auth,
        ifc_labels=InformationFlowLabels(),
    ))
    try:
        backend = WriteGuardBackend(home, ["prompts", "memory", "skills", "scratch"])
        backend._writable_roots.append(home)  # exercise the veto even with a permissive root
        spelling = str(path) if absolute else "/" + relative
        if "upload" in operation:
            result = getattr(backend, operation)([(spelling, b"changed")])
        else:
            args = ("original", "changed") if "edit" in operation else ("changed",)
            result = getattr(backend, operation)(spelling, *args)
        if operation.startswith("a"):
            result = await result
        # This shared backend also serves server-owned offload/persistence.
        # Taint refusal belongs to ToolRegistry/BudgetGate, not this layer.
        observed_error = result[0].error if "upload" in operation else result.error
        observed_content = path.read_text(encoding="utf-8")
        observed_denials = [d["op"] for d in backend.drain_denials()]
        path.write_text("original", encoding="utf-8")
        auth.ifc_state = InformationFlowState(labels=InformationFlowLabels())
        if "upload" in operation:
            control = getattr(backend, operation)([(spelling, b"changed")])
        else:
            control = getattr(backend, operation)(spelling, *args)
        if operation.startswith("a"):
            control = await control
        assert observed_error == (control[0].error if "upload" in operation else control.error)
        assert path.read_text(encoding="utf-8") == observed_content
        assert observed_denials == [d["op"] for d in backend.drain_denials()]
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("spelling", ["alias.md", "prompts/../scheduler.yaml"])
def test_tainted_file_guard_resolves_alias_and_traversal(
    home: Path, monkeypatch: pytest.MonkeyPatch, spelling: str,
) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    (home / "prompts").mkdir()
    (home / "scheduler.yaml").write_text("original", encoding="utf-8")
    (home / "alias.md").symlink_to(home / "scheduler.yaml")
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="page", bridge_instance="web",
        sensitivity="internal", authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    auth = SimpleNamespace(ifc_state=InformationFlowState(labels=labels), ifc_labels=InformationFlowLabels())
    token = set_current_turn(SimpleNamespace(turn_id=f"alias-{spelling}", auth_context=auth,
                                             ifc_labels=InformationFlowLabels()))
    try:
        backend = WriteGuardBackend(home, ["prompts"])
        backend._writable_roots.append(home)
        assert "scheduler.yaml is managed by add_schedule" in backend.replace(spelling, "changed").error
        assert (home / "scheduler.yaml").read_text(encoding="utf-8") == "original"
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("operation", [
    "write", "edit", "replace", "awrite", "aedit", "areplace", "upload_files", "aupload_files",
])
@pytest.mark.parametrize("error", [RuntimeError, OSError])
@pytest.mark.asyncio
async def test_tainted_looping_symlink_backend_fails_closed(
    home: Path, monkeypatch: pytest.MonkeyPatch, operation: str, error: type[Exception],
) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    loop = home / "prompts/loop.md"
    loop.parent.mkdir()
    loop.symlink_to(loop)
    original_resolve = Path.resolve

    def resolve(path: Path, *args: object, **kwargs: object) -> Path:
        if path == loop:
            # Also exercise older Python's RuntimeError semantics on newer
            # interpreters where strict=False preserves an unresolved loop.
            raise error("indeterminate looping symlink")
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="page", bridge_instance="web",
        sensitivity="internal", authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    auth = SimpleNamespace(ifc_state=InformationFlowState(labels=labels), ifc_labels=labels)
    token = set_current_turn(SimpleNamespace(turn_id="looping-instruction", auth_context=auth,
                                             ifc_labels=labels))
    try:
        backend = WriteGuardBackend(home, ["prompts"])
        if "upload" in operation:
            result = getattr(backend, operation)([(str(loop), b"changed")])
        else:
            args = ("original", "changed") if "edit" in operation else ("changed",)
            result = getattr(backend, operation)(str(loop), *args)
        if operation.startswith("a"):
            result = await result
        if "upload" in operation:
            assert result[0].error == "permission_denied"
        else:
            assert result.error
        # The unconditional scheduler guard also refuses indeterminate targets.
        assert any("scheduled_instruction_veto" in d["op"] for d in backend.drain_denials())
        assert loop.is_symlink()
        assert loop.readlink() == loop
    finally:
        reset_current_turn(token)


def test_server_upload_keeps_prompt_guard_and_ordinary_persistence(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="page", bridge_instance="web",
        sensitivity="internal", authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    auth = SimpleNamespace(ifc_state=InformationFlowState(labels=labels),
                           ifc_labels=InformationFlowLabels())
    token = set_current_turn(SimpleNamespace(turn_id="tainted-upload", auth_context=auth,
                                             ifc_labels=InformationFlowLabels()))
    try:
        backend = WriteGuardBackend(home, ["state"])
        result = backend.upload_files([
            ("/prompts/heartbeat.md", b"instruction"),
            ("/state/ordinary.md", b"ordinary"),
        ])
        # Ordinary writable-root restrictions reject the entire mixed batch.
        assert all(item.error == "permission_denied" for item in result)
        assert not (home / "prompts" / "heartbeat.md").exists()
        assert not (home / "state" / "ordinary.md").exists()
        # Server-owned persistence alone is not vetoed by calling-turn taint.
        assert backend.upload_files([("/state/ordinary.md", b"ordinary")])[0].error is None
        assert (home / "state" / "ordinary.md").read_bytes() == b"ordinary"
        assert not any("scheduled_instruction_veto" in d["op"] for d in backend.drain_denials())
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("relative", _INSTRUCTION_FILES[1:])
def test_clean_instruction_write_and_tainted_proposal_checkout_writes(
    home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, relative: str,
) -> None:
    monkeypatch.setenv("MIMIR_HOME", str(home))
    clean = SimpleNamespace(ifc_state=InformationFlowState(labels=InformationFlowLabels()),
                            ifc_labels=InformationFlowLabels())
    tainted_labels = InformationFlowLabels(sources=(SourceLabel(
        principal="external", domain="web", resource_id="page", bridge_instance="web",
        sensitivity="internal", authorized_principals=frozenset({"external"}),
        integrity="untrusted", integrity_effect="active_ingest",
    ),))
    tainted = SimpleNamespace(ifc_state=InformationFlowState(labels=tainted_labels),
                              ifc_labels=InformationFlowLabels())
    live = home / relative
    live.parent.mkdir(parents=True, exist_ok=True)
    token = set_current_turn(SimpleNamespace(turn_id=f"clean-{relative}", auth_context=clean,
                                             ifc_labels=InformationFlowLabels()))
    try:
        backend = WriteGuardBackend(home, ["prompts", "memory", "skills"],
                                    enforce_core_memory_readonly=False)
        backend._writable_roots.append(home)
        assert backend.write(relative, "text").error is None
    finally:
        reset_current_turn(token)
    proposal = home / "scratch" / "proposals" / "upgrade" / "branch"
    checkout = tmp_path / "pr-leases" / "branch"
    token = set_current_turn(SimpleNamespace(turn_id=f"proposal-{relative}", auth_context=tainted,
                                             ifc_labels=InformationFlowLabels()))
    try:
        # The same backend serves the home and proposal subtree: exclusion must
        # be based on the resolved target, not on a separate backend instance.
        home_proposal = home / "scratch" / "proposals" / "upgrade" / "branch" / relative
        home_proposal.parent.mkdir(parents=True, exist_ok=True)
        assert WriteGuardBackend(home, ["scratch"]).write(
            str(home_proposal), "text",
        ).error is None
        for root in (proposal, checkout):
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                target.write_text("seed", encoding="utf-8")
            backend = WriteGuardBackend(root, ["prompts", "memory", "skills"],
                                        enforce_core_memory_readonly=False)
            backend._writable_roots.append(root)
            result = backend.replace(relative, "text")
            # Model tool authorization rejects tainted code leases; direct
            # backend callers retain ordinary policy irrespective of taint.
            assert result.error is None
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("backend_kind", ["guard", "readonly"])
@pytest.mark.parametrize("method", ["execute", "aexecute"])
def test_shell_methods_never_forwarded(home, monkeypatch, backend_kind, method):
    backend = (WriteGuardBackend(home, ["state"]) if backend_kind == "guard"
               else ReadOnlyFilesystemBackend(home))
    # Simulate an upstream release adding shell execution to FilesystemBackend.
    monkeypatch.setattr(backend._fs, method, lambda *args: "executed", raising=False)
    assert hasattr(backend._fs, method)
    assert not hasattr(backend, method)
    with pytest.raises(AttributeError, match="does not forward"):
        getattr(backend, method)


class TestBinaryReads:
    def test_missing_private_import_keeps_reads_working(self, home, monkeypatch):
        import builtins
        import importlib.util
        import sys
        import mimir.readonly_backend as original

        real_import = builtins.__import__

        def without_private(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "deepagents.backends.filesystem" and "_get_backend_read_file_type" in fromlist:
                raise ImportError("simulated upstream private symbol removal")
            if name == "deepagents.backends.utils" and any(
                symbol in fromlist for symbol in ("check_empty_content", "slice_read_response")
            ):
                raise ImportError("simulated upstream utility removal")
            return real_import(name, globals, locals, fromlist, level)

        monkeypatch.setattr(builtins, "__import__", without_private)
        spec = importlib.util.spec_from_file_location("mimir._binary_import_probe", original.__file__)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        assert module._get_backend_read_file_type is None
        (home / "text.txt").write_text("hello\n")
        (home / "blob.bin").write_bytes(b"a\x00b")
        (home / "picture.png").write_bytes(b"\x89PNG\r\n\x1a\n")
        backend = module._RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
        assert backend.read("/text.txt").file_data["content"] == "hello\n"
        assert "Binary file:" in backend.read("/blob.bin").error
        assert backend.read("/picture.png").file_data["encoding"] == "base64"

    @pytest.mark.parametrize("payload", [b"hello\n", b"", b" \n", b"a\r\nb\rc\n"])
    @pytest.mark.parametrize(("offset", "limit"), [(0, 2000), (1, 1), (100, 1)])
    def test_normal_text_delegates(self, home, monkeypatch, payload, offset, limit):
        from deepagents.backends import FilesystemBackend

        (home / "normal.txt").write_bytes(payload)
        upstream = FilesystemBackend(root_dir=home, virtual_mode=True)
        expected = upstream.read("/normal.txt", offset, limit)
        calls = []
        real_read = FilesystemBackend.read

        def tracked(self, file_path, offset=0, limit=2000):
            calls.append((file_path, offset, limit))
            return real_read(self, file_path, offset, limit)

        monkeypatch.setattr(FilesystemBackend, "read", tracked)
        actual = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True).read(
            "/normal.txt", offset, limit,
        )
        assert actual == expected
        assert calls == [("/normal.txt", offset, limit)]

    @pytest.mark.parametrize("content", ["hello\nworld\n", "", " \n", "a\nb\nc"])
    @pytest.mark.parametrize(("offset", "limit"), [(0, 2000), (1, 1), (100, 1)])
    def test_exceptional_text_matches_upstream_format(self, content, offset, limit):
        from deepagents.backends.protocol import ReadResult
        from deepagents.backends.utils import check_empty_content, slice_read_response
        from mimir.readonly_backend import _read_decoded_text

        empty = check_empty_content(content)
        expected = (
            ReadResult(file_data={"content": empty, "encoding": "utf-8"})
            if empty else slice_read_response({"content": content, "encoding": "utf-8"}, offset, limit)
        )
        assert _read_decoded_text(content, offset, limit) == expected

    @pytest.mark.parametrize("backend_kind", ["guard", "readonly", "route"])
    @pytest.mark.asyncio
    async def test_docx_binary_error(self, home: Path, backend_kind: str) -> None:
        target = home / "template.docx"
        with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("word/document.xml", "<document><p>office needle</p></document>")
        backend = {
            "guard": lambda: WriteGuardBackend(home, ["state"]),
            "readonly": lambda: ReadOnlyFilesystemBackend(home),
            "route": lambda: _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True),
        }[backend_kind]()
        for result in (backend.read("/template.docx"), await backend.aread("/template.docx")):
            assert result.file_data is None
            assert result.error.startswith("Binary file: kind=zip-based Office document (DOCX);")
            assert f"size={target.stat().st_size} bytes" in result.error
            assert "python -c" in result.error and "zipfile" in result.error
            assert "word/document.xml" in result.error and "strip XML tags" in result.error
            assert "pdftotext" not in result.error
            assert "codec" not in result.error and "position" not in result.error
            assert len(result.error) < 500
        assert "/template.docx" in [entry["path"] for entry in backend.ls("/").entries]

    @pytest.mark.parametrize(("name", "payload", "kind", "hint"), [
        ("report.pdf", b"%PDF-1.7\n", "PDF", "pdftotext"),
        ("report.data", b"%PDF-1.7\n", "PDF", "pdftotext"),
        ("blob.bin", b"needle\x00payload", "binary", "text export"),
        ("opaque", b"\xff\x01\xfe", "binary", "text export"),
        ("sheet.xlsx", b"PK\x03\x04\x00", "zip-based Office document (XLSX)", "No extractor on this deployment"),
        ("slides.pptx", b"PK\x03\x04\x00", "zip-based Office document (PPTX)", "No extractor on this deployment"),
    ])
    def test_binary_formats(self, home: Path, monkeypatch, name, payload, kind, hint) -> None:
        (home / name).write_bytes(payload)
        backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
        result = backend.read(f"/{name}")
        assert result.file_data is None
        assert f"kind={kind}; size={len(payload)} bytes" in result.error
        assert hint in result.error
        assert "codec" not in result.error and len(result.error) < 500
        if kind != "PDF":
            assert "pdftotext" not in result.error
        monkeypatch.setattr(backend, "_ripgrep_search", lambda *args: None)
        assert backend.grep("needle", f"/{name}").matches == []

    @pytest.mark.parametrize(("payload", "expected", "replacement"), [
        (b"caf\xe9\nsecond\n", "caf\ufffd\n", True),
        (b"\xef\xbb\xbfhello\nsecond\n", "hello\n", False),
        (b"a" * 4095 + "\u00e9".encode() + b"\n", "a" * 4095 + "\u00e9\n", False),
    ])
    def test_text_encodings(self, home: Path, payload, expected, replacement) -> None:
        (home / "text.txt").write_bytes(payload)
        backend = WriteGuardBackend(home, ["state"])
        result = backend.read("/text.txt", limit=1)
        assert result.error is None
        assert result.file_data["content"].startswith(expected)
        assert ("UTF-8 with replacement" in result.file_data["content"]) is replacement
        assert "second" not in result.file_data["content"]

    def test_binary_probe_is_bounded(self, home: Path, monkeypatch) -> None:
        import mimir.readonly_backend as module

        target = home / "large.docx"
        target.write_bytes(b"PK\x03\x04" + b"\x00" * 100_000)
        real_fdopen = os.fdopen
        reads = []

        class ProbeOnly(io.BufferedReader):
            def read(self, size=-1):
                reads.append(size)
                assert size == 4096
                return super().read(size)

        monkeypatch.setattr(module.os, "fdopen", lambda fd, mode: ProbeOnly(real_fdopen(fd, mode)))
        backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
        assert "size=100004 bytes" in backend.read("/large.docx").error
        assert reads == [4096]


class TestWriteGuardBackend:
    @staticmethod
    def _provenance_paths(provenance) -> tuple[str, ...]:
        assert provenance is not None
        return tuple(source.resource_id for source in provenance.sources)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path_form", ["absolute", "virtual", "default"])
    async def test_agrep_matches_sync_grep_provenance(
        self,
        home: Path,
        path_form: str,
    ) -> None:
        docs = home / "docs"
        docs.mkdir()
        matches = [docs / "one.txt", docs / "two.txt"]
        for match in matches:
            match.write_text("shared needle\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        path = {"absolute": str(docs), "virtual": "/docs", "default": None}[path_form]

        sync_token = begin_protected_result_capture()
        try:
            sync_result = backend.grep("shared needle", path)
        finally:
            sync_provenance = end_protected_result_capture(sync_token)

        async_token = begin_protected_result_capture()
        try:
            async_result = await backend.agrep("shared needle", path)
        finally:
            async_provenance = end_protected_result_capture(async_token)

        expected = {str(match.resolve()) for match in matches}
        assert sync_result.error is None
        assert async_result.error is None
        sync_paths = self._provenance_paths(sync_provenance)
        async_paths = self._provenance_paths(async_provenance)
        assert len(async_paths) == len(sync_paths) == len(expected)
        assert set(async_paths) == set(sync_paths) == expected

    @pytest.mark.asyncio
    async def test_agrep_provenance_ignores_legacy_ledger(
        self,
        home: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        docs = home / "docs"
        docs.mkdir()
        trusted = docs / "trusted.txt"
        untrusted = docs / "untrusted.txt"
        trusted.write_text("shared needle\n", encoding="utf-8")
        untrusted.write_text("shared needle\n", encoding="utf-8")
        (home / ".mimir" / "file-integrity.json").write_text(
            json.dumps({"docs/untrusted.txt": "untrusted"}),
            encoding="utf-8",
        )
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        token = begin_protected_result_capture()
        try:
            result = await backend.agrep("shared needle", str(docs))
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        assert set(self._provenance_paths(provenance)) == {
            str(trusted.resolve()), str(untrusted.resolve()),
        }
        labels = classify_protected_result(
            "agrep",
            {"path": str(docs)},
            None,
            ToolAuthorization(
                tool_name="agrep",
                decision=OperationDecision.RESOURCE_SCOPED,
                allowed=True,
            ),
            provenance=provenance,
        )
        assert labels is not None
        assert labels.has_untrusted_active_ingest is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method",
        [
            name
            for name, member in vars(_RootAwareFilesystemBackend).items()
            if inspect.iscoroutinefunction(member)
            and name.startswith("a")
            and (
                name == "als" or (
                    name[1:] in vars(_RootAwareFilesystemBackend)
                    and any(
                        "_publish_read" in referenced_name
                        for referenced_name in vars(
                            _RootAwareFilesystemBackend
                        )[name[1:]].__code__.co_names
                    )
                )
            )
        ],
    )
    async def test_every_async_read_override_publishes_exact_provenance(
        self,
        home: Path,
        method: str,
    ) -> None:
        docs = home / "docs"
        docs.mkdir()
        target = docs / "match.txt"
        target.write_text("shared needle\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        calls = {
            "aread": lambda: backend.aread(str(target)),
            "als": lambda: backend.als(str(docs)),
            "aglob": lambda: backend.aglob("*.txt", str(docs)),
            "agrep": lambda: backend.agrep("shared needle", str(docs)),
        }

        token = begin_protected_result_capture()
        try:
            result = await calls[method]()
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        expected = docs if method == "als" else target
        assert self._provenance_paths(provenance) == (str(expected.resolve()),)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["ls", "als"])
    @pytest.mark.parametrize(
        ("relative", "integrity"),
        [("state", "trusted"), ("state/pollers/x", "untrusted"), ("", "untrusted")],
        ids=["trusted-parent", "untrusted-subtree", "home-root"],
    )
    async def test_ls_labels_listed_directory_once(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, method: str,
        relative: str, integrity: str,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        poller = home / "state" / "pollers" / "x"
        poller.mkdir(parents=True)
        (poller / "notes.md").write_text("poller needle\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        directory = home / relative

        token = begin_protected_result_capture()
        try:
            result = getattr(backend, method)(str(directory))
            if method == "als":
                result = await result
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        assert provenance is not None
        assert len(provenance.sources) == 1
        source = provenance.sources[0]
        assert source.resource_id == str(directory.resolve())
        assert source.domain == "filesystem"
        assert source.integrity == integrity
        labels = classify_protected_result(
            method, {"path": str(directory)}, None,
            ToolAuthorization(
                tool_name=method, decision=OperationDecision.RESOURCE_SCOPED,
                allowed=True, flow_direction=ToolFlowDirection.SOURCE,
            ),
            result=result, provenance=provenance,
        )
        assert labels is not None
        assert labels.has_untrusted_active_ingest is (integrity == "untrusted")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["ls", "als"])
    @pytest.mark.parametrize("target_kind", ["file", "directory"])
    @pytest.mark.parametrize("untrusted", [True, False], ids=["untrusted", "trusted"])
    async def test_ls_labels_resolved_symlink_children(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, method: str,
        target_kind: str, untrusted: bool,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        directory = home / "state" / "notes"
        directory.mkdir(parents=True)
        target_root = home / "state" / ("pollers/x" if untrusted else "other")
        target_root.mkdir(parents=True)
        target = target_root / "target"
        if target_kind == "directory":
            target.mkdir()
        else:
            target.write_text("benign fixture\n", encoding="utf-8")
        (directory / "reference").symlink_to(
            target, target_is_directory=(target_kind == "directory"),
        )
        ordinary = directory / "ordinary.md"
        ordinary.write_text("ordinary fixture\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        token = begin_protected_result_capture()
        try:
            result = getattr(backend, method)(str(directory))
            if method == "als":
                result = await result
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        entry_paths = {
            str(backend._fs._resolve_path(entry["path"]).resolve())
            for entry in result.entries or ()
        }
        assert str(target.resolve()) in entry_paths
        assert str(ordinary.resolve()) in entry_paths
        assert provenance is not None
        assert len(provenance.sources) == 2
        sources = {source.resource_id: source for source in provenance.sources}
        assert set(sources) == {str(directory.resolve()), str(target.resolve())}
        assert sources[str(directory.resolve())].integrity == "trusted"
        assert sources[str(target.resolve())].integrity == (
            "untrusted" if untrusted else "trusted"
        )
        labels = classify_protected_result(
            method, {"path": str(directory)}, None,
            ToolAuthorization(
                tool_name=method, decision=OperationDecision.RESOURCE_SCOPED,
                allowed=True, flow_direction=ToolFlowDirection.SOURCE,
            ),
            result=result, provenance=provenance,
        )
        assert labels is not None
        assert labels.has_untrusted_active_ingest is untrusted

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["ls", "als"])
    @pytest.mark.parametrize("resolution_error", [OSError, RuntimeError, ValueError])
    async def test_ls_omits_symlink_when_its_provenance_cannot_be_resolved(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, method: str,
        resolution_error: type[Exception],
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        directory = home / "state" / "notes"
        directory.mkdir(parents=True)
        target_root = home / "state" / "pollers" / "x"
        target_root.mkdir(parents=True)
        target = target_root / "target.md"
        target.write_text("benign fixture\n", encoding="utf-8")
        (directory / "reference.md").symlink_to(target)
        (directory / "ordinary.md").touch()
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        real_sources = backend._fs._read_path_sources
        real_resolve = Path.resolve
        failed_resolutions = []

        def fail_target_resolution(candidate: Path, strict: bool = False) -> Path:
            if strict and candidate == target:
                failed_resolutions.append(candidate)
                raise resolution_error("simulated provenance resolution failure")
            return real_resolve(candidate, strict=strict)

        def read_sources(paths, **kwargs):
            if paths != [target]:
                return real_sources(paths, **kwargs)
            with monkeypatch.context() as patch:
                patch.setattr(Path, "resolve", fail_target_resolution)
                return real_sources(paths, **kwargs)

        monkeypatch.setattr(backend._fs, "_read_path_sources", read_sources)
        token = begin_protected_result_capture()
        try:
            result = getattr(backend, method)(str(directory))
            if method == "als":
                result = await result
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        assert "listing is incomplete" in result.incomplete_notice
        assert [entry["path"] for entry in result.entries] == ["/state/notes/ordinary.md"]
        assert failed_resolutions == [target]
        assert self._provenance_paths(provenance) == (str(directory),)

    @pytest.mark.parametrize("method", ["ls", "als"])
    @pytest.mark.parametrize("error_kind", ["outside", "not-directory"])
    @pytest.mark.asyncio
    async def test_erroring_ls_publishes_no_source(
        self, tmp_path: Path, method: str, error_kind: str,
    ) -> None:
        home = tmp_path / "home"
        home.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        file = home / "notes.md"
        file.write_text("needle\n", encoding="utf-8")
        target = outside if error_kind == "outside" else file
        backend = WriteGuardBackend(
            root_dir=home, writable_dirs=["state"], guard_outside_root=True,
        )
        token = begin_protected_result_capture()
        try:
            result = getattr(backend, method)(str(target))
            if method == "als":
                result = await result
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is not None
        if error_kind == "outside":
            assert "outside_file_tool_roots" in result.error
        assert provenance is not None
        assert provenance.sources == ()
        assert provenance.content_free_error == result.error

    @pytest.mark.parametrize("method", ["glob", "grep"])
    def test_collection_reads_keep_per_match_taint(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, method: str,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        state = home / "state"
        poller = state / "pollers" / "x"
        poller.mkdir(parents=True)
        trusted = state / "trusted.md"
        untrusted = poller / "notes.md"
        for path in (trusted, untrusted):
            path.write_text("shared needle\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        token = begin_protected_result_capture()
        try:
            result = (
                backend.glob("**/*", str(state)) if method == "glob"
                else backend.grep("shared needle", str(state))
            )
        finally:
            provenance = end_protected_result_capture(token)

        assert result.error is None
        assert provenance is not None
        paths = {source.resource_id for source in provenance.sources}
        assert paths == {
            str(backend._fs._resolve_path(match["path"]).resolve())
            for match in result.matches or ()
        }
        assert {str(trusted), str(untrusted)} <= paths
        poller_source = next(
            source for source in provenance.sources
            if source.resource_id == str(untrusted)
        )
        assert poller_source.integrity == "untrusted"
        labels = classify_protected_result(
            method, {"path": str(state)}, None,
            ToolAuthorization(
                tool_name=method, decision=OperationDecision.RESOURCE_SCOPED,
                allowed=True, flow_direction=ToolFlowDirection.SOURCE,
            ),
            result=result, provenance=provenance,
        )
        assert labels is not None
        assert labels.has_untrusted_active_ingest is True

    @pytest.mark.parametrize("is_service", [False, True], ids=["non-admin", "service"])
    def test_skill_roots_are_readable_but_protected_names_and_writes_are_refused(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, is_service: bool,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        skill_files = []
        protected_files = []
        for root_name, skill_name in (
            ("skills", "operator-skill"),
            (".mimir_builtin_skills", "builtin-skill"),
        ):
            skill_dir = home / root_name / skill_name
            skill_dir.mkdir(parents=True)
            skill_file = skill_dir / "SKILL.md"
            skill_file.write_text(f"# {skill_name}\n", encoding="utf-8")
            skill_files.append(skill_file)
            for relative in (".env.local", "private.key", "certificate.pem", "credentials/note.md"):
                protected = skill_dir / relative
                protected.parent.mkdir(parents=True, exist_ok=True)
                protected.write_text("withheld\n", encoding="utf-8")
                protected_files.append(protected)

        service = ServicePrincipal(
            canonical="skills-loader",
            trigger="scheduled_tick",
            capabilities=("read_file",),
        )
        auth = AuthContext(
            principal="service:skills-loader" if is_service else "user:test",
            canonical_principal="skills-loader" if is_service else "test",
            roles=("service",) if is_service else ("user",),
            event_ingress=None,
            trigger=service.trigger if is_service else "user_message",
            channel_id="channel",
            interactivity=None,
            is_service=is_service,
            service_authority=service if is_service else None,
            enforcement_enabled=True,
        )
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        token = set_current_turn(SimpleNamespace(turn_id="skills-read", auth_context=auth))
        try:
            reads = [backend.read(str(path)) for path in skill_files]
            protected_reads = [backend.read(str(path)) for path in protected_files]
            writes = [backend.write(str(path), "replacement\n") for path in skill_files]
        finally:
            reset_current_turn(token)

        assert [result.file_data["content"] for result in reads] == [
            "# operator-skill\n",
            "# builtin-skill\n",
        ]
        assert all(
            result.error and "protected_name_match" in result.error
            for result in protected_reads
        )
        assert all(result.error and "Write blocked" in result.error for result in writes)
        assert [path.read_text(encoding="utf-8") for path in skill_files] == [
            "# operator-skill\n",
            "# builtin-skill\n",
        ]

    @pytest.mark.parametrize("is_service", [False, True], ids=["non-admin", "service"])
    def test_skills_middleware_loads_home_sources_without_errors(
        self,
        home: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        is_service: bool,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        sources = [home / ".mimir_builtin_skills", home / "skills"]
        for source, skill_name in zip(sources, ("builtin-skill", "operator-skill"), strict=True):
            skill_dir = source / skill_name
            skill_dir.mkdir(parents=True)
            (skill_dir / "SKILL.md").write_text(
                "---\n"
                f"name: {skill_name}\n"
                f"description: Test {skill_name}.\n"
                "---\n"
                "Instructions.\n",
                encoding="utf-8",
            )

        service = ServicePrincipal(canonical="skills-loader", trigger="scheduled_tick")
        auth = AuthContext(
            principal="service:skills-loader" if is_service else "user:test",
            canonical_principal="skills-loader" if is_service else "test",
            roles=("service",) if is_service else ("user",),
            event_ingress=None,
            trigger=service.trigger if is_service else "user_message",
            channel_id="channel",
            interactivity=None,
            is_service=is_service,
            service_authority=service if is_service else None,
            enforcement_enabled=True,
        )
        middleware = SkillsMiddleware(
            backend=WriteGuardBackend(root_dir=home, writable_dirs=["state"]),
            sources=[str(source) for source in sources],
        )

        token = set_current_turn(SimpleNamespace(turn_id="skills-load", auth_context=auth))
        try:
            update = middleware.before_agent({}, None, {})
        finally:
            reset_current_turn(token)

        assert update is not None
        assert {skill["name"] for skill in update["skills_metadata"]} == {
            "builtin-skill",
            "operator-skill",
        }
        assert not update.get("skills_load_errors")
        assert not any("Skills load errors" in record.message for record in caplog.records)

    def test_non_admin_docs_are_readable_discoverable_and_read_only(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        docs = home / "docs"
        docs.mkdir()
        (docs / "README.md").write_text("reference docs\n", encoding="utf-8")
        (docs / ".env.example").write_text("template docs\n", encoding="utf-8")
        protected = (
            docs / ".env.production",
            docs / ".env.local",
            docs / "private.key",
            docs / "certificate.pem",
            docs / "credentials" / "notes.md",
        )
        for path in protected:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("withheld\n", encoding="utf-8")
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="user:test",
            canonical_principal="test",
            roles=("user",),
            event_ingress=None,
            trigger="user_message",
            channel_id="channel",
            interactivity=None,
            is_service=False,
            enforcement_enabled=True,
        )
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        token = set_current_turn(SimpleNamespace(turn_id="docs-read", auth_context=auth))
        try:
            read = backend.read("/docs/README.md")
            template = backend.read("/docs/.env.example")
            templates = backend.glob("*.example", path="/docs")
            template_matches = backend.grep("template docs", path="/docs")
            glob = backend.glob("*.md", path="/docs")
            listing = backend.ls("/docs")
            write = backend.write("/docs/agent-note.md", "blocked\n")
            denied = [backend.read(str(path)) for path in protected]
        finally:
            reset_current_turn(token)

        assert read.error is None
        assert read.file_data["content"] == "reference docs\n"
        assert template.error is None
        assert template.file_data["content"] == "template docs\n"
        assert [match["path"] for match in templates.matches] == ["/docs/.env.example"]
        assert [match["path"] for match in template_matches.matches] == ["/docs/.env.example"]
        assert [match["path"] for match in glob.matches] == ["/docs/README.md"]
        assert {entry["path"] for entry in listing.entries} == {
            "/docs/README.md", "/docs/.env.example",
        }
        assert "Write blocked" in (write.error or "")
        assert not (docs / "agent-note.md").exists()
        assert all(result.error and "protected_name_match" in result.error for result in denied)

    def test_service_turn_offloads_large_result_and_reads_it_back(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("MIMIR_HOME", str(home))
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        middleware = MimirFilesystemMiddleware(
            backend=backend, tool_token_limit_before_evict=1,
        )
        auth = AuthContext(
            principal="service:synthesis",
            canonical_principal="synthesis",
            roles=("service",),
            event_ingress=None,
            trigger="saga_session_end",
            channel_id="channel",
            interactivity=None,
            is_service=True,
            enforcement_enabled=True,
            ifc_labels=InformationFlowLabels(),
            ifc_state=InformationFlowState(InformationFlowLabels()),
        )
        content = "offloaded service result " * 10

        from mimir.access_control import ensure_turn_scratch
        scratch = ensure_turn_scratch(home, "spill")
        token = set_current_turn(SimpleNamespace(turn_id="spill", auth_context=auth,
                                                 turn_scratch_path=scratch))
        try:
            processed, evicted = middleware._process_large_message(
                ToolMessage(content=content, tool_call_id="service-call"), backend,
            )
            result = backend.read(f"{middleware._large_tool_results_prefix}/spill/service-call")
        finally:
            reset_current_turn(token)

        artifact_root = framework_large_tool_results_root(home)
        assert artifact_root is not None
        assert evicted is True
        assert f"{middleware._large_tool_results_prefix}/spill" in str(processed.content)
        assert result.error is None
        assert result.file_data["content"] == content
        assert (artifact_root / "spill" / "service-call").read_text(encoding="utf-8") == content

        sibling = artifact_root.parent / f"{artifact_root.name}-private" / "blocked.txt"
        denied = backend.write(str(sibling), "blocked")
        assert "Write blocked" in (denied.error or "")

    def test_allows_write_to_writable_root(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/note.txt", content="hi")
        assert getattr(r, "error", None) is None

    def test_allows_write_to_nested_path_under_writable_root(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/sub/dir/note.txt", content="hi")
        assert getattr(r, "error", None) is None

    def test_blocks_write_to_non_writable_dir(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/logs/bad.txt", content="hi")
        assert "Write blocked" in (getattr(r, "error", "") or "")
        hard = next(fields for kind, fields in events if kind == "hard_boundary_denied")
        assert hard["tool"] == "write_file"
        assert hard["boundary"] == "filesystem_write_guard"
        assert hard["reason"] == "filesystem_target_not_writable"
        assert hard["target"] == str(home / "logs" / "bad.txt")

    def test_blocks_write_to_implicit_dir(self, home: Path) -> None:
        # .mimir/ is not in writable_dirs; saga db must not be writable
        # via deepagents Write tool.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/.mimir/db.sqlite", content="hi")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    @pytest.mark.parametrize(
        "file_path",
        [
            "/pollers-overrides.yaml",
            "/saga.toml",
            "/compose.env",
        ],
    )
    def test_blocks_top_level_home_files(self, home: Path, file_path: str) -> None:
        # pollers-overrides.yaml is agent-managed through its dedicated validated
        # tool, not by widening the generic file tool's top-level write access.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path=file_path, content="x\n")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_blocks_write_to_identities_yaml(self, home: Path) -> None:
        # state/ is writable, but identities.yaml (the auth identity + role
        # registry) is denied to the agent's file tools — a prompt-injected
        # chat user must not be able to grant themselves an admin role.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/identities.yaml", content="people: []\n")
        assert "identities.yaml" in (getattr(r, "error", "") or "")

    def test_blocks_edit_to_identities_yaml(self, home: Path) -> None:
        (home / "state" / "identities.yaml").write_text("people: []\n")
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.edit(
            file_path="/state/identities.yaml",
            old_string="people: []",
            new_string="people: [{canonical: x, access: {roles: [admin]}}]",
        )
        assert "identities.yaml" in (getattr(r, "error", "") or "")

    def test_blocks_upload_to_identities_yaml(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        results = b.upload_files([("/state/identities.yaml", b"people: []\n")])
        assert results and results[0].error == "permission_denied"

    def test_allows_other_state_files(self, home: Path) -> None:
        # Only identities.yaml is protected; the rest of state/ stays writable
        # (e.g. the agent's own web_ui.json name/skin config).
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/web_ui.json", content="{}\n")
        assert getattr(r, "error", None) is None

    def test_reads_unrestricted(self, home: Path) -> None:
        # Read tools must NOT be path-restricted — file_search and Grep
        # operate over the whole home, including ro dirs.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        result = b.read(file_path="/logs/existing.txt")
        # deepagents 0.6 wraps reads in a ReadResult; surface the content
        # via str() / .content depending on the version.
        text = getattr(result, "content", None) or str(result)
        assert "preexisting" in text

    def test_read_with_container_absolute_path(self, home: Path) -> None:
        # Agents in muninn-mimir frequently see container-absolute paths
        # (e.g. /mimir-home/state/x.md) in shell output and feedback
        # signals, then call read_file with that exact path. Upstream's
        # virtual_mode=True double-prefixes the path; the
        # _RootAwareFilesystemBackend strips the cwd prefix so both
        # forms resolve to the same file. Regression for turn
        # 1da3c007b611 where 4 read_file calls failed against existing
        # files because the agent passed the absolute container path.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        absolute = f"{home}/logs/existing.txt"
        result = b.read(file_path=absolute)
        text = getattr(result, "content", None) or str(result)
        assert "preexisting" in text

    @pytest.mark.parametrize(
        "file_path",
        ["attachments/fetch-cache/body.txt", "/attachments/fetch-cache/body.txt"],
    )
    def test_read_fetch_cache_relative_and_virtual_paths(
        self, home: Path, file_path: str,
    ) -> None:
        cache = home / "attachments" / "fetch-cache"
        cache.mkdir(parents=True)
        (cache / "body.txt").write_text("fetched body\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])

        result = backend.read(file_path=file_path)

        assert result.error is None
        assert result.file_data["content"] == "fetched body\n"

    def test_write_with_container_absolute_path(self, home: Path) -> None:
        # Writes via the container-absolute form must reach the same
        # file as the virtual form. Without the prefix-strip, the write
        # would land at <home>/<home>/state/x.txt — outside the writable
        # root, so it would error AND/OR write to the wrong place.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        absolute = f"{home}/state/from-absolute.txt"
        r = b.write(file_path=absolute, content="ok")
        assert getattr(r, "error", None) is None
        assert (home / "state" / "from-absolute.txt").read_text() == "ok"

    def test_blocks_edit_outside_writable_root(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.edit(
            file_path="/logs/existing.txt",
            old_string="preexisting",
            new_string="rewritten",
        )
        assert "Edit blocked" in (getattr(r, "error", "") or "")

    def test_normalizes_leading_slashes(self, home: Path) -> None:
        # writable_dirs entries can be passed with or without leading
        # slash; both should match.
        for i, root in enumerate(("state", "/state", "state/")):
            b = WriteGuardBackend(root_dir=home, writable_dirs=[root])
            r = b.write(file_path=f"/state/x{i}.txt", content="hi")
            assert getattr(r, "error", None) is None

    def test_upload_files_partial_block(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        results = b.upload_files([
            ("/state/ok.txt", b"a"),
            ("/logs/blocked.txt", b"b"),
        ])
        # Any blocked path → entire batch is rejected (atomic semantics).
        # Every input gets a ``permission_denied`` response so the caller
        # can tell nothing was uploaded; allowed paths intentionally
        # surface the same error rather than ambiguous silent success.
        errors = [getattr(r, "error", None) for r in results]
        assert errors == ["permission_denied", "permission_denied"]

    def test_blocks_dotdot_traversal(self, home: Path) -> None:
        # PurePosixPath alone doesn't collapse ``..`` — without explicit
        # rejection, ``/state/../logs/evil.txt`` would have ``/state``
        # in path.parents and slipped through.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/../logs/evil.txt", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_blocks_dotdot_nested(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="state/sub/../../.mimir/db.sqlite", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_blocks_absolute_path_outside_home(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        # Leading slash strips → resolved under home, so ``/etc/passwd``
        # becomes ``<home>/etc/passwd`` which isn't in any writable root.
        r = b.write(file_path="/etc/passwd", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_blocks_symlink_escape(self, home: Path) -> None:
        # A symlink from inside a writable root pointing OUTSIDE
        # the writable root must be blocked — even though the visible
        # path passes the lexical check, ``Path.resolve()`` follows the
        # link and the target lands outside.
        target_dir = home / "logs"
        link = home / "state" / "escape"
        link.symlink_to(target_dir, target_is_directory=True)
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/escape/evil.txt", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_blocks_internal_symlink(self, home: Path) -> None:
        (home / "state" / "sub").mkdir()
        link = home / "state" / "alias"
        link.symlink_to(home / "state" / "sub", target_is_directory=True)
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state/alias/note.txt", content="ok")
        assert r.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        assert not (home / "state" / "sub" / "note.txt").exists()

    def test_prefix_collision_does_not_grant_access(self, home: Path) -> None:
        # writable_dirs=["state"] must NOT match ``state-backup/`` — the
        # lexical prefix string ``state`` is a prefix of ``state-backup``
        # but ``state-backup`` is a sibling, not a descendant.
        (home / "state-backup").mkdir()
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        r = b.write(file_path="/state-backup/x.txt", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_rejects_dot_writable_dir(self, home: Path) -> None:
        # A bogus folder spec ``.:rw`` (or empty after strip) used to
        # alias the root and make everything writable. We log + drop it.
        b = WriteGuardBackend(root_dir=home, writable_dirs=[".", "..", "", "state"])
        # Only ``state`` and the framework-owned artifact root should survive.
        assert b._writable_roots == [
            (home / "state").resolve(), framework_large_tool_results_root(home),
        ]
        r = b.write(file_path="/.mimir/db.sqlite", content="no")
        assert "Write blocked" in (getattr(r, "error", "") or "")

    def test_drain_denials_captures_blocked_writes(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        # Pre-fix permission_denials in TurnRecord was always empty —
        # the SDK reported WriteGuard refusals via that field, but the
        # deepagents cutover dropped the capture path. Now blocked
        # write/edit/upload land in self._denials and run_turn drains
        # them into the TurnRecord at end of turn.
        b.write(file_path="/logs/blocked.txt", content="no")
        b.edit(file_path="/logs/existing.txt", old_string="x", new_string="y")
        b.upload_files([("/logs/up.txt", b"x")])
        denials = b.drain_denials()
        assert len(denials) == 3
        ops = sorted(d["op"] for d in denials)
        assert ops == ["edit", "upload", "write"]
        # Drain clears, so the next call returns nothing.
        assert b.drain_denials() == []


    def test_drain_denials_can_scope_by_turn_id(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        from mimir._context import reset_current_turn, set_current_turn
        from mimir.models import TurnContext

        ctx1 = TurnContext(
            turn_id="t-one",
            session_id="s-one",
            trigger="user_message",
            channel_id="discord-1",
            started_at=0.0,
        )
        tok1 = set_current_turn(ctx1)
        try:
            b.write(file_path="/logs/one.txt", content="no")
        finally:
            reset_current_turn(tok1)

        ctx2 = TurnContext(
            turn_id="t-two",
            session_id="s-two",
            trigger="user_message",
            channel_id="discord-2",
            started_at=0.0,
        )
        tok2 = set_current_turn(ctx2)
        try:
            b.edit(file_path="/logs/two.txt", old_string="x", new_string="y")
        finally:
            reset_current_turn(tok2)

        one = b.drain_denials(turn_id="t-one")
        assert [d["file_path"] for d in one] == ["/logs/one.txt"]
        assert b.drain_denials(turn_id="t-one") == []

        two = b.drain_denials(turn_id="t-two")
        assert [d["file_path"] for d in two] == ["/logs/two.txt"]
        assert b.drain_denials() == []

    def test_denials_not_recorded_on_allowed_writes(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        b.write(file_path="/state/ok.txt", content="hi")
        assert b.drain_denials() == []

    def test_explicit_allowlist_blocks_unknown_method(self, home: Path) -> None:
        # __getattr__ no longer passes through arbitrary attribute
        # access — only methods on _ALLOWED_READS forward. A future
        # deepagents release adding ``delete_file`` must AttributeError
        # until we audit and wrap it.
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        with pytest.raises(AttributeError):
            b.some_future_mutator  # noqa: B018
        # Known read methods still forward.
        assert callable(b.read)
        assert callable(b.ls)

    def test_current_async_fs_methods_forward(self, home: Path) -> None:
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        assert callable(b.ls)
        assert callable(b.grep)
        assert callable(b.glob)
        assert callable(b.als)
        assert callable(b.agrep)
        assert callable(b.aglob)
        for obsolete in (
            "ls_info", "als_info", "glob_info", "aglob_info", "grep_raw", "agrep_raw",
        ):
            with pytest.raises(AttributeError):
                getattr(b, obsolete)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("method", ["aedit", "aupload_files"])
    async def test_async_mutations_run_filesystem_work_off_loop(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, method: str,
    ) -> None:
        backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        loop_thread = threading.get_ident()
        worker_threads: list[int] = []

        if method == "aedit":
            monkeypatch.setattr(
                backend,
                "edit",
                lambda **_kwargs: worker_threads.append(threading.get_ident()),
            )
            await backend.aedit("/state/file", "old", "new")
        else:
            monkeypatch.setattr(
                backend,
                "upload_files",
                lambda _files: worker_threads.append(threading.get_ident()),
            )
            await backend.aupload_files([("/state/file", b"content")])

        assert len(worker_threads) == 1
        assert worker_threads[0] != loop_thread


def test_replace_file_existing_missing_and_async(home: Path) -> None:
    import stat

    backend = WriteGuardBackend(home, ["state"])
    target = home / "state" / "today.md"
    target.write_bytes(b"original\x00")
    target.chmod(0o600)
    inode = target.stat().st_ino
    result = backend.replace("/state/today.md", "new\n")
    assert result.error is None
    assert target.read_bytes() == b"new\n"
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert target.stat().st_ino != inode
    missing = home / "state" / "missing.md"
    assert backend.replace("/state/missing.md", "new").error == (
        "File '/state/missing.md' does not exist. Use write_file to create new files."
    )
    assert not missing.exists()


@pytest.mark.timeout(5)
def test_replace_file_refuses_fifo_without_blocking(home: Path, monkeypatch) -> None:
    import stat
    import mimir.readonly_backend as filesystem

    target = home / "state" / "pipe"
    os.mkfifo(target)
    real_open = os.open

    def checked_open(path, flags, *args, **kwargs):
        if path == "pipe":
            # A missing flag fails promptly rather than hanging the test worker.
            assert flags & os.O_NONBLOCK
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(filesystem.os, "open", checked_open)
    result = filesystem._atomic_replace(home, "/state/pipe", "new", 32)
    assert "not a regular file" in result.error
    assert stat.S_ISFIFO(target.stat().st_mode)
    assert not list(target.parent.glob(".mimir-*.tmp"))


def test_replace_file_enforces_utf8_byte_cap(home: Path) -> None:
    from mimir.readonly_backend import _atomic_replace

    target = home / "state" / "today.md"
    target.write_text("original")
    assert "size limit" in _atomic_replace(home, "/state/today.md", "éé", 3).error
    assert target.read_text() == "original"
    assert not list(target.parent.glob(".mimir-*.tmp"))
    assert _atomic_replace(home, "/state/today.md", "é", 2).error is None


@pytest.mark.parametrize("field", ["st_ino", "st_dev"])
def test_replace_file_rechecks_target_identity(home: Path, monkeypatch, field: str) -> None:
    from types import SimpleNamespace
    import mimir.readonly_backend as filesystem

    target = home / "state" / "today.md"
    target.write_text("original")
    metadata = target.stat()
    real_stat = os.stat

    def changed_stat(path, *args, **kwargs):
        if path == "today.md" and kwargs.get("dir_fd") is not None:
            values = {name: getattr(metadata, name) for name in ("st_mode", "st_dev", "st_ino")}
            values[field] += 1
            return SimpleNamespace(**values)
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(filesystem.os, "stat", changed_stat)
    monkeypatch.setattr(filesystem, "_OS_STAT", changed_stat)
    monkeypatch.setattr(os, "supports_dir_fd", os.supports_dir_fd | {changed_stat})
    monkeypatch.setattr(os, "supports_follow_symlinks", os.supports_follow_symlinks | {changed_stat})
    result = filesystem._atomic_replace(home, "/state/today.md", "new", 32)
    assert "changed during replacement" in result.error
    assert target.read_text() == "original"
    assert not list(target.parent.glob(".mimir-*.tmp"))


def test_replace_file_refuses_symlink_to_writable_regular_file(home: Path) -> None:
    target = home / "state" / "real.md"
    target.write_text("original")
    (home / "state" / "alias.md").symlink_to(target)
    backend = WriteGuardBackend(home, ["state"])
    assert backend.replace("/state/alias.md", "wrong").error
    assert target.read_text() == "original"


def test_replace_file_refuses_symlinked_parent_within_writable_root(home: Path) -> None:
    directory = home / "state" / "real"
    directory.mkdir()
    target = directory / "today.md"
    target.write_text("original")
    (home / "state" / "alias").symlink_to(directory, target_is_directory=True)
    assert WriteGuardBackend(home, ["state"]).replace("/state/alias/today.md", "new").error
    assert target.read_text() == "original"


def test_replace_file_target_probe_requires_nofollow(home: Path, monkeypatch) -> None:
    target = home / "state" / "today.md"
    target.write_text("original")
    real_open = os.open
    probes = []

    def checked_open(path, flags, *args, **kwargs):
        if path == "today.md":
            probes.append(flags)
            assert flags & os.O_NOFOLLOW
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", checked_open)
    assert WriteGuardBackend(home, ["state"]).replace("/state/today.md", "new").error is None
    assert probes


def test_replace_file_tool_dispatches_through_guard(home: Path) -> None:
    backend = WriteGuardBackend(home, ["state"])
    target = home / "state" / "today.md"
    target.write_text("original")
    tool = next(tool for tool in MimirFilesystemMiddleware(backend=backend).tools
                if tool.name == "replace_file")
    runtime = SimpleNamespace(tool_call_id="replace-call")
    result = tool.func(file_path="/state/today.md", content="new", runtime=runtime)
    assert result.status == "success"
    assert target.read_text() == "new"
    denied = tool.func(file_path="/logs/existing.txt", content="bad", runtime=runtime)
    assert denied.status == "error"
    assert backend.drain_denials()[0]["op"] == "replace"


@pytest.mark.asyncio
@pytest.mark.parametrize("async_path", [False, True], ids=["sync", "async"])
async def test_replace_file_tool_refuses_incident_shrink_and_accepts_override(
    home: Path, async_path: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mimir.readonly_backend as filesystem

    target = home / "state" / "heartbeat-backlog.md"
    original = b"a" * 112_545
    content = "é" * 1_952  # 3,904 UTF-8 bytes
    target.write_bytes(original)
    tool = next(tool for tool in MimirFilesystemMiddleware(
        backend=WriteGuardBackend(home, ["state"]),
    ).tools if tool.name == "replace_file")
    assert tool.args_schema.model_fields["allow_shrink"].default is False
    runtime = SimpleNamespace(tool_call_id="replace-call")

    real_open = os.open

    def no_temporary_write(path, flags, *args, **kwargs):
        if isinstance(path, str) and path.startswith(".mimir-"):
            pytest.fail("shrink refusal must happen before opening a temporary file")
        return real_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(filesystem.os, "open", no_temporary_write)
        if async_path:
            refusal = await tool.coroutine(
                file_path="/state/heartbeat-backlog.md", content=content, runtime=runtime,
            )
        else:
            refusal = tool.func(
                file_path="/state/heartbeat-backlog.md", content=content, runtime=runtime,
            )
    assert refusal.status == "error"
    assert refusal.content == (
        "replace_file refused: new content (3904 bytes) is under 10% of the existing "
        "file (112545 bytes) and would delete most of it. Use edit_file for a partial "
        "change, or pass allow_shrink=true if replacing the whole file is intended."
    )
    assert target.read_bytes() == original
    assert not list(target.parent.glob(".mimir-*.tmp"))

    if async_path:
        success = await tool.coroutine(
            file_path="/state/heartbeat-backlog.md", content=content, runtime=runtime,
            allow_shrink=True,
        )
    else:
        success = tool.func(
            file_path="/state/heartbeat-backlog.md", content=content, runtime=runtime,
            allow_shrink=True,
        )
    assert success.status == "success"
    assert target.read_bytes() == content.encode("utf-8")


@pytest.mark.parametrize("existing,new,refused", [
    (1023, 0, False),
    (1024, 102, True),
    (1024, 103, False),
    (2000, 200, False),
    (2000, 199, True),
])
def test_replace_file_shrink_boundaries(
    home: Path, existing: int, new: int, refused: bool,
) -> None:
    target = home / "state" / "boundary.txt"
    target.write_bytes(b"a" * existing)
    result = WriteGuardBackend(home, ["state"]).replace("/state/boundary.txt", "b" * new)
    if refused:
        assert result.error is not None and "under 10%" in result.error
        assert target.read_bytes() == b"a" * existing
    else:
        assert result.error is None
        assert target.read_bytes() == b"b" * new


@pytest.mark.asyncio
async def test_replace_file_routes_and_refuses_unsafe_targets(home: Path, tmp_path: Path) -> None:
    route = tmp_path / "mounted"
    route.mkdir()
    target = route / "file"
    target.write_text("old")
    router = FileToolRouter(
        default=WriteGuardBackend(home, ["state"]),
        routes=build_file_tool_routes([(str(route), "rw")]),
    )
    assert (await router.areplace(str(target), "new")).path == str(target)
    assert target.read_text() == "new"
    outside = home / "logs" / "existing.txt"
    (home / "state" / "link").symlink_to(outside)
    (home / "state" / "parent").symlink_to(home / "logs", target_is_directory=True)
    for path in ("/state/link", "/state", "/state/parent/existing.txt"):
        assert WriteGuardBackend(home, ["state"]).replace(path, "bad").error
    assert outside.read_text() == "preexisting log line\n"
    assert ReadOnlyFilesystemBackend(route).replace("/file", "bad").error
    assert target.read_text() == "new"


def test_replace_file_failure_cleans_temp_and_retains_original(home: Path, monkeypatch) -> None:
    import mimir.readonly_backend as filesystem

    target = home / "state" / "today.md"
    target.write_bytes(b"old bytes\x00")
    original_replace = filesystem.os.replace

    def fail_replace(*args, **kwargs):
        raise OSError("injected rename failure")

    monkeypatch.setattr(filesystem.os, "replace", fail_replace)
    try:
        result = WriteGuardBackend(home, ["state"]).replace("/state/today.md", "new")
        assert "injected rename failure" in result.error
    finally:
        monkeypatch.setattr(filesystem.os, "replace", original_replace)
    assert target.read_bytes() == b"old bytes\x00"
    assert not list(target.parent.glob(".mimir-*.tmp"))


def test_replace_file_guard_denials_are_attributed(home: Path) -> None:
    from mimir.models import TurnContext

    for path in (home / "logs" / "existing.txt", home / "prompts" / "policy.md",
                 home / "memory" / "core" / "rule.md", home / "state" / "identities.yaml"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("unchanged")
    backend = WriteGuardBackend(home, ["state", "memory"])
    token = set_current_turn(TurnContext(
        turn_id="replace-guard", session_id="session", trigger="user_message",
        channel_id="test", started_at=0.0,
    ))
    try:
        for path in ("/logs/existing.txt", "/prompts/policy.md", "/memory/core/rule.md",
                     "/state/identities.yaml"):
            assert backend.replace(path, "bad").error
            assert (home / path.lstrip("/")).read_text() == "unchanged"
    finally:
        reset_current_turn(token)
    denials = backend.drain_denials()
    assert len(denials) == 4
    assert all(d["op"].startswith("replace") and d["turn_id"] == "replace-guard" for d in denials)
    assert {d["op"] for d in denials} == {
        "replace", "replace_prompts_readonly", "replace_core_memory_readonly",
        "replace_identities_protected",
    }


class TestCreateOnlyWrites:
    def test_middleware_dispatches_only_approved_filesystem_tools(
        self, home: Path,
    ) -> None:
        middleware = MimirFilesystemMiddleware(
            backend=WriteGuardBackend(home, ["state"]),
            tools=["read_file", "delete"],
            custom_tool_descriptions={"write_file": "overwrite anything"},
        )

        assert [tool.name for tool in middleware.tools] == [
            "ls", "read_file", "write_file", "edit_file", "replace_file", "glob", "grep", "execute",
        ]
        write_tool = next(tool for tool in middleware.tools if tool.name == "write_file")
        assert write_tool.description == (
            "Creates a new file and writes the supplied content. It never overwrites an "
            "existing path; when the target exists, use `edit_file` for a targeted change "
            "or `replace_file` for its full content. Parent "
            "directories are created as needed."
        )
        replacement = next(tool for tool in middleware.tools if tool.name == "replace_file")
        assert "existing regular file" in replacement.description
        assert "Any existing text you do not include is deleted" in replacement.description
        assert "prepend, append or change part of a file, use `edit_file`" in replacement.description
        assert "allow_shrink=true" in replacement.description
        editor = next(tool for tool in middleware.tools if tool.name == "edit_file")
        assert "does not require a prior read" in editor.description
        assert "For a deliberate full rewrite, use replace_file" in editor.description
        assert "must read" not in editor.description.lower()


    def test_home_collision_uses_canonical_virtual_path_without_audit(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from mimir.models import TurnContext

        target = home / "state" / "existing.txt"
        target.write_text("original", encoding="utf-8")
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = WriteGuardBackend(home, ["state"])

        token = set_current_turn(TurnContext(
            turn_id="collision-turn",
            session_id="session",
            trigger="user_message",
            channel_id="discord-channel",
            started_at=0.0,
        ))
        try:
            result = backend.write(str(target), "replacement")
        finally:
            reset_current_turn(token)

        assert result.error == (
            "File '/state/existing.txt' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert target.read_text(encoding="utf-8") == "original"
        assert backend.drain_denials() == []
        assert events == []

    @pytest.mark.asyncio
    async def test_home_async_collision_uses_canonical_virtual_path(self, home: Path) -> None:
        target = home / "state" / "existing-async.txt"
        target.write_text("original", encoding="utf-8")
        backend = WriteGuardBackend(home, ["state"])

        result = await backend.awrite(str(target), "replacement")

        assert result.error == (
            "File '/state/existing-async.txt' already exists. To add lines or make a partial change, "
            "use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert target.read_text(encoding="utf-8") == "original"
        assert backend.drain_denials() == []

    @pytest.mark.asyncio
    async def test_routed_sync_and_async_collisions_name_original_requests(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        route = tmp_path / "route"
        route.mkdir()
        (route / "sync.txt").write_text("sync", encoding="utf-8")
        (route / "async.txt").write_text("async", encoding="utf-8")
        router = FileToolRouter(
            default=WriteGuardBackend(home, ["state"]),
            routes=build_file_tool_routes([(str(route), "rw")]),
        )
        sync_path = str(route / "sync.txt")
        async_path = str(route / "async.txt")

        sync_result = router.write(sync_path, "changed")
        async_result = await router.awrite(async_path, "changed")

        assert sync_result.error == (
            f"File '{sync_path}' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert async_result.error == (
            f"File '{async_path}' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert sync_result.error != (
            "File '/sync.txt' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert async_result.error != (
            "File '/async.txt' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )
        assert (route / "sync.txt").read_text(encoding="utf-8") == "sync"
        assert (route / "async.txt").read_text(encoding="utf-8") == "async"

    def test_home_write_failure_uses_canonical_virtual_path(self, home: Path) -> None:
        target = home / "state" / "invalid-utf8.txt"
        backend = WriteGuardBackend(home, ["state"])

        result = backend.write(str(target), "\ud800")

        assert result.error is not None
        assert result.error.startswith("Error writing file '/state/invalid-utf8.txt': ")
        assert "surrogates not allowed" in result.error
        assert f"'{target}'" not in result.error
        assert type(result.error) is str
        assert not target.exists()  # a failed create must not consume the path

    def test_failed_create_leaves_path_free_for_a_corrected_retry(
        self, home: Path,
    ) -> None:
        """A failed create-only write must not turn into a permanent collision.

        ``_exclusive_write`` opens with ``O_CREAT | O_EXCL``, so the destination
        exists before the content is written. If the write then fails and the
        file is left behind, the corrected retry hits FileExistsError and is
        told to use ``edit_file`` on content that was never written -- a
        transient encoding error becoming permanent.
        """
        target = home / "state" / "retry-after-failure.txt"
        backend = WriteGuardBackend(home, ["state"])

        failed = backend.write(str(target), "\ud800")
        assert failed.error is not None
        assert not target.exists()

        retried = backend.write(str(target), "corrected content")

        assert not getattr(retried, "error", None), retried
        assert target.read_text(encoding="utf-8") == "corrected content"

    @pytest.mark.asyncio
    async def test_routed_sync_and_async_write_failures_name_original_requests(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        route = tmp_path / "route"
        route.mkdir()
        router = FileToolRouter(
            default=WriteGuardBackend(home, ["state"]),
            routes=build_file_tool_routes([(str(route), "rw")]),
        )
        sync_path = str(route / "sync-invalid-utf8.txt")
        async_path = str(route / "async-invalid-utf8.txt")

        sync_result = router.write(sync_path, "\ud800")
        async_result = await router.awrite(async_path, "\ud800")

        for result, request, stripped in (
            (sync_result, sync_path, "/sync-invalid-utf8.txt"),
            (async_result, async_path, "/async-invalid-utf8.txt"),
        ):
            assert result.error is not None
            assert result.error.startswith(f"Error writing file '{request}': ")
            assert "surrogates not allowed" in result.error
            assert f"'{stripped}'" not in result.error
            assert type(result.error) is str
        assert not Path(sync_path).exists()  # failed creates leave no destination
        assert not Path(async_path).exists()

    @pytest.mark.parametrize("depth", [0, 1, 2])
    def test_intermediate_symlink_at_every_depth_is_refused(
        self, tmp_path: Path, depth: int,
    ) -> None:
        root = tmp_path / "root"
        root.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        components = ["one", "two", "three"]
        parent = root
        for component in components[:depth]:
            parent = parent / component
            parent.mkdir()
        decoy = outside / f"decoy-{depth}"
        decoy.mkdir()
        remaining = decoy
        for component in components[depth + 1:]:
            remaining = remaining / component
            remaining.mkdir()
        (parent / components[depth]).symlink_to(decoy, target_is_directory=True)
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)

        result = backend.write("/one/two/three/result.txt", "blocked")

        assert result.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        assert not (remaining / "result.txt").exists()

    @pytest.mark.parametrize("kind", ["file", "directory", "dangling"])
    def test_final_symlink_is_refused_without_changing_target(
        self, tmp_path: Path, kind: str,
    ) -> None:
        root = tmp_path / "root"
        root.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        target = outside / "target"
        if kind == "file":
            target.write_text("original", encoding="utf-8")
        elif kind == "directory":
            target.mkdir()
        link = root / "link"
        link.symlink_to(target, target_is_directory=kind == "directory")
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)

        result = backend.write("/link", "blocked")

        assert result.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        if kind == "file":
            assert target.read_text(encoding="utf-8") == "original"
        elif kind == "directory":
            assert list(target.iterdir()) == []
        else:
            assert not target.exists()

    def test_non_directory_intermediate_component_is_refused(self, tmp_path: Path) -> None:
        root = tmp_path / "root"
        root.mkdir()
        (root / "component").write_text("original", encoding="utf-8")
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)

        result = backend.write("/component/result.txt", "blocked")

        assert result.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        assert (root / "component").read_text(encoding="utf-8") == "original"

    def test_swap_before_component_open_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        root = tmp_path / "root"
        (root / "one").mkdir(parents=True)
        outside = tmp_path / "outside"
        (outside / "two").mkdir(parents=True)
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
        real_open = os.open
        swapped = False

        def swapping_open(path, flags, mode=0o777, *, dir_fd=None):
            nonlocal swapped
            if path == "one" and dir_fd is not None and not swapped:
                swapped = True
                (root / "one").rename(root / "original-one")
                (root / "one").symlink_to(outside, target_is_directory=True)
            return real_open(path, flags, mode, dir_fd=dir_fd)

        monkeypatch.setattr("mimir.readonly_backend.os.open", swapping_open)

        result = backend.write("/one/two/result.txt", "blocked")

        assert result.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        assert not (outside / "two" / "result.txt").exists()

    def test_swap_after_component_open_cannot_redirect_later_operations(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        root = tmp_path / "root"
        (root / "one").mkdir(parents=True)
        outside = tmp_path / "outside"
        outside.mkdir()
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
        real_open = os.open
        swapped = False

        def swapping_open(path, flags, mode=0o777, *, dir_fd=None):
            nonlocal swapped
            descriptor = real_open(path, flags, mode, dir_fd=dir_fd)
            if path == "one" and dir_fd is not None and not swapped:
                swapped = True
                (root / "one").rename(root / "opened-one")
                (root / "one").symlink_to(outside, target_is_directory=True)
            return descriptor

        monkeypatch.setattr("mimir.readonly_backend.os.open", swapping_open)

        result = backend.write("/one/two/result.txt", "created")

        assert result.error is None
        assert (root / "opened-one" / "two" / "result.txt").read_text() == "created"
        assert not (outside / "two").exists()

    def test_descriptor_walk_uses_required_flags_and_modes(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        backend = WriteGuardBackend(home, ["state"])
        real_open = os.open
        real_mkdir = os.mkdir
        open_calls = []
        mkdir_calls = []

        def recording_open(path, flags, mode=0o777, *, dir_fd=None):
            open_calls.append((path, flags, mode, dir_fd))
            return real_open(path, flags, mode, dir_fd=dir_fd)

        def recording_mkdir(path, mode=0o777, *, dir_fd=None):
            mkdir_calls.append((path, mode, dir_fd))
            return real_mkdir(path, mode, dir_fd=dir_fd)

        monkeypatch.setattr("mimir.readonly_backend.os.open", recording_open)
        monkeypatch.setattr("mimir.readonly_backend.os.mkdir", recording_mkdir)

        result = backend.write("/state/alpha/beta/result.txt", "line\n")

        assert result.error is None
        assert open_calls[0][1] == os.O_RDONLY | os.O_DIRECTORY
        intermediate = open_calls[1:-1]
        assert [call[0] for call in intermediate] == ["state", "alpha", "beta"]
        assert all(
            call[1] == os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            for call in intermediate
        )
        final = open_calls[-1]
        assert final[0] == "result.txt"
        assert final[1] == os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        assert final[1] & os.O_TRUNC == 0
        assert final[2] == 0o644
        assert [call[1] for call in mkdir_calls] == [0o777, 0o777, 0o777]

    def test_missing_descriptor_primitives_fail_closed(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(os, "supports_dir_fd", os.supports_dir_fd - {os.open})
        backend = WriteGuardBackend(home, ["state"])

        result = backend.write("/state/result.txt", "blocked")

        assert result.error == (
            "Write failed: descriptor-relative file creation is unsupported on this platform."
        )
        assert not (home / "state" / "result.txt").exists()
        assert backend.drain_denials() == []

    def test_concurrent_creators_have_one_success_and_exact_collisions(
        self, home: Path,
    ) -> None:
        backend = WriteGuardBackend(home, ["state"])
        expected = (
            "File '/state/race.txt' already exists. To add lines or make a partial change, use edit_file anchored on existing text. replace_file discards all content not passed."
        )

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(
                lambda value: backend.write("/state/race.txt", value),
                [f"creator-{index}" for index in range(8)],
            ))

        assert sum(result.error is None for result in results) == 1
        assert [result.error for result in results].count(expected) == 7
        assert (home / "state" / "race.txt").read_text().startswith("creator-")
        assert backend.drain_denials() == []

    @pytest.mark.parametrize(
        ("file_path", "writable_dirs", "expected_op", "expected_reason"),
        [
            ("/logs/blocked.txt", ["state"], "write", "filesystem_target_not_writable"),
            ("/prompts/blocked.txt", ["state"], "write_prompts_readonly", "prompts_readonly"),
            ("/memory/core/blocked.txt", ["memory"], "write_core_memory_readonly", "core_memory_readonly"),
            ("/state/identities.yaml", ["state"], "write_identities_protected", "identities_protected"),
            ("/state/../logs/blocked.txt", ["state"], "write", "filesystem_target_not_writable"),
        ],
    )
    def test_authorization_denial_audit_and_turn_precede_creation(
        self,
        home: Path,
        monkeypatch: pytest.MonkeyPatch,
        file_path: str,
        writable_dirs: list[str],
        expected_op: str,
        expected_reason: str,
    ) -> None:
        from mimir.models import TurnContext

        (home / "memory" / "core").mkdir()
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = WriteGuardBackend(home, writable_dirs)
        token = set_current_turn(TurnContext(
            turn_id="authorization-turn",
            session_id="session",
            trigger="user_message",
            channel_id="discord-channel",
            started_at=0.0,
        ))
        try:
            result = backend.write(file_path, "blocked")
        finally:
            reset_current_turn(token)

        assert result.error
        denial = backend.drain_denials()
        assert [(entry["op"], entry["turn_id"]) for entry in denial] == [
            (expected_op, "authorization-turn"),
        ]
        hard = next(fields for kind, fields in events if kind == "hard_boundary_denied")
        assert hard["reason"] == expected_reason

    def test_empty_rendering_and_read_pagination_contract(self, home: Path) -> None:
        (home / "page.txt").write_text("one\ntwo\nthree\nfour\n", encoding="utf-8")
        middleware = MimirFilesystemMiddleware(backend=WriteGuardBackend(home, ["state"]))
        tools = {tool.name: tool for tool in middleware.tools}
        runtime = SimpleNamespace(tool_call_id="filesystem-rendering")

        ls_result = tools["ls"].func(path="/state", runtime=runtime)
        glob_result = tools["glob"].func(pattern="*.missing", path="/", runtime=runtime)
        read_result = tools["read_file"].func(
            file_path="/page.txt", offset=1, limit=2, runtime=runtime,
        )
        zero_result = tools["read_file"].func(
            file_path="/page.txt", offset=0, limit=0, runtime=runtime,
        )

        assert ls_result.content == "No files found"
        assert glob_result.content == "No files found"
        assert read_result.content == (
            "@@ lines 2-3 of 4 | next offset 3 @@\ntwo\nthree"
        )
        assert "no lines were read because `limit` was 0" in zero_result.content


class TestWriteGuardFileIdentity:
    @pytest.fixture
    def case_insensitive_home(self, home: Path) -> Path:
        probe = home / "case-probe"
        probe.write_text("probe")
        variant = probe.with_name(probe.name.upper())
        if not variant.exists() or not variant.samefile(probe):
            pytest.skip("test filesystem does not alias upper-case file names")
        return home

    @pytest.mark.parametrize("protected", ["state/identities.yaml", "memory/core/persona.md"])
    @pytest.mark.parametrize("operation", ["edit", "write", "upload"])
    @pytest.mark.parametrize("resource_exists", [True, False])
    def test_case_variant_blocked_with_legacy_negative_control(
        self, case_insensitive_home: Path, monkeypatch: pytest.MonkeyPatch,
        protected: str, operation: str, resource_exists: bool,
    ) -> None:
        from mimir._context import _current_turn
        from mimir.models import TurnContext

        home = case_insensitive_home
        target = home / protected
        if resource_exists:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("original")
        identities = protected.startswith("state/")
        variant = "/state/IDENTITIES.yaml" if identities else "/memory/CORE/persona.md"
        if operation == "write" and not identities:
            variant = "/memory/CORE/new/note.md"
        b = WriteGuardBackend(home, ["state", "memory"])
        # Explicitly own the context, including identities' unconditional deny.
        ctx = None if identities else TurnContext(
            turn_id="identity-test", session_id="s", trigger="user_message",
            channel_id="test", started_at=0.0,
        )
        token = _current_turn.set(ctx)
        try:
            assert b._is_write_allowed(variant)

            def attempt():
                if operation == "edit":
                    return b.edit(variant, "original", "changed").error
                if operation == "upload":
                    return b.upload_files([(variant, b"changed")])[0].error
                return b.write(variant, "changed").error

            error = attempt()
            assert error
            if operation != "upload":
                assert ("identities.yaml" if identities else "read-only") in error
            if resource_exists:
                assert target.read_text() == "original"
            else:
                assert not target.exists()
            assert not (home / "memory/core/new/note.md").exists()

            # The pre-fix predicates admit the very same filesystem alias.
            resolved = b._resolve_target(variant)
            assert resolved is not None
            if identities:
                legacy_blocked = resolved == b._identities_path
                monkeypatch.setattr(b, "_is_identities_write_blocked", lambda _: legacy_blocked)
            else:
                legacy_blocked = (
                    resolved == b._memory_core_root
                    or resolved.is_relative_to(b._memory_core_root)
                )
                monkeypatch.setattr(b, "_is_core_memory_write_blocked", lambda _: legacy_blocked)
            assert not legacy_blocked
            # write() is create-only; an existing identities file would be
            # refused downstream even with the vulnerable predicate.
            if (operation != "write" or not identities or not resource_exists) and (
                operation != "edit" or resource_exists
            ):
                assert attempt() is None
        finally:
            _current_turn.reset(token)

    def test_identities_hardlink_and_atomic_replacement(self, home: Path) -> None:
        from mimir._context import _current_turn

        target = home / "state/identities.yaml"
        target.write_text("original")
        b = WriteGuardBackend(home, ["state"], enforce_core_memory_readonly=False)
        alias = home / "state/alias.yaml"
        alias.hardlink_to(target)
        token = _current_turn.set(None)
        try:
            assert "identities.yaml" in b.edit("/state/alias.yaml", "original", "bad").error
            assert target.read_text() == "original"
            replacement = home / "state/replacement.yaml"
            replacement.write_text("replacement")
            replacement.replace(target)
            alias.unlink()
            alias.hardlink_to(target)
            assert "identities.yaml" in b.edit("/state/alias.yaml", "replacement", "bad").error
            assert target.read_text() == "replacement"
            assert b.write("/state/new/sub/note.md", "ok").error is None
            assert b.edit("/state/new/sub/note.md", "ok", "updated").error is None
        finally:
            _current_turn.reset(token)

    @pytest.mark.parametrize("protected", ["state/identities.yaml", "memory/core"])
    def test_missing_leaf_under_identity_aliased_parent(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, protected: str,
    ) -> None:
        from mimir.models import TurnContext

        # Exercise ancestor identity on case-sensitive CI as well. The real
        # filesystem case-alias regression above never uses this mock.
        target = home / protected
        target.parent.mkdir(parents=True, exist_ok=True)
        if protected == "memory/core":
            target.mkdir()
            variant = "/memory/CORE/new/note.md"
            alias, real = home / "memory/CORE", target
        else:
            variant = "/STATE/identities.yaml"
            alias, real = home / "STATE", home / "state"
        original = Path.samefile

        def samefile(path, other):
            if path == alias and other == real:
                return True
            return original(path, other)

        monkeypatch.setattr(Path, "samefile", samefile)
        b = WriteGuardBackend(home, ["state", "memory"])
        token = set_current_turn(TurnContext(
            turn_id="alias-test", session_id="s", trigger="user_message",
            channel_id="test", started_at=0.0,
        ))
        try:
            guard = b._is_identities_write_blocked if protected.startswith("state") else b._is_core_memory_write_blocked
            assert guard(variant)
        finally:
            reset_current_turn(token)

    @pytest.mark.parametrize("protected", ["state/identities.yaml", "memory/core/new.md"])
    @pytest.mark.parametrize("error_at", ["stat", "probe"])
    def test_identity_stat_error_fails_closed(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, protected: str,
        error_at: str,
    ) -> None:
        from mimir.models import TurnContext

        b = WriteGuardBackend(
            home, ["state", "memory"],
            enforce_core_memory_readonly=protected.startswith("memory"),
        )

        original = Path.samefile
        unreadable_target = b._memory_core_root if protected.startswith("memory") else b._identities_path

        def unreadable(path, other):
            if other == unreadable_target:
                raise PermissionError("cannot inspect identity")
            return original(path, other)

        if error_at == "stat":
            monkeypatch.setattr(Path, "samefile", unreadable)
            variant = "/" + protected
        else:
            def probe_unavailable(*args, **kwargs):
                raise PermissionError("cannot probe filesystem names")

            monkeypatch.setattr("mimir.readonly_backend.tempfile.TemporaryDirectory", probe_unavailable)
            variant = "/state/IDENTITIES.yaml" if protected.startswith("state") else "/memory/CORE/new.md"
        token = set_current_turn(TurnContext(
            turn_id="stat-test", session_id="s", trigger="user_message",
            channel_id="test", started_at=0.0,
        ))
        try:
            result = b.write(variant, "bad")
            assert ("identities.yaml" if protected.startswith("state") else "read-only") in result.error
            assert not (home / protected).exists()
        finally:
            reset_current_turn(token)

    @pytest.mark.parametrize("protected", ["state/identities.yaml", "memory/core"])
    def test_absent_resource_name_probe(
        self, home: Path, monkeypatch: pytest.MonkeyPatch, protected: str,
    ) -> None:
        from mimir._context import _current_turn
        from mimir.models import TurnContext

        b = WriteGuardBackend(home, ["state", "memory"])
        original = Path.samefile
        probe_calls = []

        def samefile(path, other):
            if path.parent.name.startswith(".mimir-path-probe-"):
                probe_calls.append((path, other))
                alias = "IDENTITIES.yaml" if protected.startswith("state") else "CORE"
                if path.name == alias and other.name == Path(protected).name:
                    return True
            return original(path, other)

        monkeypatch.setattr(Path, "samefile", samefile)
        ctx = None if protected.startswith("state") else TurnContext(
            turn_id="probe-test", session_id="s", trigger="user_message",
            channel_id="test", started_at=0.0,
        )
        token = _current_turn.set(ctx)
        try:
            variant = "/state/IDENTITIES.yaml" if protected.startswith("state") else "/memory/CORE/new.md"
            result = b.write(variant, "bad")
            assert ("identities.yaml" if protected.startswith("state") else "read-only") in result.error
            assert probe_calls
            assert all(not path.parent.exists() for path, _ in probe_calls)
            assert not (home / protected).exists()
            assert not (home / variant.lstrip("/")).exists()
        finally:
            _current_turn.reset(token)


class TestCoreMemoryReflectionGate:
    """memory/core/ is read-only at runtime (chainlink #342).

    Layered on top of the per-directory writable-roots check: even when
    ``memory`` is in ``writable_dirs`` (the production default), writes
    under ``memory/core/`` are refused during ANY active turn — reflection
    included. Changes go through the core-memory PR proposal flow; only
    no-turn paths (the scaffold seed, ``mimir setup``, tests) may write.
    """

    @pytest.fixture
    def home_with_memory(self, tmp_path: Path) -> Path:
        (tmp_path / "state").mkdir()
        (tmp_path / "memory").mkdir()
        (tmp_path / "memory" / "core").mkdir()
        (tmp_path / "logs").mkdir()
        return tmp_path

    @staticmethod
    def _make_turn_ctx(trigger: str, channel_id: str, turn_id: str = "t-test"):
        """Build a minimal TurnContext for the gate check."""
        from mimir.models import TurnContext
        return TurnContext(
            turn_id=turn_id,
            session_id="s-test",
            trigger=trigger,
            channel_id=channel_id,
            started_at=0.0,
        )

    @staticmethod
    def _set_turn(ctx):
        from mimir._context import set_current_turn
        return set_current_turn(ctx)

    @staticmethod
    def _clear_turn(token):
        from mimir._context import reset_current_turn
        reset_current_turn(token)

    def test_blocks_core_memory_write_in_user_message_turn(
        self, home_with_memory: Path
    ) -> None:
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            r = b.write(file_path="/memory/core/00-persona.md", content="bad")
            assert "read-only" in (getattr(r, "error", "") or "")
        finally:
            self._clear_turn(tok)

    def test_allows_proposal_worktree_under_scratch(
        self, home_with_memory: Path
    ) -> None:
        """Change proposals (chainlink #339/#344) edit a worktree under
        scratch/. That path is NOT under home/memory/core, so the
        read-only gate must allow it even on a normal turn where a live
        memory/core/ write is refused — this is what lets the agent edit a
        proposal natively while live core stays protected."""
        wt_core = (
            home_with_memory
            / "scratch" / "proposals" / "proposal_x" / "memory" / "core"
        )
        wt_core.mkdir(parents=True)
        b = WriteGuardBackend(
            root_dir=home_with_memory, writable_dirs=["memory", "scratch"]
        )
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-1")
        tok = self._set_turn(ctx)
        try:
            blocked = b.write(file_path="/memory/core/00-persona.md", content="bad")
            assert "read-only" in (getattr(blocked, "error", "") or "")
            ok = b.write(
                file_path="/scratch/proposals/proposal_x/memory/core/00-persona.md",
                content="proposed",
            )
            assert not (getattr(ok, "error", "") or "")
            assert (wt_core / "00-persona.md").read_text() == "proposed"
        finally:
            self._clear_turn(tok)

    def test_blocks_prompts_write_and_points_at_proposal(
        self, home_with_memory: Path
    ) -> None:
        """prompts/ isn't a writable dir, so live writes are blocked — and the
        deny message points at the change-proposal flow (chainlink #344), not a
        generic 'not writable'. No active turn needed: this is the writable-root
        check, not the memory/core turn-gate."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory", "state"])
        r = b.write(file_path="/prompts/reflect.md", content="x")
        err = getattr(r, "error", "") or ""
        assert "open_proposal" in err and "prompts/" in err
        e = b.edit(file_path="/prompts/reflect.md", old_string="a", new_string="b")
        assert "open_proposal" in (getattr(e, "error", "") or "")

    def test_blocks_core_memory_write_in_heartbeat_turn(
        self, home_with_memory: Path
    ) -> None:
        """Heartbeat is scheduled_tick BUT on scheduler:heartbeat, not
        scheduler:reflect — must not slip through."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(
            trigger="scheduled_tick", channel_id="scheduler:heartbeat"
        )
        tok = self._set_turn(ctx)
        try:
            r = b.write(file_path="/memory/core/40-learned-behaviors.md",
                        content="bad")
            assert "read-only" in (getattr(r, "error", "") or "")
        finally:
            self._clear_turn(tok)

    def test_blocks_untrusted_poller_write_to_core_memory(
        self, home_with_memory: Path
    ) -> None:
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="poller", channel_id="poller:external-feed")
        tok = self._set_turn(ctx)
        try:
            result = b.write(
                file_path="/memory/core/00-persona.md",
                content="untrusted instruction",
            )
            assert "read-only" in (getattr(result, "error", "") or "")
        finally:
            self._clear_turn(tok)

    @pytest.mark.parametrize(
        ("trigger", "channel_id"),
        [
            ("scheduled_tick", "scheduler:reflect"),
            ("saga_session_end", "discord-a"),
        ],
    )
    def test_blocks_core_memory_write_in_reflection_turn(
        self, home_with_memory: Path, trigger: str, channel_id: str,
    ) -> None:
        """Reflection and session synthesis may read core, but never write it."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger=trigger, channel_id=channel_id)
        tok = self._set_turn(ctx)
        try:
            r = b.write(file_path="/memory/core/40-learned-behaviors.md",
                        content="nope")
            assert "read-only" in (getattr(r, "error", "") or "")
        finally:
            self._clear_turn(tok)

    def test_allows_core_memory_write_when_no_turn_active(
        self, home_with_memory: Path
    ) -> None:
        """Backend tests, ``mimir setup``, and non-turn cron callables
        write outside any TurnContext. The gate must not block them."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        # No turn set — _current_turn is None.
        r = b.write(file_path="/memory/core/00-persona.md", content="ok")
        assert getattr(r, "error", None) is None

    def test_allows_core_memory_write_when_gate_disabled(
        self, home_with_memory: Path
    ) -> None:
        """Bench / dev mode: pass ``enforce_core_memory_readonly=False`` to opt
        out of the gate. Other write protections (writable roots) still apply."""
        b = WriteGuardBackend(
            root_dir=home_with_memory,
            writable_dirs=["memory"],
            enforce_core_memory_readonly=False,
        )
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            r = b.write(file_path="/memory/core/00-persona.md", content="ok")
            assert getattr(r, "error", None) is None
        finally:
            self._clear_turn(tok)

    def test_edit_to_core_memory_gated_same_as_write(
        self, home_with_memory: Path
    ) -> None:
        # Seed a file inside core so Edit has something to operate on.
        (home_with_memory / "memory" / "core" / "00-persona.md").write_text(
            "original\n"
        )
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            r = b.edit(
                file_path="/memory/core/00-persona.md",
                old_string="original",
                new_string="bad",
            )
            assert "read-only" in (getattr(r, "error", "") or "")
        finally:
            self._clear_turn(tok)

    def test_writes_to_memory_outside_core_unaffected(
        self, home_with_memory: Path
    ) -> None:
        """memory/learnings-pending.md is under memory/, NOT memory/core/.
        The gate must not over-reach to sibling subtrees."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            r = b.write(
                file_path="/memory/learnings-pending.md", content="entry"
            )
            assert getattr(r, "error", None) is None
        finally:
            self._clear_turn(tok)

    def test_traversal_into_core_via_relative_path_blocked(
        self, home_with_memory: Path
    ) -> None:
        """An agent that smuggles ``../core/foo.md`` from inside memory/
        must NOT slip past the gate. ``_resolve_target`` rejects any
        path whose ``.parts`` contains ``..`` (lexical traversal guard
        in the existing writable-roots check), so this case is blocked
        at the writable-roots layer before the core-memory gate runs.
        Either block reason is acceptable — the assertion is just
        \"this write must NOT succeed.\""""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            r = b.write(
                file_path="/memory/sub/../core/00-persona.md",
                content="bad",
            )
            err = getattr(r, "error", "") or ""
            assert err  # must be blocked
            assert ("read-only" in err) or ("Write blocked" in err)
        finally:
            self._clear_turn(tok)

    def test_denial_recorded_for_core_memory_block(
        self, home_with_memory: Path
    ) -> None:
        """The blocked write must appear in ``drain_denials()`` with a
        distinct ``op`` so the turn viewer can show what was attempted."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            b.write(file_path="/memory/core/00-persona.md", content="bad")
        finally:
            self._clear_turn(tok)
        denials = b.drain_denials()
        assert len(denials) == 1
        assert denials[0]["op"] == "write_core_memory_readonly"
        assert "memory/core" in denials[0]["file_path"]

    def test_upload_to_core_memory_blocks_batch(
        self, home_with_memory: Path
    ) -> None:
        """Upload batches are atomic: if any path is core-memory-blocked,
        the whole batch fails."""
        b = WriteGuardBackend(root_dir=home_with_memory, writable_dirs=["memory"])
        ctx = self._make_turn_ctx(trigger="user_message", channel_id="discord-123")
        tok = self._set_turn(ctx)
        try:
            results = b.upload_files([
                ("/memory/learnings-pending.md", b"entry"),
                ("/memory/core/40-learned-behaviors.md", b"bad"),
            ])
        finally:
            self._clear_turn(tok)
        # Both entries fail because the batch is atomic.
        assert all(getattr(r, "error", None) == "permission_denied"
                   for r in results)
        # And the denial trail records the core-memory-specific op.
        denials = b.drain_denials()
        ops = [d["op"] for d in denials]
        assert "upload_core_memory_readonly" in ops


class TestReadOnlyFilesystemBackend:
    def test_blocks_all_writes(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        b = ReadOnlyFilesystemBackend(root_dir=home)
        r = b.write(file_path="/state/anywhere.txt", content="no")
        assert "read-only" in (getattr(r, "error", "") or "")
        hard = next(fields for kind, fields in events if kind == "hard_boundary_denied")
        assert hard["tool"] == "write_file"
        assert hard["boundary"] == "readonly_filesystem"
        assert hard["reason"] == "write_readonly"
        assert hard["target"] == str(home / "state" / "anywhere.txt")

    def test_blocks_all_edits(self, home: Path) -> None:
        b = ReadOnlyFilesystemBackend(root_dir=home)
        r = b.edit(file_path="/logs/existing.txt", old_string="preexisting", new_string="x")
        assert "read-only" in (getattr(r, "error", "") or "")

    def test_blocks_uploads(self, home: Path) -> None:
        b = ReadOnlyFilesystemBackend(root_dir=home)
        results = b.upload_files([("/state/x.txt", b"a")])
        assert getattr(results[0], "error", None) == "permission_denied"

    def test_reads_still_work(self, home: Path) -> None:
        b = ReadOnlyFilesystemBackend(root_dir=home)
        result = b.read(file_path="/logs/existing.txt")
        text = getattr(result, "content", None) or str(result)
        assert "preexisting" in text


# ── configurable file-tool roots (#650) ──────────────────────────────────────


def _split_home(tmp_path: Path) -> Path:
    """A home that is a *subdir* of tmp_path, leaving room for sibling roots
    that are genuinely OUTSIDE the home."""
    h = tmp_path / "home"
    (h / "state").mkdir(parents=True)
    (h / "logs").mkdir()
    return h


class TestOutsideRootGuard:
    """``guard_outside_root`` turns the silent false-not-found (chainlink #650)
    into an actionable error, without disturbing home reads."""

    def test_guard_off_gives_no_actionable_message(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        outside = tmp_path / "outside.txt"
        outside.write_text("z\n")
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"])  # guard off
        r = b.read(file_path=str(outside))
        assert "outside the file-tool root" not in (getattr(r, "error", "") or "")

    def test_guard_on_clear_error_on_existing_outside_file(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        outside = tmp_path / "outside.txt"
        outside.write_text("z\n")
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        r = b.read(file_path=str(outside))
        assert "path is not under any configured file-tool root" in (r.error or "")
        assert str(outside) not in r.error

    def test_guard_on_ls_outside_clear_error(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        other = tmp_path / "other"
        other.mkdir()
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        r = b.ls(path=str(other))
        assert "path is not under any configured file-tool root" in (r.error or "")

    def test_guard_on_ls_root_lists_home_entries(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        r = b.ls(path="/")
        names = {Path(e["path"].rstrip("/")).name for e in (r.entries or [])}
        assert r.error is None
        assert {"state", "logs"} <= names

    def test_guard_on_allows_virtual_path_that_collides_with_real_root_dir(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        (home / "var").mkdir()
        (home / "var" / "home-file.txt").write_text("home var\n")
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        r = b.ls(path="/var")
        names = {Path(e["path"].rstrip("/")).name for e in (r.entries or [])}
        assert r.error is None
        assert "home-file.txt" in names

    def test_guard_on_allows_home_reads(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        (home / "state" / "s.txt").write_text("hi\n")
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        # both the virtual form and the container-absolute home path resolve
        assert b.read(file_path="/state/s.txt").file_data["content"] == "hi\n"
        assert b.read(file_path=str(home / "state" / "s.txt")).file_data["content"] == "hi\n"

    def test_guard_fires_for_missing_absolute_paths(self, tmp_path: Path) -> None:
        home = _split_home(tmp_path)
        b = WriteGuardBackend(root_dir=home, writable_dirs=["state"], guard_outside_root=True)
        r = b.read(file_path=str(tmp_path / "ghost.txt"))  # outside but does NOT exist
        assert "outside_file_tool_roots" in (r.error or "")

    @pytest.mark.parametrize("spelling", ["relative", "physical", "virtual"])
    def test_guard_preserves_home_policy(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, spelling: str,
    ) -> None:
        home = _split_home(tmp_path)
        monkeypatch.setenv("MIMIR_HOME", str(home))
        (home / "state" / "s.txt").write_text("safe\n")
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        backend = WriteGuardBackend(
            root_dir=home, writable_dirs=["state"], guard_outside_root=True,
        )
        prefix = {"relative": "", "physical": f"{home}/", "virtual": "/"}[spelling]
        token = set_current_turn(SimpleNamespace(turn_id="home-policy", auth_context=auth))
        try:
            assert backend.read(prefix + "state/s.txt").error is None
            assert "outside_file_tool_roots" not in (backend.read(prefix + "state/missing.txt").error or "")
            assert backend.read(prefix + "logs/missing.txt").error == (
                "Read denied: mimir_home_read_boundary. Use an allowed state path instead."
            )
        finally:
            reset_current_turn(token)

    def test_outside_audit_redacts_both_paths(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from mimir.redaction import redact_payload

        home = _split_home(tmp_path)
        target = str(tmp_path / ("sk-" + "a" * 48) / "missing.txt")
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = WriteGuardBackend(
            root_dir=home, writable_dirs=["state"], guard_outside_root=True,
        )
        result = backend.read(target)
        hard = [fields for kind, fields in events if kind == "hard_boundary_denied"][0]
        assert redact_payload(target) != target
        assert hard["target"] == redact_payload(target)
        assert hard["remapped_candidate"] == redact_payload(str(home / target.lstrip("/")))
        assert target not in result.error


class TestBuildFileToolRoutes:
    def test_edit_file_runtime_context_serializes_without_warning(self, tmp_path: Path) -> None:
        """ToolNode injects the runtime into args before LangChain parses them."""
        (tmp_path / "state").mkdir()
        (tmp_path / "state" / "note.txt").write_text("old\n", encoding="utf-8")
        auth = AuthContext(
            principal="user:test", canonical_principal="test", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="channel",
            interactivity=None, enforcement_enabled=False,
        )
        runtime = ToolRuntime(
            state={}, context=auth, config={}, stream_writer=lambda _: None,
            tool_call_id="edit-auth-context", store=None,
        )
        middleware = MimirFilesystemMiddleware(
            backend=WriteGuardBackend(tmp_path, ["state"]),
        )
        edit = next(tool for tool in middleware.tools if tool.name == "edit_file")

        with warnings.catch_warnings():
            warnings.filterwarnings("error", message="Pydantic serializer warnings.*")
            result = edit.invoke({
                "file_path": "/state/note.txt", "old_string": "old",
                "new_string": "new", "runtime": runtime,
            })

        assert result.status == "success"
        assert (tmp_path / "state" / "note.txt").read_text(encoding="utf-8") == "new\n"

    def test_route_shapes_and_keys(self, tmp_path: Path) -> None:
        rw = tmp_path / "rw"
        rw.mkdir()
        ro = tmp_path / "ro"
        ro.mkdir()
        routes = build_file_tool_routes([(str(rw), "rw"), (str(ro), "ro")])
        assert set(routes) == {str(rw) + "/", str(ro) + "/"}
        assert isinstance(routes[str(rw) + "/"], _RootAwareFilesystemBackend)
        assert isinstance(routes[str(ro) + "/"], ReadOnlyFilesystemBackend)
        assert routes[str(rw) + "/"].virtual_mode is True
        assert routes[str(ro) + "/"]._fs.virtual_mode is True

    def test_grep_skips_vendor_and_vcs_subtrees(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "src").mkdir()
        (repo / "src" / "app.py").write_text("needle\n")
        (repo / "node_modules").mkdir()
        (repo / "node_modules" / "dep.py").write_text("needle\n")
        (repo / ".git").mkdir()
        (repo / ".git" / "packed-refs").write_text("needle\n")
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        result = backend.grep("needle", path="/")
        paths = {m["path"] for m in (result.matches or [])}

        assert "/src/app.py" in paths
        assert "/node_modules/dep.py" not in paths
        assert "/.git/packed-refs" not in paths

    def test_grep_caps_matches_without_result_error(self, tmp_path: Path, caplog) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "a.txt").write_text("needle\n")
        (repo / "b.txt").write_text("needle\n")
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            max_grep_matches=1,
        )

        result = backend.grep("needle", path="/")

        assert len(result.matches or []) == 1
        assert result.error is None
        assert "Grep truncated" in caplog.text

    def test_grep_returns_bounded_overlapping_context_once(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "sample.txt").write_text(
            "one\nneedle first\nbetween\nneedle second\nfive\n",
            encoding="utf-8",
        )
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        result = backend.grep(
            "needle", path="/sample.txt", before_context=1, after_context=1,
        )

        assert result.error is None
        assert [(m["line"], m["text"]) for m in result.matches or []] == [
            (1, "one"),
            (2, "needle first"),
            (3, "between"),
            (4, "needle second"),
            (5, "five"),
        ]

    @pytest.mark.parametrize("value", [-1, MAX_GREP_CONTEXT_LINES + 1, True])
    def test_grep_rejects_context_outside_explicit_cap(
        self, tmp_path: Path, value: object,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "sample.txt").write_text("needle\n", encoding="utf-8")
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        result = backend.grep("needle", path="/", after_context=value)  # type: ignore[arg-type]

        assert result.matches == []
        assert f"between 0 and {MAX_GREP_CONTEXT_LINES}" in (result.error or "")

    def test_grep_tool_schema_exposes_capped_context(self, tmp_path: Path) -> None:
        (tmp_path / "sample.txt").write_text(
            "before\nneedle\nafter\n", encoding="utf-8",
        )
        backend = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"])
        middleware = MimirFilesystemMiddleware(backend=backend)
        grep_tool = next(tool for tool in middleware.tools if tool.name == "grep")

        assert grep_tool.args["before_context"]["maximum"] == MAX_GREP_CONTEXT_LINES
        assert grep_tool.args["after_context"]["maximum"] == MAX_GREP_CONTEXT_LINES
        result = grep_tool.func(
            pattern="needle",
            runtime=SimpleNamespace(tool_call_id="grep-context"),
            path="/sample.txt",
            output_mode="content",
            before_context=1,
            after_context=1,
        )
        assert "1: before" in result.content
        assert "2: needle" in result.content
        assert "3: after" in result.content

    def test_grep_tool_declares_every_injected_arg_the_stock_tool_declares(
        self, tmp_path: Path,
    ) -> None:
        """Our wrapper must not lose an injected argument the stock tool has.

        LangChain decides this in ``StructuredTool._injected_args_keys``, which
        reads the raw ``inspect.signature`` annotation without resolving it
        through ``get_type_hints``. Because ``mimir.readonly_backend`` uses
        ``from __future__ import annotations`` while deepagents' filesystem
        module does not, our ``runtime`` annotation is a plain string and was
        not recognised as injected -- which silently dropped it during input
        validation. Compare against the stock tool rather than hard-coding
        ``{"runtime"}`` so a new injected parameter upstream also trips this.
        """
        backend = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"])
        stock_tool = FilesystemMiddleware(backend=backend)._create_grep_tool()
        our_tool = MimirFilesystemMiddleware(backend=backend)._create_grep_tool()

        assert stock_tool._injected_args_keys, "stock tool declares no injected args"
        missing = stock_tool._injected_args_keys - our_tool._injected_args_keys
        assert not missing, f"wrapper dropped injected args: {sorted(missing)}"

    def test_grep_tool_keeps_injected_runtime_through_input_validation(
        self, tmp_path: Path,
    ) -> None:
        """Invoke the way LangGraph does, so validation is exercised.

        ``ToolNode`` puts the resolved runtime into the tool-call arguments and
        then invokes the tool, so the value has to survive
        ``BaseTool._parse_input``. Calling ``grep_tool.func`` directly (as the
        schema test above does) hands ``runtime`` over by hand and therefore
        cannot see it being discarded.
        """
        (tmp_path / "sample.txt").write_text("before\nneedle\nafter\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"])
        middleware = MimirFilesystemMiddleware(backend=backend)
        grep_tool = next(tool for tool in middleware.tools if tool.name == "grep")

        result = grep_tool.invoke({
            "pattern": "needle",
            "path": "/sample.txt",
            "output_mode": "content",
            "before_context": 1,
            "after_context": 1,
            # Mirrors ToolNode._inject_tool_args putting the runtime in the args.
            "runtime": SimpleNamespace(tool_call_id="grep-injected"),
        })

        assert "2: needle" in result.content
        assert result.status == "success"

    def test_glob_skips_worktrees_and_caps_matches_without_result_error(
        self, tmp_path: Path, caplog,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "src").mkdir()
        (repo / "src" / "a.py").write_text("x\n")
        (repo / "src" / "b.py").write_text("x\n")
        (repo / ".worktrees").mkdir()
        (repo / ".worktrees" / "ignored.py").write_text("x\n")
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            max_glob_matches=1,
        )

        result = backend.glob("**/*.py", path="/")
        paths = [m["path"] for m in (result.matches or [])]

        assert paths == ["/src/a.py"]
        assert result.error is None
        assert "Glob truncated" in caplog.text

    def test_glob_skips_dangling_and_looping_symlinks(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        (tmp_path / "dangling.txt").symlink_to("missing.txt")
        (tmp_path / "loop.txt").symlink_to("loop.txt")
        (tmp_path / "ordinary.txt").write_text("ordinary\n", encoding="utf-8")
        monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

        result = backend.glob("*.txt", path="/")

        assert result.error is None
        assert [match["path"] for match in result.matches] == ["/ordinary.txt"]

    def test_virtual_glob_omits_outside_symlink_and_its_metadata(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        root = tmp_path / "root"
        root.mkdir()
        ordinary = root / "ordinary.txt"
        ordinary.write_text("ordinary\n", encoding="utf-8")
        outside = tmp_path / "outside.txt"
        outside.write_text("outside content\n", encoding="utf-8")
        os.utime(outside, (1_000_000_000, 1_000_000_000))
        (root / "outside-link.txt").symlink_to(outside)
        monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: False)
        backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)

        result = backend.glob("*.txt", path="/")

        assert result.error is None
        metadata = ordinary.stat()
        assert result.matches == [{
            "path": "/ordinary.txt",
            "is_dir": False,
            "size": metadata.st_size,
            "modified_at": datetime.fromtimestamp(metadata.st_mtime).isoformat(),
        }]

    def test_glob_tool_omitted_path_searches_root_without_exception(
        self, tmp_path: Path,
    ) -> None:
        """DeepAgents forwards an omitted optional glob path as ``None``."""
        (tmp_path / "match.py").write_text("x\n", encoding="utf-8")
        backend = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"])
        middleware = MimirFilesystemMiddleware(backend=backend)
        glob_tool = next(tool for tool in middleware.tools if tool.name == "glob")

        result = glob_tool.func(
            pattern="*.py",
            runtime=SimpleNamespace(tool_call_id="glob-default-root"),
        )

        assert result.status == "success"
        assert result.content == "['/match.py']"

    def test_glob_omitted_path_anchors_literal_prefix(self, tmp_path: Path, monkeypatch) -> None:
        (tmp_path / "state").mkdir()
        (tmp_path / "state" / "match.md").write_text("yes")
        (tmp_path / "other").mkdir()
        (tmp_path / "other" / "match.md").write_text("no")
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
        visited = []
        walk = backend._walk_files

        def observe(root, **kwargs):
            visited.append(root)
            return walk(root, **kwargs)

        monkeypatch.setattr(backend, "_walk_files", observe)
        result = backend.glob("state/*.md")
        assert result.error is None
        assert [match["path"] for match in result.matches] == ["/state/match.md"]
        assert visited == [tmp_path / "state"]

    @pytest.mark.parametrize(
        ("kwargs", "argument", "retry_text"),
        [
            ({"pattern": None}, "pattern", "glob pattern"),
            ({"pattern": "*.py", "path": 42}, "path", "omit 'path'"),
        ],
    )
    def test_glob_invalid_arguments_return_actionable_errors(
        self,
        tmp_path: Path,
        kwargs: dict[str, object],
        argument: str,
        retry_text: str,
    ) -> None:
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

        result = backend.glob(**kwargs)  # type: ignore[arg-type]

        assert result.matches == []
        assert f"argument '{argument}'" in (result.error or "")
        assert retry_text in (result.error or "")

    def test_glob_scan_cap_counts_only_matching_names(self, tmp_path: Path, caplog) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        for name in ("a.txt", "b.txt", "c.py", "d.py", "e.py", "f.txt"):
            (repo / name).write_text("x\n")
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            max_scan_files=2,
        )

        result = backend.glob("**/*.py", path="/")

        assert [entry["path"] for entry in result.matches] == ["/c.py", "/d.py"]
        assert result.error is None and result.truncated is True
        assert "scanned more than 2 files" in caplog.text

    def test_withheld_nonmatching_file_takes_no_slot_in_the_glob_scan_cap(self, tmp_path, monkeypatch) -> None:
        state = tmp_path / "state"
        state.mkdir()
        for name in ("one.txt", "two.txt"):
            (state / name).touch()
        monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True, max_scan_files=2)

        def matches():
            token = set_current_turn(SimpleNamespace(turn_id="glob-scan-cap", auth_context=auth))
            try:
                result = backend.glob("*.txt", path="/")
            finally:
                reset_current_turn(token)
            return [entry["path"] for entry in result.matches], result.truncated, result.error

        before = matches()
        assert before == (["/state/one.txt", "/state/two.txt"], False, None)
        (tmp_path / "withheld.bin").touch()
        assert matches() == before

    def test_bounded_glob_truncation_is_deterministic(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo = tmp_path / "repo"
        (repo / "src").mkdir(parents=True)
        for name in ("b.py", "a.py"):
            (repo / "src" / name).write_text("x\n")
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            max_glob_matches=1,
        )
        original_scandir = os.scandir

        def reverse_scandir(path):
            entries = list(original_scandir(path))
            entries.reverse()
            return _ScandirEntries(entries)

        monkeypatch.setattr(os, "scandir", reverse_scandir)

        result = backend.glob("**/*.py", path="/")

        assert [match["path"] for match in result.matches or []] == ["/src/a.py"]

    def test_default_glob_timeout_tracks_half_the_upstream_budget(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "a.py").write_text("x\n")
        deadlines = []
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)
        original_walk = backend._walk_files

        def record_deadline(root, **kwargs):
            deadlines.append(kwargs["deadline"])
            return original_walk(root, **kwargs)

        monkeypatch.setattr(backend, "_walk_files", record_deadline)
        monkeypatch.setattr("mimir.readonly_backend.deepagents_filesystem.GLOB_TIMEOUT", 8.0)
        monkeypatch.setattr("mimir.readonly_backend.time.monotonic", lambda: 100.0)

        result = backend.glob("**/*.py", path="/")

        assert result.error is None
        assert deadlines == [104.0]

    def test_glob_records_completed_search(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo = tmp_path / "repo"
        (repo / "src" / "pkg").mkdir(parents=True)
        (repo / "src" / "pkg" / "app.py").write_text("x\n")
        (repo / "docs" / "large").mkdir(parents=True)
        for index in range(20):
            (repo / "docs" / "large" / f"ignored-{index}.py").write_text("x\n")
        events = []
        monkeypatch.setattr(
            "mimir.event_logger.log_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        result = backend.glob("src/**/*.py", path="/")

        assert [match["path"] for match in result.matches or []] == ["/src/pkg/app.py"]
        assert result.truncated is False
        assert events == [(
            "filesystem_glob_search",
            {
                "pattern": "src/**/*.py",
                "root": str(repo),
                "visited_entries": 25,
                "elapsed_seconds": events[0][1]["elapsed_seconds"],
                "truncated": False,
                "reason": None,
            },
        )]

    def test_glob_prunes_directory_only_pattern_without_hiding_file_matches(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo = tmp_path / "repo"
        (repo / "one" / "nested").mkdir(parents=True)
        (repo / "one" / "nested" / "file.txt").write_text("x\n")
        (repo / "two" / "nested").mkdir(parents=True)
        (repo / "two" / "nested" / "file.txt").write_text("x\n")
        events = []
        monkeypatch.setattr(
            "mimir.event_logger.log_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        result = backend.glob("nested/", path="/")

        assert result.matches == []
        assert result.truncated is False
        assert events[0][1]["visited_entries"] == 2

    def test_large_glob_returns_time_truncation_before_external_deadline(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "first.txt").touch()
        (repo / "second.txt").touch()
        events = []
        monkeypatch.setattr(
            "mimir.event_logger.log_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        clock = iter((100.0, 100.002))
        monkeypatch.setattr(
            "mimir.readonly_backend.time.monotonic",
            lambda: next(clock, 100.002),
        )
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            glob_timeout_seconds=0.001,
            max_scan_files=100_000,
        )

        result = backend.glob("**/*.py", path="/")

        assert result.error == (
            "glob timed out after 0.001s; results are incomplete; narrow the path or pattern"
        )
        assert result.truncated is True
        assert str(repo) in caplog.text
        assert "was cut short" in caplog.text
        kind, fields = events[-1]
        assert kind == "filesystem_glob_search"
        assert fields["pattern"] == "**/*.py"
        assert fields["root"] == str(repo)
        assert fields["visited_entries"] == 1
        assert fields["truncated"] is True
        assert fields["reason"] == "ran longer than 0.001s"

    def test_glob_timeout_tool_result_is_not_a_false_negative(self, tmp_path: Path) -> None:
        (tmp_path / "file.txt").touch()
        (tmp_path / "second.txt").touch()
        backend = _RootAwareFilesystemBackend(
            root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=0,
        )
        assert "glob timed out" in backend.glob("**/*.missing").error
        middleware = MimirFilesystemMiddleware(backend=backend)
        glob_tool = next(tool for tool in middleware.tools if tool.name == "glob")
        result = glob_tool.func(
            pattern="**/*.missing", runtime=SimpleNamespace(tool_call_id="timeout"),
        )
        assert "glob timed out after 0s; results are incomplete" in result.content
        assert "No files found" not in result.content

    def test_glob_time_truncation_always_reports_forward_progress(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A time-truncated walk must have visited at least one entry.

        The deadline used to be checked before the first visit, so a budget
        that expired before the walk began reported ``truncated`` with
        ``visited_entries=0`` — a result that says nothing about how far the
        scan reached, and a bound that raced process scheduling instead of the
        size of the tree. ``test_large_glob_returns_time_truncation_before_
        external_deadline`` failed roughly 1 run in 6 under CPU contention for
        exactly this reason, and consumed a worklink build attempt.

        The budget here is already spent on entry, which is the worst case and
        needs no timing to reproduce.
        """
        repo = tmp_path / "repo"
        repo.mkdir()
        for directory_index in range(4):
            directory = repo / f"directory-{directory_index}"
            directory.mkdir()
            for file_index in range(50):
                (directory / f"file-{file_index:03d}.txt").touch()
        events = []
        monkeypatch.setattr(
            "mimir.event_logger.log_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            glob_timeout_seconds=0.0,
            max_scan_files=100_000,
        )

        result = backend.glob("**/*.py", path="/")

        assert "glob timed out after 0s; results are incomplete" in result.error
        assert result.truncated is True
        kind, fields = events[-1]
        assert kind == "filesystem_glob_search"
        assert fields["truncated"] is True
        assert fields["visited_entries"] >= 1, (
            "a truncated walk reported visiting nothing; the deadline fired "
            "before any forward progress"
        )

    def test_glob_checks_time_before_the_first_file_in_a_scanned_folder(
        self, tmp_path, monkeypatch,
    ) -> None:
        (tmp_path / "file.txt").touch()
        backend = _RootAwareFilesystemBackend(
            root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=1,
        )
        now = 100.0
        original = backend._is_excluded

        def scan_entry(*args, **kwargs):
            nonlocal now
            excluded = original(*args, **kwargs)
            now += 1
            return excluded

        verify = Mock(wraps=backend._glob_file_info)
        monkeypatch.setattr(backend, "_glob_file_info", verify)
        monkeypatch.setattr(backend, "_is_excluded", scan_entry)
        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))

        result = backend.glob("*.txt", path="/")

        verify.assert_not_called()
        assert "glob timed out after 1s; results are incomplete" in result.error
        assert result.matches == []

    def test_large_folder_glob_keeps_matches_when_the_walk_runs_out_of_time(
        self, tmp_path, monkeypatch, traversal_clock,
    ) -> None:
        names = [f"note-{index:03d}.txt" for index in range(500)]
        for name in reversed(names):
            (tmp_path / name).touch()
        backend = _RootAwareFilesystemBackend(
            root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=5,
            traversal_excludes=(names[2],),
        )
        original = backend._is_excluded

        def check_policy(*args, **kwargs):
            traversal_clock.now += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(backend, "_is_excluded", check_policy)
        tool = MimirFilesystemMiddleware(backend=backend)._create_glob_tool()
        message = tool.func(pattern="*.txt", path="/", runtime=SimpleNamespace(tool_call_id="large-folder"))

        assert message.status == "success"
        assert "glob timed out after 5s; results are incomplete" in message.content
        assert message.content.index(f"/{names[0]}") < message.content.index(f"/{names[1]}")
        # The excluded third file spent the remaining budget in the walk.
        assert not any(name in message.content for name in names[2:])

    def test_glob_stops_checking_subfolders_when_time_runs_out(
        self, tmp_path, monkeypatch, traversal_clock,
    ) -> None:
        for index in range(20):
            (tmp_path / f"folder-{index:02d}").mkdir()
        backend = _RootAwareFilesystemBackend(
            root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=5,
        )
        original = backend._is_excluded
        checked = []

        def check_policy(path, **kwargs):
            traversal_clock.now += 1
            checked.append(path.name)
            return original(path, **kwargs)

        monkeypatch.setattr(backend, "_is_excluded", check_policy)

        result = backend.glob("*.txt", path="/")

        assert "glob timed out after 5s; results are incomplete" in result.error
        assert checked == [f"folder-{index:02d}" for index in range(5)]

    def test_empty_glob_pattern_finds_nothing_in_a_folder_without_files(self, tmp_path) -> None:
        (tmp_path / "folder").mkdir()
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

        result = backend.glob("", path="/")

        assert result.error is None
        assert result.matches == []

    def test_glob_checks_nonmatching_entry_when_its_type_probe_fails(
        self, tmp_path, monkeypatch, traversal_clock,
    ) -> None:
        name = "unknown.bin"
        candidate = tmp_path / name
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
        check_policy = Mock(wraps=backend._is_excluded)
        monkeypatch.setattr(backend, "_is_excluded", check_policy)

        def classify_without_following(*, follow_symlinks):
            assert not follow_symlinks
            check_policy.assert_called_once()
            return False

        entry = SimpleNamespace(
            name=name, path=str(candidate),
            is_symlink=Mock(side_effect=PermissionError("could not determine whether this is a link")),
            is_dir=classify_without_following,
        )
        scandir = os.scandir
        monkeypatch.setattr(
            os, "scandir", lambda path: _ScandirEntries([entry]) if path == tmp_path else scandir(path),
        )

        result = backend.glob("*.txt", path="/")

        assert result.error is None
        assert result.matches == []
        check_policy.assert_called_once()
        assert check_policy.call_args.args == (candidate,)

    def test_glob_counts_a_withheld_folder_whose_type_probe_fails(self, tmp_path, monkeypatch) -> None:
        folder = tmp_path / "unknown"
        entry = SimpleNamespace(
            name=folder.name, path=str(folder),
            is_symlink=Mock(side_effect=PermissionError("could not determine whether this is a link")),
            is_dir=lambda **_: True,
        )
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

        def withhold(path, *, on_withheld=None, **_):
            if on_withheld is not None:
                on_withheld("mimir_home_read_boundary")
            return True

        withheld = []
        monkeypatch.setattr(backend, "_is_excluded", withhold)
        monkeypatch.setattr(os, "scandir", lambda _: _ScandirEntries([entry]))
        assert not list(backend._walk_files(
            tmp_path, tool="glob", deadline=float("inf"), file_pattern="*.txt", on_withheld=withheld.append,
        ))
        assert withheld == ["mimir_home_read_boundary"]

    @pytest.mark.parametrize("timeout", [5, 100], ids=["middle-of-folder", "last-file"])
    @pytest.mark.parametrize("async_tool", [False, True], ids=["sync", "async"])
    @pytest.mark.parametrize("mount", ["", "/mounted"], ids=["default", "routed"])
    async def test_glob_timeout_returns_verified_prefix_of_one_folder(
        self, tmp_path, monkeypatch, timeout, async_tool, mount,
    ) -> None:
        folder = tmp_path / "notes"
        folder.mkdir()
        names = [f"note-{index:03d}.txt" for index in range(100)]
        for name in names:
            (folder / name).touch()
        now = 100.0
        checked = []
        original = read_policy._file_secret_denial_reason

        def check_content(path, **kwargs):
            nonlocal now
            reason = original(path, **kwargs)
            checked.append(path.name)
            now += 1
            return reason

        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.setattr(readonly_backend.deepagents_filesystem, "GLOB_TIMEOUT", 2 * timeout)
        monkeypatch.setattr(read_policy, "_file_secret_denial_reason", check_content)
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        backend = _RootAwareFilesystemBackend(
            root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=timeout,
        )
        routed = FileToolRouter(default=backend, routes={f"{mount}/": backend}) if mount else backend
        tool = MimirFilesystemMiddleware(backend=routed)._create_glob_tool()
        runtime = SimpleNamespace(tool_call_id="partial-glob")
        path = f"{mount}/notes"
        token = set_current_turn(SimpleNamespace(
            turn_id="partial-glob", auth_context=SimpleNamespace(roles=()),
        ))
        try:
            if async_tool:
                message = await tool.coroutine(pattern="*.txt", path=path, runtime=runtime)
            else:
                message = tool.func(pattern="*.txt", path=path, runtime=runtime)
            assert message.status == "success"
            assert f"glob timed out after {timeout}s; results are incomplete" in message.content
            assert f"(search stopped within {path!r})." in message.content
            assert checked == names[:timeout]
            assert all(f"{path}/{name}" in message.content for name in names[:timeout])
            assert not any(name in message.content for name in names[timeout:])

            # An explicit file path avoids the work already done in the wider call.
            checked.clear()
            result = backend.glob("*.txt", path=f"/notes/{names[timeout - 1]}")
            assert result.error is None
            assert result.truncated is False
            assert [match["path"] for match in result.matches] == [f"/notes/{names[timeout - 1]}"]
        finally:
            reset_current_turn(token)

    @pytest.mark.parametrize("async_tool", [False, True], ids=["sync", "async"])
    async def test_glob_routes_share_one_time_limit(self, tmp_path, monkeypatch, async_tool) -> None:
        now = 100.0
        checked = []
        original = read_policy._file_secret_denial_reason

        def check_content(path, **kwargs):
            nonlocal now
            reason = original(path, **kwargs)
            checked.append(path)
            now += 1
            return reason

        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.setattr(read_policy, "_file_secret_denial_reason", check_content)
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        backends = {}
        for root in ("home", "first", "second"):
            (tmp_path / root).mkdir()
            for index in range(10):
                (tmp_path / root / f"{root}-{index}.txt").touch()
            backends[root] = _RootAwareFilesystemBackend(
                root_dir=tmp_path / root, virtual_mode=True, glob_timeout_seconds=5,
            )
        router = FileToolRouter(
            default=backends["home"],
            routes={"/first/": backends["first"], "/second/": backends["second"]},
        )
        tool = MimirFilesystemMiddleware(backend=router)._create_glob_tool()
        kwargs = {"pattern": "*.txt", "runtime": SimpleNamespace(tool_call_id="routed-limit")}
        token = set_current_turn(SimpleNamespace(
            turn_id="routed-limit", auth_context=SimpleNamespace(roles=()),
        ))
        try:
            message = await tool.coroutine(**kwargs) if async_tool else tool.func(**kwargs)
        finally:
            reset_current_turn(token)

        # A later route must neither restart the limit nor replace the matches
        # already verified with its own timeout error.
        assert [path.name for path in checked] == [f"home-{index}.txt" for index in range(5)]
        assert message.status == "success"
        assert all(f"/home-{index}.txt" in message.content for index in range(5))
        assert message.content.count("glob timed out after 5s; results are incomplete") == 1

    @pytest.mark.parametrize("matches", [0, 1], ids=["no-match", "one-match"])
    async def test_glob_keeps_earlier_matches_when_a_later_scan_times_out(
        self, tmp_path, monkeypatch, matches,
    ) -> None:
        now = 100.0
        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        backends = {}
        for root in ("home", "later"):
            (tmp_path / root).mkdir()
            (tmp_path / root / f"{root}.txt").touch()
            backends[root] = _RootAwareFilesystemBackend(
                root_dir=tmp_path / root, virtual_mode=True, glob_timeout_seconds=5,
            )

        def slow_scan(*args, on_visit, **kwargs):
            nonlocal now
            on_visit()
            if matches:
                yield tmp_path / "later" / "later.txt"
            now += 5
            raise readonly_backend._TraversalDeadlineExceeded

        monkeypatch.setattr(backends["later"], "_walk_files", slow_scan)
        router = FileToolRouter(default=backends["home"], routes={"/later/": backends["later"]})
        tool = MimirFilesystemMiddleware(backend=router)._create_glob_tool()

        message = await tool.coroutine(pattern="*.txt", runtime=SimpleNamespace(tool_call_id="later-scan"))

        assert message.status == "success"
        assert "/home.txt" in message.content
        assert "later.txt" not in message.content
        assert "glob timed out after 5s; results are incomplete" in message.content

    def test_glob_that_finishes_as_time_runs_out_is_complete(self, tmp_path, monkeypatch) -> None:
        now = 100.0
        (tmp_path / "a.txt").touch()
        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=5)

        def scan(*args, on_visit, **kwargs):
            nonlocal now
            on_visit()
            yield tmp_path / "a.txt"
            on_visit()  # The last entry isn't a candidate and uses up the time.
            now += 5

        monkeypatch.setattr(backend, "_walk_files", scan)
        result = backend.glob("*.txt", path="/")

        assert result.error is None and not result.truncated
        assert [entry["path"] for entry in result.matches] == ["/a.txt"]

    def test_glob_returns_a_file_whose_check_takes_all_the_time(self, tmp_path, monkeypatch) -> None:
        now = 100.0
        original = read_policy._file_secret_denial_reason

        def check_content(path, **kwargs):
            nonlocal now
            now += 6
            return original(path, **kwargs)

        (tmp_path / "big.log").touch()
        monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: now))
        monkeypatch.setattr(read_policy, "_file_secret_denial_reason", check_content)
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True, glob_timeout_seconds=5)
        token = set_current_turn(SimpleNamespace(
            turn_id="slow-file", auth_context=SimpleNamespace(roles=()),
        ))
        try:
            result = backend.glob("*.log", path="/big.log")
        finally:
            reset_current_turn(token)

        assert now > 105
        assert result.error is None and not result.truncated
        assert [entry["path"] for entry in result.matches] == ["/big.log"]

    @pytest.mark.parametrize("single_file", [False, True], ids=["directory", "exact-file"])
    @pytest.mark.parametrize("async_tool", [False, True], ids=["sync", "async"])
    async def test_glob_secret_scan_stops_before_next_pattern(
        self, tmp_path, monkeypatch, traversal_clock, single_file, async_tool,
    ) -> None:
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 32)
        tool_timeout = 2 * _FAKE_TRAVERSAL_BUDGET
        monkeypatch.setattr(readonly_backend.deepagents_filesystem, "GLOB_TIMEOUT", tool_timeout)
        safe = tmp_path / "safe.txt"
        slow = tmp_path / "unchecked.txt"
        safe.write_text("safe\n")
        slow.write_text("unchecked\n")
        timeout = tool_timeout if single_file else _FAKE_TRAVERSAL_BUDGET
        deadline = traversal_clock.now + timeout

        def search_first(text):
            if text == "unchecked\n":
                traversal_clock.now = deadline
            return None

        first = Mock(side_effect=search_first)
        second = Mock(return_value=None)
        monkeypatch.setattr(read_policy, "iter_secret_patterns", lambda: iter([
            SimpleNamespace(search=first), SimpleNamespace(search=second),
        ]))
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path)
        monkeypatch.setattr(backend, "_walk_files", lambda *args, **kwargs: iter((safe, slow)))
        tool = MimirFilesystemMiddleware(backend=backend)._create_glob_tool()
        kwargs = {
            "pattern": "*.txt",
            "path": "/unchecked.txt" if single_file else "/",
            "runtime": SimpleNamespace(tool_call_id="secret-scan-deadline"),
        }
        token = set_current_turn(SimpleNamespace(turn_id="secret-scan-deadline", auth_context=SimpleNamespace(roles=())))
        try:
            message = await tool.coroutine(**kwargs) if async_tool else tool.func(**kwargs)
        finally:
            reset_current_turn(token)

        assert f"glob timed out after {timeout}s; results are incomplete" in message.content
        if single_file:
            assert message.status == "error"
            first.assert_called_once_with("unchecked\n")
            second.assert_not_called()
        else:
            assert message.status == "success"
            assert "/safe.txt" in message.content and "/unchecked.txt" not in message.content
            second.assert_called_once_with("safe\n")

    def test_glob_rescan_of_exact_file_stops_at_the_tool_deadline(
        self, tmp_path, monkeypatch, traversal_clock,
    ) -> None:
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        tool_timeout = 2 * _FAKE_TRAVERSAL_BUDGET
        monkeypatch.setattr(readonly_backend.deepagents_filesystem, "GLOB_TIMEOUT", tool_timeout)
        (tmp_path / "unchecked.txt").write_text("unchecked\n")
        deadline = traversal_clock.now + tool_timeout

        def search_first(_text):
            # The search path is scanned first, then the same file as a match.
            if first.call_count == 2:
                traversal_clock.now = deadline
            return None

        first = Mock(side_effect=search_first)
        second = Mock(return_value=None)
        monkeypatch.setattr(read_policy, "iter_secret_patterns", lambda: iter([
            SimpleNamespace(search=first), SimpleNamespace(search=second),
        ]))
        tool = MimirFilesystemMiddleware(
            backend=_RootAwareFilesystemBackend(root_dir=tmp_path),
        )._create_glob_tool()
        token = set_current_turn(SimpleNamespace(turn_id="exact-rescan", auth_context=SimpleNamespace(roles=())))
        try:
            message = tool.func(
                pattern="*.txt", path="/unchecked.txt", runtime=SimpleNamespace(tool_call_id="exact-rescan"),
            )
        finally:
            reset_current_turn(token)

        assert f"glob timed out after {tool_timeout}s; results are incomplete" in message.content
        assert first.call_count == 2
        assert second.call_count == 1

    def test_glob_visited_count_has_no_common_case_regression(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        for directory_index in range(20):
            directory = repo / f"directory-{directory_index:02d}"
            directory.mkdir()
            for file_index in range(100):
                (directory / f"file-{file_index:03d}.txt").touch()
        events = []
        monkeypatch.setattr(
            "mimir.event_logger.log_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        backend = _RootAwareFilesystemBackend(
            root_dir=repo,
            virtual_mode=True,
            max_scan_files=100_000,
        )

        result = backend.glob("**/*.py", path="/")

        assert result.error is None
        assert result.truncated is False
        assert events[-1][1]["visited_entries"] == 2_020

    def test_ls_hides_expensive_traversal_roots(self, tmp_path: Path) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "src").mkdir()
        (repo / ".worktrees").mkdir()
        (repo / "node_modules").mkdir()
        (repo / "outside").symlink_to(tmp_path, target_is_directory=True)
        backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)

        entries = backend.ls("/").entries or []
        names = {Path(e["path"].rstrip("/")).name for e in entries}

        assert "src" in names
        assert ".worktrees" not in names
        assert "node_modules" not in names
        assert "outside" not in names

    def test_ls_omits_child_when_its_read_target_cannot_be_resolved(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, traversal_clock,
    ) -> None:
        (tmp_path / "safe.txt").touch()
        (tmp_path / "unresolved.txt").touch()
        monkeypatch.setattr(read_policy, "non_admin_read_filter_enabled", lambda: True)
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)
        resolve = backend._resolve_discovered_path

        def resolve_discovered_path(path):
            if path == tmp_path / "unresolved.txt":
                raise ValueError("unresolved child")
            return resolve(path)

        monkeypatch.setattr(backend, "_resolve_discovered_path", resolve_discovered_path)
        result = backend.ls("/")
        assert result.error is None
        assert "listing is incomplete" in result.incomplete_notice
        assert [entry["path"] for entry in result.entries] == ["/safe.txt"]

    def test_denied_named_target_errors_for_ls_and_glob_without_disclosing_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = tmp_path / "home"
        (home / "logs").mkdir(parents=True)
        (home / "logs" / "withheld-name.md").write_text("private\n", encoding="utf-8")
        (home / "state").mkdir()
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="named-denial", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
            ls_result = backend.ls("/logs")
            glob_result = backend.glob("*.md", path="/logs")
        finally:
            reset_current_turn(token)

        for error in (ls_result.error, glob_result.error):
            assert error == (
                "Read denied: mimir_home_read_boundary. Use an allowed state path instead."
            )
            assert "logs" not in error
            assert "withheld-name" not in error
        assert glob_result.matches == []

    def test_ls_and_glob_count_withheld_entries_in_allowed_root(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = tmp_path / "home"
        (home / "state").mkdir(parents=True)
        (home / "state" / "visible.txt").write_text("visible\n", encoding="utf-8")
        (home / "withheld-subtree").mkdir()
        (home / "withheld-subtree" / "hidden.txt").write_text("hidden\n", encoding="utf-8")
        (home / "withheld-match.txt").touch()
        (home / "withheld-miss.md").touch()
        (home / "withheld-alias.md").symlink_to(home / "withheld-miss.md")
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="partial-denial", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
            glob_result = backend.glob("**/*.txt", path="/")
            middleware = MimirFilesystemMiddleware(backend=backend)
            tools = {tool.name: tool for tool in middleware.tools}
            ls_message = tools["ls"].func(
                path="/", runtime=SimpleNamespace(tool_call_id="partial-ls"),
            )
            glob_message = tools["glob"].func(
                pattern="**/*.txt", path="/",
                runtime=SimpleNamespace(tool_call_id="partial-glob"),
            )
        finally:
            reset_current_turn(token)

        assert [match["path"] for match in glob_result.matches or []] == [
            "/state/visible.txt",
        ]
        assert glob_result.error is None
        assert glob_result.truncated is False
        assert "4 entries (mimir_home_read_boundary)" in str(ls_message.content)
        assert "2 entries (mimir_home_read_boundary)" in str(glob_message.content)
        for message in (ls_message, glob_message):
            assert message.status == "success"
            assert "hit its time limit" not in str(message.content)
            assert "Narrow the search" not in str(message.content)
            assert "withheld-subtree" not in str(message.content)
            assert "hidden.txt" not in str(message.content)
            assert "withheld-match.txt" not in str(message.content)
            assert "withheld-miss.md" not in str(message.content)
            assert "withheld-alias.md" not in str(message.content)
        assert "/state/" in str(ls_message.content)
        assert "/state/visible.txt" in str(glob_message.content)

    def test_protected_name_partial_withhold_does_not_advertise_presence(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        root = tmp_path / "repo"
        root.mkdir()
        (root / "safe.txt").write_text("safe\n", encoding="utf-8")
        (root / "credentials.json").write_text("{}\n", encoding="utf-8")
        monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="protected-name", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
            middleware = MimirFilesystemMiddleware(backend=backend)
            tools = {tool.name: tool for tool in middleware.tools}
            ls_message = tools["ls"].func(
                path="/", runtime=SimpleNamespace(tool_call_id="protected-ls"),
            )
            glob_message = tools["glob"].func(
                pattern="*.txt", path="/",
                runtime=SimpleNamespace(tool_call_id="protected-glob"),
            )
        finally:
            reset_current_turn(token)

        for message in (ls_message, glob_message):
            content = str(message.content)
            assert message.status == "success"
            assert "protected_name_match" not in content
            assert "read policy withheld" not in content
            assert "credentials.json" not in content

    def test_admin_ls_and_glob_have_no_withheld_signal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = tmp_path / "home"
        (home / "docs").mkdir(parents=True)
        (home / "docs" / "visible.md").write_text("visible\n", encoding="utf-8")
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="admin", canonical_principal="admin", roles=("admin",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="admin-read", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
            ls_result = backend.ls("/docs")
            glob_result = backend.glob("**/*.md", path="/")
        finally:
            reset_current_turn(token)

        assert [entry["path"] for entry in ls_result.entries or []] == ["/docs/visible.md"]
        assert [match["path"] for match in glob_result.matches or []] == ["/docs/visible.md"]
        assert ls_result.error is None
        assert glob_result.error is None
        assert glob_result.truncated is False

    def test_non_admin_grep_and_ls_skip_secret_bearing_files(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, traversal_clock,
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "safe.txt").write_text("needle safe\n", encoding="utf-8")
        (repo / "private.txt").write_text(
            "needle private\n" + "padding\n" * 9_000 + "ghp_" + "a" * 30 + "\n", encoding="utf-8",
        )
        monkeypatch.setenv("MIMIR_HOME", str(tmp_path / "home"))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="read-filter", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=repo, virtual_mode=True)
            grep_result = backend.grep("needle", path="/")
            ls_result = backend.ls("/")
        finally:
            reset_current_turn(token)

        assert grep_result.error is None
        assert grep_result.truncated is False
        assert grep_result.matches == [{"path": "/safe.txt", "line": 1, "text": "needle safe"}]
        assert ls_result.error is None
        assert [entry["path"] for entry in ls_result.entries] == ["/safe.txt"]

    def test_oversized_file_is_withheld_from_read_ls_and_glob(self, tmp_path, monkeypatch) -> None:
        monkeypatch.delenv("MIMIR_HOME", raising=False)
        monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 48)
        (tmp_path / "safe.txt").write_text("safe\n")
        (tmp_path / "private.txt").write_text("ghp_" + "a" * 30)
        (tmp_path / "oversized.txt").write_text("oversized file contents\n" * 3)
        backend = _RootAwareFilesystemBackend(root_dir=tmp_path)
        tools = {tool.name: tool for tool in MimirFilesystemMiddleware(backend=backend).tools}
        runtime = SimpleNamespace(tool_call_id="oversized-secret-scan")
        token = set_current_turn(SimpleNamespace(turn_id="oversized-secret-scan", auth_context=SimpleNamespace(roles=())))
        try:
            read = tools["read_file"].func(file_path="/oversized.txt", runtime=runtime)
            ls = tools["ls"].func(path="/", runtime=runtime)
            glob = tools["glob"].func(pattern="*.txt", path="/", runtime=runtime)
        finally:
            reset_current_turn(token)

        assert read.status == "error"
        assert "secret_scan_too_large" in read.content
        assert "too large to check for secrets" in read.content
        assert "oversized file contents" not in read.content
        for message in (ls, glob):
            assert message.status == "success"
            assert "/safe.txt" in message.content
            assert "oversized.txt" not in message.content
            assert "private.txt" not in message.content
            assert "read policy withheld" not in message.content

    @pytest.mark.parametrize("role", ["admin", "user"])
    def test_ls_and_grep_keep_discovered_names_with_dots_but_reject_traversal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str,
    ) -> None:
        home = tmp_path / "home"
        home.mkdir()
        repo = tmp_path / "repo"
        app = repo / "app"
        dynamic_route = app / "[...slug]"
        dynamic_route.mkdir(parents=True)
        auth_dir = repo / "auth"
        auth_dir.mkdir()
        files = {
            dynamic_route / "page.tsx": "route",
            auth_dir / "a..b.txt": "unusual",
            auth_dir / "plain.ts": "ordinary",
        }
        for path, text in files.items():
            path.write_text(f"needle {text}\ncontext for {text}\n")
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal=role, canonical_principal=role, roles=(role,),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        backend = FileToolRouter(
            default=WriteGuardBackend(home, ["state"]),
            routes=build_file_tool_routes([(str(repo), "ro")]),
        )
        tools = {tool.name: tool for tool in MimirFilesystemMiddleware(backend=backend).tools}
        runtime = SimpleNamespace(tool_call_id="discovered-names")

        turn = set_current_turn(SimpleNamespace(turn_id="discovered-names", auth_context=auth))
        try:
            assert read_policy.non_admin_read_filter_enabled() == (role == "user")
            capture = begin_protected_result_capture()
            try:
                grep = tools["grep"].func(
                    path=str(repo), pattern="needle", output_mode="content", after_context=1, runtime=runtime,
                )
            finally:
                provenance = end_protected_result_capture(capture)
            app_grep = tools["grep"].func(path=str(app), pattern="needle", runtime=runtime)
            exact_grep = tools["grep"].func(path=str(dynamic_route), pattern="needle", runtime=runtime)
            dotted_file_grep = tools["grep"].func(path=str(auth_dir / "a..b.txt"), pattern="needle", runtime=runtime)
            app_ls = tools["ls"].func(path=str(app), runtime=runtime)
            auth_ls = tools["ls"].func(path=str(auth_dir), runtime=runtime)
            traversal = f"{app}/../auth"
            denied_ls = tools["ls"].func(path=traversal, runtime=runtime)
            denied_grep = tools["grep"].func(path=traversal, pattern="needle", runtime=runtime)
        finally:
            reset_current_turn(turn)

        assert grep.status == "success"
        assert "incomplete" not in grep.content
        for path, text in files.items():
            assert str(path) in grep.content
            assert f"needle {text}" in grep.content
            assert f"context for {text}" in grep.content
        assert {source.resource_id for source in provenance.sources} == {str(path) for path in files}
        assert app_grep.status == "success"
        assert app_grep.content == str(dynamic_route / "page.tsx")
        assert exact_grep.status == "success"
        assert exact_grep.content == str(dynamic_route / "page.tsx")
        assert dotted_file_grep.status == "success"
        assert dotted_file_grep.content == str(auth_dir / "a..b.txt")
        assert app_ls.status == auth_ls.status == "success"
        assert app_ls.content == str([f"{dynamic_route}/"])
        assert auth_ls.content == str([str(auth_dir / "a..b.txt"), str(auth_dir / "plain.ts")])
        for message in (denied_ls, denied_grep):
            assert message.status == "error"
            assert "traversal" in message.content.lower()

    @pytest.mark.parametrize("home_location", ["route", "tmp"])
    def test_non_admin_home_collections_surface_only_admitted_subtrees(
        self,
        home_location: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if home_location == "tmp":
            route_root = Path(tempfile.mkdtemp(prefix="mimir-home-collection-", dir="/tmp"))
        else:
            route_root = tmp_path / "route"
        home = route_root / "home"
        for dirname in (
            "state",
            "logs",
            "messages",
            "attachments",
            "scratch",
            "memory",
            "conversation_history",
        ):
            (home / dirname).mkdir(parents=True)
        (home / "state" / "visible.txt").write_text("needle visible\n", encoding="utf-8")
        for dirname in (
            "logs",
            "messages",
            "attachments",
            "scratch",
            "memory",
            "conversation_history",
        ):
            (home / dirname / "hidden.txt").write_text(
                f"needle hidden {dirname}\n", encoding="utf-8",
            )
        # `attachments/` is no longer an admitted home root - only the nested
        # `attachments/fetch-cache` is - and the collection walker does not
        # descend into a non-admitted parent. So nothing under `attachments`
        # surfaces here, including the inbound uploads that must never surface.
        (home / "attachments" / "inbound").mkdir(parents=True)
        (home / "attachments" / "inbound" / "hidden.txt").write_text(
            "needle hidden inbound\n", encoding="utf-8",
        )
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
        )
        token = set_current_turn(SimpleNamespace(turn_id="home-filter", auth_context=auth))
        try:
            backend = _RootAwareFilesystemBackend(root_dir=route_root, virtual_mode=True)
            grep_paths = {m["path"] for m in backend.grep("needle", path="/").matches or []}
            glob_paths = {m["path"] for m in backend.glob("**/*.txt", path="/").matches or []}
            ls_names = {
                Path(e["path"].rstrip("/")).name
                for e in backend.ls("/home").entries or []
            }
        finally:
            reset_current_turn(token)
            if home_location == "tmp":
                import shutil

                shutil.rmtree(route_root, ignore_errors=True)

        assert grep_paths == {
            "/home/memory/hidden.txt",
            "/home/state/visible.txt",
        }
        assert glob_paths == {
            "/home/memory/hidden.txt",
            "/home/state/visible.txt",
        }
        assert ls_names == {"memory", "state"}


class TestFileToolRouter:
    @staticmethod
    def _router(tmp_path: Path):
        home = _split_home(tmp_path)
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "x.py").write_text("CODE\n")
        ref = tmp_path / "ref"
        ref.mkdir()
        (ref / "r.md").write_text("REF\n")
        home_be = WriteGuardBackend(
            root_dir=home, writable_dirs=["state"], guard_outside_root=True,
        )
        router = FileToolRouter(
            default=home_be,
            routes=build_file_tool_routes([(str(repo), "rw"), (str(ref), "ro")]),
        )
        return home, repo, ref, router

    def test_rw_route_reads_and_writes_real_files(self, tmp_path: Path) -> None:
        _home, repo, _ref, router = self._router(tmp_path)
        assert router.read(f"{repo}/x.py").file_data["content"] == "CODE\n"
        w = router.write(f"{repo}/new.py", "Y\n")
        assert getattr(w, "error", None) is None
        assert (repo / "new.py").read_text() == "Y\n"

    def test_rw_route_symlink_escape_returns_clean_errors(self, tmp_path: Path) -> None:
        _home, repo, _ref, router = self._router(tmp_path)
        outside = tmp_path / "outside"
        outside.mkdir()
        secret = outside / "secret.txt"
        secret.write_text("SECRET\n")
        (repo / "escape").symlink_to(outside, target_is_directory=True)

        r = router.read(f"{repo}/escape/secret.txt")
        assert "outside the file-tool root" in (r.error or "")
        assert r.file_data is None

        ls = router.ls(f"{repo}/escape")
        assert "outside the file-tool root" in (ls.error or "")
        assert ls.entries is None

        e = router.edit(f"{repo}/escape/secret.txt", old_string="SECRET", new_string="LEAK")
        assert "outside the file-tool root" in (e.error or "")
        assert secret.read_text() == "SECRET\n"

        w = router.write(f"{repo}/escape/new.txt", "LEAK\n")
        assert w.error == (
            "Write blocked: path contains a symbolic-link or non-directory component."
        )
        assert not (outside / "new.txt").exists()

    def test_ro_route_blocks_writes_allows_reads(self, tmp_path: Path) -> None:
        _home, _repo, ref, router = self._router(tmp_path)
        assert router.read(f"{ref}/r.md").file_data["content"] == "REF\n"
        w = router.write(f"{ref}/blocked.md", "no")
        assert "read-only" in (w.error or "")
        assert not (ref / "blocked.md").exists()

    def test_home_default_still_works(self, tmp_path: Path) -> None:
        _home, _repo, _ref, router = self._router(tmp_path)
        assert getattr(router.write("/state/s.txt", "hi"), "error", None) is None
        assert router.read("/state/s.txt").file_data["content"] == "hi"

    def test_out_of_all_roots_clear_error(self, tmp_path: Path) -> None:
        _home, _repo, _ref, router = self._router(tmp_path)
        outside = tmp_path / "outside.txt"
        outside.write_text("z\n")
        assert "outside_file_tool_roots" in (router.read(str(outside)).error or "")

    @pytest.mark.parametrize("operation", ["read", "aread", "ls", "als", "edit", "aedit"])
    @pytest.mark.parametrize("existing", [False, True], ids=["typo", "existing"])
    async def test_outside_root_denial_preserves_requested_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        operation: str, existing: bool,
    ) -> None:
        home, repo, _ref, router = self._router(tmp_path)
        monkeypatch.setenv("MIMIR_HOME", str(home))
        # The router owns exactly these routes, not the ambient /tmp allowance.
        target = repo.with_name("repo-typo") / "day3_update.json"
        if existing:
            target.parent.mkdir()
            target.write_text("private\n")
        events = []
        monkeypatch.setattr(
            "mimir.tools.budget_gate._emit_event_sync",
            lambda kind, **fields: events.append((kind, fields)),
        )
        auth = AuthContext(
            principal="u", canonical_principal="u", roles=("user",),
            event_ingress=None, trigger="user_message", channel_id="c",
            interactivity=None, enforcement_enabled=True,
            ifc_labels=InformationFlowLabels(),
            ifc_state=InformationFlowState(InformationFlowLabels()),
        )
        token = set_current_turn(SimpleNamespace(turn_id="outside-roots", auth_context=auth))
        try:
            args = (str(target), "private", "changed") if "edit" in operation else (str(target),)
            result = getattr(router, operation)(*args)
            if operation.startswith("a"):
                result = await result
        finally:
            reset_current_turn(token)
        assert "path is not under any configured file-tool root" in result.error
        assert "mimir_home_read_boundary" not in result.error
        assert str(target) not in result.error
        hard = [fields for kind, fields in events if kind == "hard_boundary_denied"]
        assert len(hard) == 1
        assert hard[0]["reason"] == "outside_file_tool_roots"
        assert hard[0]["target"] == str(target)
        assert hard[0]["remapped_candidate"] == str(home / str(target).lstrip("/"))
        if existing:
            assert target.read_text() == "private\n"

    def test_drain_denials_forwards_to_home(self, tmp_path: Path) -> None:
        _home, _repo, _ref, router = self._router(tmp_path)
        # /logs is not a writable dir under the home → write denied + recorded
        router.write("/logs/x.txt", "no")
        assert any(d["op"] == "write" for d in router.drain_denials())

    def test_programmatic_delete_methods_remain_inherited(self) -> None:
        from deepagents.backends.composite import CompositeBackend

        assert FileToolRouter.delete is CompositeBackend.delete
        assert FileToolRouter.adelete is CompositeBackend.adelete

    def test_broad_grep_provenance_covers_all_matches_in_any_route_order(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = _split_home(tmp_path)
        home_file = home / "state" / "home.txt"
        home_file.write_text("fanout needle\n")
        first = tmp_path / "first"
        first.mkdir()
        first_file = first / "first.txt"
        first_file.write_text("fanout needle\n")
        second = tmp_path / "second"
        second.mkdir()
        second_file = second / "second.txt"
        second_file.write_text("fanout needle\n")
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="user:test", canonical_principal="test", roles=("admin",),
            event_ingress=None, trigger="user_message", channel_id="channel",
            interactivity=None, enforcement_enabled=True,
        )
        turn_token = set_current_turn(SimpleNamespace(
            turn_id="fanout-grep", auth_context=auth,
        ))
        observed = []
        try:
            for roots in ((first, second), (second, first)):
                router = FileToolRouter(
                    default=WriteGuardBackend(root_dir=home, writable_dirs=["state"]),
                    routes=build_file_tool_routes([(str(root), "rw") for root in roots]),
                )
                capture_token = begin_protected_result_capture()
                result = router.grep("fanout needle")
                provenance = end_protected_result_capture(capture_token)

                assert result.error is None
                assert provenance is not None
                assert {source.resource_id for source in provenance.sources} == {
                    str(home_file.resolve()),
                    str(first_file.resolve()),
                    str(second_file.resolve()),
                }
                labels = classify_protected_result(
                    "grep", {}, auth,
                    ToolAuthorization(
                        tool_name="grep", decision=OperationDecision.RESOURCE_SCOPED,
                        allowed=True, flow_direction=ToolFlowDirection.SOURCE,
                    ),
                    result=result, provenance=provenance,
                )
                assert labels is not None
                assert labels.has_untrusted_active_ingest is True
                observed.append(frozenset(labels.sources))
        finally:
            reset_current_turn(turn_token)

        assert observed[0] == observed[1]

    @pytest.mark.asyncio
    async def test_broad_glob_and_aglob_keep_home_taint_when_last_route_is_empty(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        home = _split_home(tmp_path)
        home_file = home / "state" / "untrusted.txt"
        home_file.write_text("content\n")
        populated = tmp_path / "populated"
        populated.mkdir()
        populated_file = populated / "outside.txt"
        populated_file.write_text("content\n")
        empty = tmp_path / "empty"
        empty.mkdir()
        monkeypatch.setenv("MIMIR_HOME", str(home))
        auth = AuthContext(
            principal="user:test", canonical_principal="test", roles=("admin",),
            event_ingress=None, trigger="user_message", channel_id="channel",
            interactivity=None, enforcement_enabled=True,
        )
        router = FileToolRouter(
            default=WriteGuardBackend(root_dir=home, writable_dirs=["state"]),
            routes=build_file_tool_routes([
                (str(populated), "rw"),
                (str(empty), "rw"),
            ]),
        )
        turn_token = set_current_turn(SimpleNamespace(
            turn_id="fanout-glob", auth_context=auth,
        ))
        try:
            for method in (router.glob, router.aglob):
                capture_token = begin_protected_result_capture()
                result = method("**/*.txt")
                if method == router.aglob:
                    result = await result
                provenance = end_protected_result_capture(capture_token)

                assert result.error is None
                assert provenance is not None
                assert {source.resource_id for source in provenance.sources} == {
                    str(home_file.resolve()), str(populated_file.resolve()),
                }
                labels = classify_protected_result(
                    "glob", {}, auth,
                    ToolAuthorization(
                        tool_name="glob", decision=OperationDecision.RESOURCE_SCOPED,
                        allowed=True, flow_direction=ToolFlowDirection.SOURCE,
                    ),
                    result=result, provenance=provenance,
                )
                assert labels is not None
                assert labels.has_untrusted_active_ingest is True
        finally:
            reset_current_turn(turn_token)

    def test_broad_glob_with_no_matches_is_authoritatively_empty(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        empty = tmp_path / "empty"
        empty.mkdir()
        router = FileToolRouter(
            default=WriteGuardBackend(root_dir=home, writable_dirs=["state"]),
            routes=build_file_tool_routes([(str(empty), "rw")]),
        )

        capture_token = begin_protected_result_capture()
        result = router.glob("**/*.does-not-exist")
        provenance = end_protected_result_capture(capture_token)

        assert result.error is None
        assert provenance is not None
        assert provenance.sources == ()
        assert classify_protected_result(
            "glob", {}, None,
            ToolAuthorization(
                tool_name="glob", decision=OperationDecision.RESOURCE_SCOPED,
                allowed=True, flow_direction=ToolFlowDirection.SOURCE,
            ),
            result=result, provenance=provenance,
        ) is None

    def test_unresolved_collection_path_invalidates_prior_route_provenance(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        home_file = home / "state" / "home.txt"
        home_file.write_text("content\n")
        route = tmp_path / "route"
        route.mkdir()
        broken = route / "broken.txt"
        broken.symlink_to(route / "missing.txt")
        home_backend = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        routes = build_file_tool_routes([(str(route), "rw")])
        router = FileToolRouter(
            default=home_backend,
            routes=routes,
        )

        capture_token = begin_protected_result_capture()
        home_backend._fs._publish_read_paths(["/state/home.txt"])
        routes[str(route) + "/"]._publish_read_paths([str(broken)])
        provenance = end_protected_result_capture(capture_token)

        assert router.routes[str(route) + "/"] is routes[str(route) + "/"]
        assert home_file.exists()
        assert provenance is None

    @pytest.mark.asyncio
    async def test_broad_grep_keeps_default_and_route_matches_when_later_route_caps(
        self, tmp_path: Path,
    ) -> None:
        home = _split_home(tmp_path)
        (home / "state" / "home.txt").write_text("needle in home\n")
        repo = tmp_path / "repo"
        repo.mkdir()
        (repo / "repo.txt").write_text("needle in repo\n")
        data = tmp_path / "data"
        data.mkdir()
        (data / "a.txt").write_text("needle in data a\n")
        (data / "b.txt").write_text("needle in data b\n")

        home_be = WriteGuardBackend(root_dir=home, writable_dirs=["state"])
        routes = build_file_tool_routes([(str(repo), "rw"), (str(data), "ro")])
        # Simulate a large data mount saturating its cap. Truncation must not be
        # returned as GrepResult.error, because deepagents CompositeBackend treats
        # route errors as fatal and discards matches already merged from home/repo.
        data_route = routes[str(data) + "/"]
        data_route._fs._max_grep_matches = 1
        router = FileToolRouter(default=home_be, routes=routes)

        capture_token = begin_protected_result_capture()
        result = await router.agrep("needle")
        provenance = end_protected_result_capture(capture_token)
        paths = {m["path"] for m in (result.matches or [])}

        assert result.error is None
        assert "/state/home.txt" in paths
        assert f"{repo}/repo.txt" in paths
        assert len([p for p in paths if p.startswith(str(data))]) == 1
        assert provenance is not None
        assert {source.resource_id for source in provenance.sources} == {
            str((home / path.lstrip("/")).resolve())
            if path.startswith("/state/") else str(Path(path).resolve())
            for path in paths
        }


def test_denial_buffer_is_bounded(tmp_path: Path):
    """Denials with no turn_id (non-turn callables) and denials from
    crashed turns are never drained by the turn-scoped path — the buffer
    drops oldest past 512 so it can't grow for process lifetime."""
    b = WriteGuardBackend(root_dir=tmp_path, writable_dirs=["state"])
    for i in range(600):
        b._record_denial("write", f"/logs/blocked-{i}.txt")
    assert len(b._denials) == 512
    assert b._denials[0]["file_path"] == "/logs/blocked-88.txt"
    assert b._denials[-1]["file_path"] == "/logs/blocked-599.txt"


def test_every_exclusion_site_reports_which_tool_withheld_the_path():
    """No read-withholding path may be silent (#1012).

    ``_is_excluded`` emits ``hard_boundary_denied`` only for the caller that
    names its tool. The first version of this made ``tool`` optional and left
    ``_ripgrep_search`` passing nothing, so the *primary* grep path recorded
    nothing while the instrumented one — the Python walker — is only the
    fallback taken when ``rg`` is absent. ``rg`` is a pinned executable in
    production, so the covered path was the one that does not run and the tests
    passed anyway.

    This is a source check rather than a behavioural one because reaching
    ``_ripgrep_search`` requires ``rg`` on the test host; the point is that a
    call site cannot be added without naming its tool. The keyword-only
    ``tool: str`` with no default is the real guard — this test explains why it
    must stay that way.
    """
    import ast
    import inspect

    from mimir import readonly_backend

    source = inspect.getsource(readonly_backend)
    tree = ast.parse(source)

    signature = inspect.signature(readonly_backend._RootAwareFilesystemBackend._is_excluded)
    tool_param = signature.parameters["tool"]
    assert tool_param.default is inspect.Parameter.empty, (
        "_is_excluded(tool=...) must stay required; a default lets a new call "
        "site withhold a path silently, which is the defect this guards"
    )

    offenders: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "_is_excluded"):
            continue
        if not any(kw.arg == "tool" for kw in node.keywords):
            offenders.append(f"readonly_backend.py:{node.lineno}")

    assert not offenders, (
        "these _is_excluded call sites withhold a path without recording which "
        "tool did it: " + ", ".join(offenders)
    )
