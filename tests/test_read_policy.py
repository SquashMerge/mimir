from __future__ import annotations

import errno
import os
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from mimir import read_policy
from mimir.read_policy import (
    _has_protected_read_name,
    configured_non_admin_read_roots,
    derived_pr_checkout_read_root,
    is_memory_read_path,
    is_memory_read_path_allowed,
    is_operator_secret_read_path,
    is_protected_read_path,
    protected_read_denial_reason,
    resolve_non_admin_read_target,
)


@pytest.mark.parametrize("at_end", [False, True], ids=["start", "end"])
def test_file_secret_scan_checks_whole_text_just_under_limit(tmp_path, monkeypatch, at_end):
    limit = 128
    monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", limit)
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 16)
    secret = b'{"access_token"' + b" " * 32 + b': "' + b"x" * 24 + b'"}'
    padding = b"\n" * (limit - len(secret) - 1)
    path = tmp_path / "note.txt"
    path.write_bytes(padding + secret if at_end else secret + padding)

    assert path.stat().st_size == limit - 1
    assert read_policy.file_contains_secret(path)

    path.write_bytes(b"!" * (limit - 1))
    assert not read_policy.file_contains_secret(path)


@pytest.mark.parametrize("content", [
    b"\xff ghp_" + b"a" * 30,
    "\u20ac".encode() * 9 + b" ghp_" + b"a" * 30,
], ids=["broken_utf8", "character_across_blocks"])
def test_file_secret_scan_finds_secret_next_to_other_bytes(tmp_path, monkeypatch, content):
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 16)
    path = tmp_path / "note.txt"
    path.write_bytes(content)
    assert read_policy.file_contains_secret(path)


def test_file_secret_scan_checks_the_text_that_read_text_returns(tmp_path, monkeypatch):
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 16)
    path = tmp_path / "note.txt"
    path.write_bytes(b"one\r\ntwo\rthree\xff\r" + "\u20ac".encode() * 9 + b"\n")
    searched = []
    monkeypatch.setattr(read_policy, "iter_secret_patterns", lambda: iter([SimpleNamespace(search=searched.append)]))

    assert not read_policy.file_contains_secret(path)
    assert searched == [path.read_text(encoding="utf-8", errors="replace")]


def test_file_secret_scan_keeps_git_config_specific_rule(tmp_path, monkeypatch):
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 16)
    git = tmp_path / ".GIT"
    git.mkdir()
    ordinary = tmp_path / "config"
    config = git / "CONFIG"
    content = "[remote]\r\n\turl = https://user:password@example.test/repo\r\n"
    for path in (ordinary, config):
        path.write_bytes(content.encode())

    assert not read_policy.text_contains_secret(content, path=ordinary)
    assert read_policy.text_contains_secret(content, path=config)
    assert not read_policy.file_contains_secret(ordinary)
    assert read_policy.file_contains_secret(config)


@pytest.mark.parametrize("size", [16, 17], ids=["at-cap", "over-cap"])
def test_file_secret_scan_refuses_oversized_file_without_reading_it(tmp_path, monkeypatch, size):
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 16)
    path = tmp_path / "notes.txt"
    path.write_bytes(b"x" * size)

    @contextmanager
    def open_without_reading(*args, **kwargs):
        with open(*args, **kwargs) as handle:
            def read(_size):
                pytest.fail("an oversized file should be refused before reading")

            yield SimpleNamespace(fileno=handle.fileno, read=read)

    monkeypatch.setattr(read_policy, "open", open_without_reading, raising=False)
    assert read_policy.file_contains_secret(path)
    assert read_policy.protected_read_result_reason(path) == "secret_scan_too_large"

    # The existing PR exemption still applies to the content check's new reason.
    monkeypatch.setattr(read_policy, "is_tracked_file_in_current_pr_lease", lambda target: target == path)
    assert read_policy.protected_read_result_reason(path) is None


def test_file_secret_scan_limits_reads_when_file_grows_beyond_reported_size(tmp_path, monkeypatch):
    monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 16)
    monkeypatch.setattr(read_policy, "_SECRET_SCAN_BLOCK_BYTES", 7)
    path = tmp_path / "notes.txt"
    path.write_bytes(b"x" * 8)
    read_sizes = []

    @contextmanager
    def open_growing_file(*args, **kwargs):
        with open(*args, **kwargs) as handle:
            def read(size):
                block = handle.read(size)
                if not read_sizes:
                    with path.open("ab") as writer:
                        writer.write(b"y" * 16)
                read_sizes.append(len(block))
                return block

            yield SimpleNamespace(fileno=handle.fileno, read=read)

    monkeypatch.setattr(read_policy, "open", open_growing_file, raising=False)
    assert read_policy.protected_read_result_reason(path) == "secret_scan_too_large"
    assert read_sizes == [7, 7, 2]


@pytest.mark.parametrize("unreadable", ["absent", "fifo", "would-block"])
def test_file_secret_scan_fails_closed_when_read_cannot_finish(tmp_path, monkeypatch, unreadable):
    path = tmp_path / "notes.txt"
    if unreadable == "fifo":
        if not hasattr(os, "mkfifo"):
            pytest.skip("FIFOs are not supported")
        os.mkfifo(path)
    elif unreadable == "would-block":
        path.touch()

        @contextmanager
        def open_without_data(*args, **kwargs):
            with open(*args, **kwargs) as handle:
                yield SimpleNamespace(fileno=handle.fileno, read=lambda _size: None)

        monkeypatch.setattr(read_policy, "open", open_without_data, raising=False)

    assert read_policy.file_contains_secret(path)


@pytest.mark.parametrize("when", ["before-open", "after-open", "last-pattern", "matching-pattern"])
def test_file_secret_scan_does_not_clear_a_file_at_deadline(tmp_path, monkeypatch, when):
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    path = tmp_path / "notes.txt"
    path.write_text("ordinary text\n")
    expired = when == "before-open"
    read = Mock()
    tracked = Mock(return_value=True)

    class DeadlineExceeded(Exception):
        pass

    def check_deadline():
        if expired:
            raise DeadlineExceeded

    @contextmanager
    def open_file(*args, **kwargs):
        nonlocal expired
        with open(*args, **kwargs) as handle:
            if when == "after-open":
                expired = True
            read.side_effect = handle.read
            yield SimpleNamespace(fileno=handle.fileno, read=read)

    def search(_text):
        nonlocal expired
        expired = True
        return when == "matching-pattern"

    open_mock = Mock(side_effect=open_file)
    monkeypatch.setattr(read_policy, "open", open_mock, raising=False)
    monkeypatch.setattr(read_policy, "_read_secret_patterns", lambda _path: iter([SimpleNamespace(search=search)]))
    monkeypatch.setattr(read_policy, "is_tracked_file_in_current_pr_lease", tracked)

    with pytest.raises(DeadlineExceeded):
        read_policy.protected_read_result_reason(path, check_deadline=check_deadline)

    if when == "before-open":
        open_mock.assert_not_called()
    if when in {"before-open", "after-open"}:
        read.assert_not_called()
    tracked.assert_not_called()


def _require_cultivate_plugin() -> None:
    """Source-path imports do not prove the optional provider is installed."""
    from mimir.plugins.discovery import discover_plugins

    if not any(candidate.name == "cultivate" for candidate in discover_plugins(enable="")):
        pytest.skip("Cultivate plugin entry point is not installed")
    pytest.importorskip("mimir_cultivate")


def _simulate_case_aliases(
    monkeypatch: pytest.MonkeyPatch, *entries: Path,
    resolve_aliases: bool = False, stat_aliases: bool = False,
) -> None:
    """Give selected entries case-insensitive identity, retaining lexical spellings."""
    samefile = Path.samefile
    by_name = {str(entry).casefold(): entry for entry in entries}

    def on_disk(path: Path) -> Path:
        for prefix in (path, *path.parents):
            if (entry := by_name.get(str(prefix).casefold())) is not None:
                return entry / path.relative_to(prefix)
        return path

    def same_inode(path: Path, other: Path) -> bool:
        return samefile(on_disk(path), on_disk(Path(other)))

    monkeypatch.setattr(Path, "samefile", same_inode)
    if stat_aliases:
        stat = Path.stat

        def stat_with_aliases(path: Path, **kwargs):
            return stat(on_disk(path), **kwargs)

        monkeypatch.setattr(Path, "stat", stat_with_aliases)
    if resolve_aliases:
        resolve = Path.resolve

        def resolve_with_aliases(path: Path, *, strict: bool = False) -> Path:
            entry = on_disk(path)
            resolved = resolve(entry, strict=strict)
            # POSIX resolution can keep the caller's spelling when the entry
            # itself is not a symlink, even though strict resolution succeeds.
            return path if resolved == entry else resolved

        monkeypatch.setattr(Path, "resolve", resolve_with_aliases)


@pytest.mark.parametrize("selected", [False, True])
def test_source_only_cultivate_does_not_establish_plugin_availability(
    selected, tmp_path, monkeypatch,
):
    import sys
    from types import ModuleType

    # A poller source loader can make mimir_cultivate importable in a core-only
    # test process without registering its distribution's plugin entry point.
    source_only = ModuleType("mimir_cultivate")
    monkeypatch.setitem(sys.modules, "mimir_cultivate", source_only)
    monkeypatch.setattr("mimir.plugins.discovery.metadata.entry_points", lambda *, group: ())
    assert pytest.importorskip("mimir_cultivate") is source_only
    if selected:
        with pytest.raises(pytest.skip.Exception, match="plugin entry point is not installed"):
            test_derived_lease_read_root_is_coding_only(True, tmp_path, monkeypatch)
    else:
        test_derived_lease_read_root_is_coding_only(False, tmp_path, monkeypatch)


def test_missing_channel_note_is_only_own_channel_and_cannot_escape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    home = tmp_path / "home"
    own = home / "memory" / "channels" / "scheduler:heartbeat"
    own.mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = SimpleNamespace(channel_id="scheduler:heartbeat", service_authority=None)
    assert is_memory_read_path_allowed(own / "missing.md", auth)
    assert not is_memory_read_path_allowed(
        home / "memory" / "channels" / "other" / "missing.md", auth,
    )
    outside = tmp_path / "outside"
    outside.mkdir()
    (own / "escape").symlink_to(outside, target_is_directory=True)
    assert not is_memory_read_path_allowed(own / "escape" / "missing.md", auth)
    # A link from elsewhere is judged by where it leads.
    (home / "state").mkdir()
    (home / "state" / "alias").symlink_to(home / "memory", target_is_directory=True)
    assert is_memory_read_path_allowed(home / "state" / "alias" / "missing.md", auth)
    assert not is_memory_read_path_allowed(
        home / "state" / "alias" / "channels" / "other" / "missing.md", auth,
    )
    # memory/ itself may be a link.
    (home / "memory").rename(tmp_path / "moved")
    (home / "memory").symlink_to(tmp_path / "moved", target_is_directory=True)
    assert is_memory_read_path_allowed(own / "missing.md", auth)


def _scheduled_tick(home: Path, name: str = "reflect"):
    """Return the event that the real scheduler enqueues for one job."""
    import asyncio

    from mimir.scheduler import Scheduler, SchedulerJob

    events = []

    async def enqueue(event):
        events.append(event)
        return True

    scheduler = Scheduler(home / "scheduler.yaml", enqueue, home=home)
    asyncio.run(scheduler._fire(job=SchedulerJob(name=name, prompt="go", cron="0 9 * * 0")))
    return events[0]


def _heartbeat(home: Path):
    from mimir.access_control import builtin_trigger_service_principal
    from mimir.models import AgentEvent

    service = builtin_trigger_service_principal("heartbeat", home)
    return AgentEvent(
        trigger="scheduled_tick", channel_id="scheduler:heartbeat", content="go",
        service_principal=service.canonical, service_authority=service,
    )


@pytest.mark.parametrize("folder", ["state", "memory/channels/scheduler:heartbeat"])
def test_service_read_authorization_refuses_file_too_large_for_secret_scan(tmp_path, monkeypatch, folder):
    from mimir.access_control import _trigger_service_read_target_is_allowed, create_auth_context

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", 16)
    directory = tmp_path / folder
    directory.mkdir(parents=True)
    path = directory / "note.txt"
    event = _heartbeat(tmp_path)
    auth = create_auth_context(event, enforce=True)

    def allowed():
        return _trigger_service_read_target_is_allowed(
            event.service_authority, "read_file", {"file_path": str(path)}, auth_context=auth,
        )

    path.write_bytes(b"ordinary note")
    assert allowed()
    path.write_bytes(b"ordinary note" * 2)
    assert not allowed()


def _github_poller(home: Path):
    from mimir.access_control import (
        CapabilityTier,
        build_trigger_service_principal,
        selected_policy_registry,
    )
    from mimir.models import AgentEvent

    service = build_trigger_service_principal(
        canonical="poller:github", trigger="poller", profile="github",
        tier=CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=tuple(selected_policy_registry().authority_profiles["github"]),
        creation_path="tests",
    )
    return AgentEvent(
        trigger="poller", channel_id="poller:github", content="go",
        service_principal=service.canonical, service_authority=service,
    )


def _upgrade(home: Path):
    from mimir.access_control import get_service_principal
    from mimir.models import AgentEvent

    service = get_service_principal("upgrade")
    return AgentEvent(
        trigger="upgrade", channel_id="upgrade", content="go",
        service_principal=service.canonical, service_authority=service,
    )


def _file_tools(
    home: Path, event, *, enforce: bool, external_roots: dict[str, Path] | None = None,
    resolver=None,
):
    """Call the live file tools behind the live tool gate, as one turn does.

    ``external_roots`` maps a mount point to the folder that stands in for it.
    """
    import time

    from langchain.agents.middleware import ToolCallRequest
    from langchain_core.messages import ToolMessage
    from langgraph.prebuilt import ToolRuntime

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.agent import _initialize_ifc_labels
    from mimir.models import TurnContext
    from mimir.readonly_backend import (
        FileToolRouter,
        MimirFilesystemMiddleware,
        WriteGuardBackend,
        build_file_tool_routes,
    )
    from mimir.tools.budget_gate import BudgetGateMiddleware

    labels = _initialize_ifc_labels(event)
    auth = create_auth_context(event, resolver, enforce=enforce, ifc_labels=labels)
    turn = TurnContext(
        turn_id="t-files", session_id=event.channel_id, trigger=event.trigger,
        channel_id=event.channel_id, started_at=time.monotonic(), tool_call_budget=1000,
    )
    turn.auth_context, turn.ifc_labels = auth, labels
    backend = WriteGuardBackend(home, ["memory"], guard_outside_root=True)
    if external_roots:
        backend = FileToolRouter(default=backend, routes={
            f"{mount}/": next(iter(build_file_tool_routes([(str(folder), "rw")]).values()))
            for mount, folder in external_roots.items()
        })
    tools = {tool.name: tool for tool in MimirFilesystemMiddleware(backend=backend).tools}
    gate = BudgetGateMiddleware()

    def call(name: str, **arguments) -> str:
        runtime = ToolRuntime(
            state={}, context=auth, config={}, stream_writer=lambda _: None,
            tool_call_id=name, store=None,
        )

        def run(request):
            result = tools[name].invoke({**request.tool_call["args"], "runtime": runtime})
            return result if isinstance(result, ToolMessage) else ToolMessage(
                content=str(result), tool_call_id=name,
            )

        token = set_current_turn(turn)
        try:
            return str(gate.wrap_tool_call(ToolCallRequest(
                tool_call={"name": name, "args": arguments, "id": name, "type": "tool_call"},
                tool=tools[name], state={}, runtime=runtime,
            ), run).content)
        finally:
            reset_current_turn(token)

    return call


def _read_answers(call, path: str) -> dict[str, str]:
    return {
        "read_file": call("read_file", file_path=path),
        "ls": call("ls", path=path),
        "glob": call("glob", pattern="*", path=path),
        "grep": call("grep", pattern="needle", path=path),
    }


def _not_found(path: str) -> dict[str, str]:
    return {
        "read_file": f"Error: File '{path}' not found",
        "ls": f"Error: Directory '{path}' not found or not a directory",
        "glob": "No files found",
        "grep": "No matches found",
    }


@pytest.mark.parametrize("enforce", [False, True])
def test_reflection_drains_the_inbox_on_a_home_without_an_archive(
    enforce, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    inbox = home / "memory" / "learnings-inbox"
    inbox.mkdir(parents=True)
    note = "What I noticed: x\nSource: turn-1\n"
    (inbox / "note.md").write_text(note, encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    call = _file_tools(home, _scheduled_tick(home), enforce=enforce)
    source = "/memory/learnings-inbox/note.md"
    archive = "/memory/learnings-inbox/archive/note.md"
    receipt = f"<!-- learnings-inbox: reviewed -->\narchive: {archive}\ndisposition: drop\n"

    assert source in call("glob", pattern="memory/learnings-inbox/*.md")
    assert "What I noticed: x" in call("read_file", file_path=source)
    assert call("read_file", file_path="/memory/learnings-pending.md") == (
        "Error: File '/memory/learnings-pending.md' not found"
    )
    assert call("ls", path="/memory/learnings-inbox/archive") == (
        "Error: Directory '/memory/learnings-inbox/archive' not found or not a directory"
    )
    assert call("read_file", file_path=archive) == f"Error: File '{archive}' not found"
    call("write_file", file_path="/memory/learnings-pending.md", content="# Learnings Pending\n")
    call("write_file", file_path=archive, content=note)
    assert "What I noticed: x" in call("read_file", file_path=archive)
    call("edit_file", file_path=source, old_string=note, new_string=receipt)

    assert (home / "memory" / "learnings-pending.md").read_text() == "# Learnings Pending\n"
    assert (inbox / "archive" / "note.md").read_text() == note
    assert (inbox / "note.md").read_text() == receipt


@pytest.mark.parametrize("enforce", [False, True])
@pytest.mark.parametrize("path", [
    "/memory/gone.md",
    "/memory/no-folder/deeper/gone.md",
    "/memory/file.md/gone.md",
    "/memory/channels/other/gone.md",
    "/memory/link/gone.md",
    "/state/to-memory/gone.md",
])
def test_scheduled_tick_is_told_that_a_readable_memory_path_is_missing(
    enforce, path, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    (home / "memory" / "channels" / "other").mkdir(parents=True)
    (home / "memory" / "file.md").write_text("text\n", encoding="utf-8")
    (home / "memory" / "link").symlink_to(home / "memory" / "channels" / "other")
    (home / "state").mkdir()
    (home / "state" / "to-memory").symlink_to(home / "memory")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    call = _file_tools(home, _scheduled_tick(home), enforce=enforce)

    for spelling in (path, path[1:], str(home) + path):
        assert _read_answers(call, spelling) == _not_found("/" + spelling.lstrip("/"))


@pytest.mark.parametrize("enforce", [False, True])
@pytest.mark.parametrize("path", [
    "/memory/gone.md", "/memory/no-folder/gone.md", "/memory/file.md/gone.md",
    "/memory/file.md/deeper/gone.md", "/memory/channels/poller:github/gone.md",
])
def test_github_turn_is_told_that_a_readable_memory_path_is_missing(
    enforce, path, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    (home / "memory").mkdir(parents=True)
    (home / "memory" / "file.md").write_text("text\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    call = _file_tools(home, _github_poller(home), enforce=enforce)
    assert _read_answers(call, path) == _not_found(path)


@pytest.mark.parametrize("directory", ["repo-test-logs", "ci-job-logs", "worklink/transcripts"])
@pytest.mark.parametrize("upper_state", [False, True], ids=["state", "STATE"])
@pytest.mark.parametrize("upper_directory", [False, True], ids=["exact-root", "aliased-root"])
def test_service_reserved_logs_are_withheld_through_case_aliases(
    tmp_path, monkeypatch, middleware_event_logger, directory, upper_state, upper_directory,
):
    from mimir.access_control import _service_shell_read_operand_refusal, create_auth_context

    home = tmp_path.resolve() / "home"
    state = home / ("STATE" if upper_state else "state")
    reserved = state / (directory.upper() if upper_directory else directory)
    reserved.mkdir(parents=True)
    _simulate_case_aliases(monkeypatch, state, reserved, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    private = reserved / "private.log"
    private.write_text("needle: withheld diagnostic\n", encoding="utf-8")
    public = state / "public.log"
    public.write_text("needle: ordinary state\n", encoding="utf-8")
    into_reserved = state / "inbound.log"
    into_reserved.symlink_to(private)
    memory = home / "memory" / "public.md"
    memory.parent.mkdir()
    memory.write_text("needle: ordinary memory\n", encoding="utf-8")
    out_of_reserved = reserved / "outbound.log"
    out_of_reserved.symlink_to(memory)

    event = _github_poller(home)
    auth = create_auth_context(event, enforce=True)
    call = _file_tools(home, event, enforce=True)
    shadow_call = _file_tools(home, event, enforce=False)

    def cat_refusal(path):
        return _service_shell_read_operand_refusal(
            event.service_authority, ["cat", str(path)], auth_context=auth, read_cwd=home,
        )

    contents = call("grep", path=f"/{state.name}", pattern="needle")
    assert f"/{state.name}/public.log" in contents
    for path in (private, into_reserved, out_of_reserved):
        virtual = "/" + path.relative_to(home).as_posix()
        read = call("read_file", file_path=virtual)
        grep = call("grep", path=virtual, pattern="needle")
        assert "denied" in read or "refused" in read, read
        assert grep == "No matches found" or "denied" in grep or "refused" in grep, grep
        assert "needle:" not in shadow_call("read_file", file_path=virtual)
        shadow_grep = shadow_call("grep", path=virtual, pattern="needle")
        assert shadow_grep == "No matches found" or any(
            word in shadow_grep for word in ("denied", "refused")
        ), shadow_grep
        assert path.name not in contents
        assert cat_refusal(path) == "a filesystem operand is outside the read roots or withheld"
    assert "ordinary state" in call("read_file", file_path=f"/{state.name}/public.log")
    assert "ordinary memory" in call("read_file", file_path="/memory/public.md")
    assert cat_refusal(public) is None


def test_service_ls_omits_reserved_log_even_when_its_contents_are_readable(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from mimir import ci_job_logs, read_policy
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    log = home / ci_job_logs.LOG_ROOT / "diagnostic.log"
    log.parent.mkdir(parents=True)
    log.write_text("ordinary diagnostic\n", encoding="utf-8")
    memory = home / "memory"
    memory.mkdir()
    (memory / "note.md").write_text("ordinary note\n", encoding="utf-8")
    alias = memory / log.name
    alias.symlink_to(log)
    # Keep the per-file grant positive to isolate the listing restriction.
    lease = object()
    monkeypatch.setattr(
        ci_job_logs, "ci_job_log_lease",
        lambda path, auth, *, home=None: lease if path in (log, alias) else None,
    )
    denials = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denials)
    auth = create_auth_context(_github_poller(home), enforce=True)
    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
    token = set_current_turn(SimpleNamespace(turn_id="reserved-log-ls", auth_context=auth))
    try:
        assert read_policy.protected_read_result_reason(log) is None
        result = backend.ls("/memory")
    finally:
        reset_current_turn(token)

    assert result.error is None
    assert [entry["path"] for entry in result.entries] == ["/memory/note.md"]
    denials.assert_called_once_with("ls", str(log), "service_scoped_read_boundary")


def test_service_glob_withholds_secret_bearing_file(tmp_path, monkeypatch, middleware_event_logger):
    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    memory = home / "memory"
    memory.mkdir()
    (memory / "note.md").write_text("ordinary note\n", encoding="utf-8")
    (memory / "draft.md").write_text("ghp_" + "a" * 30 + "\n", encoding="utf-8")
    call = _file_tools(home, _heartbeat(home), enforce=True)

    result = call("glob", pattern="*.md", path="/memory")

    assert "/memory/note.md" in result
    assert "draft.md" not in result


def test_heartbeat_glob_counts_stat_calls(tmp_path, monkeypatch):
    from threading import get_ident
    from types import SimpleNamespace
    from unittest.mock import Mock

    from mimir import access_control, read_policy
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    home = tmp_path.resolve() / "home"
    folder = home / "state" / Path(*(f"nested-{index}" for index in range(16)))
    folder.mkdir(parents=True)
    (home / ".mimir").mkdir()
    (home / "memory").mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    names = [f"note-{index:03d}.txt" for index in range(24)]
    for name in names:
        (folder / name).write_text("ordinary note\n")
    auth = access_control.create_auth_context(_heartbeat(home), enforce=True)
    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True, glob_timeout_seconds=60)
    virtual = "/" + folder.relative_to(home).as_posix()
    counts = {"stat": 0, "lstat": 0}
    caller = get_ident()

    def count_calls(name):
        original = getattr(os, name)

        def counted(path, *args, **kwargs):
            # Include resolves above home, missing roots and the backend's
            # provenance checks. Ignore unrelated background threads.
            if get_ident() == caller:
                counts[name] += 1
            return original(path, *args, **kwargs)

        return counted

    token = set_current_turn(SimpleNamespace(
        turn_id="heartbeat-glob", auth_context=auth,
        turn_scratch_path=access_control.ensure_turn_scratch(home, "heartbeat-glob"),
    ))
    load_home = Mock(wraps=read_policy._load_mimir_home)
    load_roots = Mock(wraps=access_control.service_filesystem_read_roots)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(read_policy, "_load_mimir_home", load_home)
            patch.setattr(access_control, "service_filesystem_read_roots", load_roots)
            patch.setattr(os, "stat", count_calls("stat"))
            patch.setattr(os, "lstat", count_calls("lstat"))
            result = backend.glob("*.txt", path=virtual)
    finally:
        reset_current_turn(token)

    assert result.error is None
    assert result.truncated is False
    assert [entry["path"] for entry in result.matches] == [f"{virtual}/{name}" for name in names]
    load_home.assert_called_once()
    load_roots.assert_called_once()
    # At most a tenth of the calls per file in the reported heartbeat turn.
    per_file = {name: (count + len(names) - 1) // len(names) for name, count in counts.items()}
    assert per_file["stat"] <= 310 and per_file["lstat"] <= 280, per_file


def test_narrow_heartbeat_glob_skips_policy_for_nonmatching_files(tmp_path, monkeypatch):
    from collections import Counter
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    home = tmp_path.resolve()
    folder = home / "state" / "notes"
    nested = folder / "nested" / "notes"
    nested.mkdir(parents=True)
    main_note = folder / "main.txt"
    nested_note = nested / "child.txt"
    main_note.touch()
    nested_note.touch()
    alias = folder / "alias.bin"
    alias.symlink_to(main_note)
    for index in range(500):
        (folder / f"unused-{index:03d}.bin").touch()
    (nested / "unused.bin").touch()

    monkeypatch.setenv("MIMIR_HOME", str(home))
    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True, glob_timeout_seconds=8)
    checked = Counter()
    original = backend._is_excluded
    scandir = os.scandir

    def check_policy(path, **kwargs):
        checked[path] += 1
        return original(path, **kwargs)

    def check_before_entering(path):
        if path in (nested.parent, nested):
            assert checked[path] == 1
        return scandir(path)

    monkeypatch.setattr("mimir.readonly_backend.time", SimpleNamespace(monotonic=lambda: 100 + checked.total()))
    monkeypatch.setattr(backend, "_is_excluded", check_policy)
    monkeypatch.setattr(os, "scandir", check_before_entering)
    auth = create_auth_context(_heartbeat(home), enforce=True)
    token = set_current_turn(SimpleNamespace(turn_id="narrow-heartbeat-glob", auth_context=auth))
    try:
        result = backend.glob("notes/*.txt", path="/state/notes")
    finally:
        reset_current_turn(token)

    assert result.error is None
    assert not result.truncated
    assert [entry["path"] for entry in result.matches] == ["/state/notes/main.txt", "/state/notes/nested/notes/child.txt"]
    assert checked == {alias: 1, main_note: 2, nested.parent: 1, nested: 1, nested_note: 2}


@pytest.mark.parametrize("during_check", [False, True], ids=["between-files", "during-check"])
def test_glob_checks_a_retargeted_link_again(tmp_path, monkeypatch, during_check):
    from types import SimpleNamespace

    from mimir import read_policy
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    home = tmp_path.resolve()
    folder = home / "state" / "notes"
    folder.mkdir(parents=True)
    first = folder / "a.txt"
    first.write_text("ordinary note\n")
    link = folder / "b.txt"
    link.symlink_to(first)
    private = home / "state" / "credentials" / "data.txt"
    private.parent.mkdir()
    private.write_text("operator data\n")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
    auth = create_auth_context(_heartbeat(home), enforce=True)
    original = read_policy._file_secret_denial_reason

    def retarget_after_check(path, **kwargs):
        checked = original(path, **kwargs)
        if path == (link if during_check else first):
            link.unlink()
            link.symlink_to(private)
        return checked

    monkeypatch.setattr(read_policy, "_file_secret_denial_reason", retarget_after_check)
    token = set_current_turn(SimpleNamespace(turn_id="glob-retarget", auth_context=auth))
    try:
        result = backend.glob("*.txt", path="/state/notes")
    finally:
        reset_current_turn(token)

    assert link.resolve() == private
    assert result.error is None
    assert [entry["path"] for entry in result.matches] == ["/state/notes/a.txt"]


@pytest.mark.parametrize("stamp_error", [False, True], ids=["changed", "unverifiable"])
def test_glob_rechecks_service_root_after_retarget_and_between_calls(tmp_path, monkeypatch, stamp_error):
    from dataclasses import replace
    from types import SimpleNamespace

    from mimir import read_policy
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    home = tmp_path.resolve()
    state = home / "state"
    state.mkdir()
    first = state / "a.txt"
    first.write_text("ordinary note\n")
    shared = home / "scratch"
    shared.mkdir()
    private = shared / "b.txt"
    private.write_text("outside the turn's private scratch\n")
    link = state / "b.txt"
    link.symlink_to(first)
    grant = home / "operator-read-root"
    grant.symlink_to(state, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
    auth = create_auth_context(_heartbeat(home), enforce=True)
    auth = replace(auth, service_authority=replace(
        auth.service_authority, filesystem_read_roots=(str(grant),),
    ))
    original = read_policy._file_secret_denial_reason
    stat = Path.stat
    retargeted = False

    def retarget_after_check(path, **kwargs):
        nonlocal retargeted
        if path == first and not retargeted:
            grant.unlink()
            grant.symlink_to(shared, target_is_directory=True)
            link.unlink()
            link.symlink_to(private)
            retargeted = True
        return original(path, **kwargs)

    def stat_route(path, **kwargs):
        if retargeted and path == shared / "turns" and kwargs.get("follow_symlinks") is False:
            raise OSError(errno.EIO, "cannot verify scratch route")
        return stat(path, **kwargs)

    monkeypatch.setattr(read_policy, "_file_secret_denial_reason", retarget_after_check)
    if stamp_error:
        monkeypatch.setattr(Path, "stat", stat_route)
    token = set_current_turn(SimpleNamespace(turn_id="glob-root-retarget", auth_context=auth))
    try:
        result = backend.glob("*.txt", path="/state")
        assert result.error is None
        assert [entry["path"] for entry in result.matches] == ["/state/a.txt"]

        # A new turn can explicitly grant a narrower directory. It must not
        # inherit either the earlier turn's roots or its filtering decision.
        narrowed = shared / "allowed"
        narrowed.mkdir()
        private.rename(narrowed / private.name)
        link.unlink()
        link.symlink_to(narrowed / private.name)
        next_auth = replace(auth, service_authority=replace(
            auth.service_authority, filesystem_read_roots=(str(narrowed),),
        ))
        next_token = set_current_turn(SimpleNamespace(turn_id="glob-next", auth_context=next_auth))
        try:
            result = backend.glob("*.txt", path="/state")
        finally:
            reset_current_turn(next_token)
        assert result.error is None
        assert [entry["path"] for entry in result.matches] == ["/state/a.txt", "/state/b.txt"]
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize(("tool", "denial_reason"), [
    pytest.param("ls", "protected_name_match", id="ls"),
    pytest.param("grep", "protected_name_match", id="grep"),
    pytest.param("glob", "protected_name_match", id="glob"),
    pytest.param("glob", "service_scoped_read_boundary", id="glob-service-scope"),
])
def test_discovered_protected_name_link_is_withheld_before_reading(
    tmp_path, monkeypatch, tool, denial_reason,
):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from mimir import read_policy
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.readonly_backend import MimirFilesystemMiddleware, _RootAwareFilesystemBackend

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    folder = home / "memory" / "folder"
    folder.mkdir(parents=True)
    # A link crossing the GitHub turn's lexical memory root gets a scope notice.
    # A name-only denial is intentionally silent.
    scoped = denial_reason == "service_scoped_read_boundary"
    target = home / "state" / "note.md" if scoped else folder.parent / "note.md"
    target.parent.mkdir(exist_ok=True)
    target.write_text("needle\ncontext\n", encoding="utf-8")
    alias = folder / "secrets"
    alias.symlink_to(target)

    backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
    # Exercise entry verification independently of the traversal prefilter.
    monkeypatch.setattr(read_policy, "protected_read_denial_reason", lambda *args, **kwargs: None)
    read_result = Mock(wraps=read_policy.protected_read_result_reason)
    monkeypatch.setattr(read_policy, "protected_read_result_reason", read_result)
    read_grep = Mock(wraps=backend._read_grep_file)
    monkeypatch.setattr(backend, "_read_grep_file", read_grep)
    denials = Mock()
    monkeypatch.setattr(read_policy, "emit_hard_read_denial", denials)
    event = _github_poller(home) if scoped else _heartbeat(home)
    auth = create_auth_context(event, enforce=True)
    path = "/memory/folder"
    token = set_current_turn(SimpleNamespace(turn_id="protected-name-link", auth_context=auth))
    try:
        if tool == "ls":
            result = backend.ls(path)
            assert result.error is None
            assert not result.entries
        elif tool == "grep":
            result = backend.grep("needle", path, after_context=1)
            assert result.error is None
            assert not result.matches
        else:
            glob = MimirFilesystemMiddleware(backend=backend)._create_glob_tool()
            message = glob.func(
                pattern="*", path=path, runtime=SimpleNamespace(tool_call_id="protected-name-glob"),
            )
            assert message.status == "success"
            assert alias.name not in message.content
            if scoped:
                assert message.content.startswith("No files found")
                assert "read policy withheld 1 entry (service_scoped_read_boundary)" in message.content
            else:
                assert message.content == "No files found"
    finally:
        reset_current_turn(token)

    assert all(call.args[0] == folder for call in read_result.call_args_list)
    read_grep.assert_not_called()
    denials.assert_called_once_with(tool, str(alias), denial_reason)


@pytest.mark.parametrize("turn", [_scheduled_tick, _heartbeat, _upgrade])
@pytest.mark.parametrize(("state_name", "ci_name"), [
    ("state", "ci-job-logs"),
    ("STATE", "ci-job-logs"),
    ("ſtate", "ci-job-logs"),
    ("state", "CI-JOB-LOGS"),
])
def test_non_github_reserved_log_collections_and_shell_keep_existing_policy(
    tmp_path, monkeypatch, middleware_event_logger, turn, state_name, ci_name,
):
    from types import SimpleNamespace

    from mimir.access_control import _service_shell_read_operand_refusal, create_auth_context
    from mimir.ci_job_logs import publish_ci_job_log

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    event = turn(home)
    auth = create_auth_context(event, enforce=True)
    call = _file_tools(home, event, enforce=True)

    def shell_refusal(*argv):
        return _service_shell_read_operand_refusal(
            event.service_authority, list(argv), auth_context=auth, read_cwd=home,
        )

    ordinary_roots = ("repo-test-logs", "worklink/transcripts")
    for root in ordinary_roots:
        virtual = f"/state/{root}/diagnostic.log"
        log = home / virtual.lstrip("/")
        log.parent.mkdir(parents=True)
        log.write_text("needle: ordinary diagnostic\n", encoding="utf-8")
        assert virtual in call("ls", path=str(Path(virtual).parent))
        assert "ordinary diagnostic" in call("read_file", file_path=virtual)
        assert virtual in call("grep", path="/state", pattern="needle")
        assert virtual in call("glob", path="/state", pattern="*.log")
    assert shell_refusal("rg", "--no-config", "needle", "state") is None

    scope = SimpleNamespace(canonical_repo="owner/repo", pr_number=17, observed_head_sha="a" * 40)
    virtual = publish_ci_job_log(home, scope, b"needle: CI diagnostic\n")
    assert virtual is not None
    published = home / virtual.lstrip("/")
    assert "/state/ci-job-logs" in call("ls", path="/state")
    for tool, pattern in (("grep", "needle"), ("glob", "*.log")):
        assert virtual in call(tool, path="/state", pattern=pattern)

    state = home / state_name
    ci_root = state / ci_name
    # Put the alias spellings on disk so the recursive walk uses real scandir
    # entries even on case-sensitive hosts. The intermediate names also work
    # on filesystems where a case-only rename would keep the original spelling.
    if state_name != "state":
        (home / "state").rename(home / "moved-state").rename(state)
    if ci_name != published.parent.name:
        (state / published.parent.name).rename(state / "moved-logs").rename(ci_root)
    _simulate_case_aliases(monkeypatch, state, ci_root, resolve_aliases=True, stat_aliases=True)

    ci = ci_root / published.name
    refused = "a filesystem operand is outside the read roots or withheld"
    assert shell_refusal("cat", str(ci)) == refused
    assert shell_refusal("grep", "-r", "needle", str(ci_root)) == refused
    assert shell_refusal("grep", "-r", "needle", str(state)) == (
        f"recursive read preflight withheld {ci_root}"
    )
    for root in ordinary_roots:
        ordinary = state / root
        assert shell_refusal("cat", str(ordinary / "diagnostic.log")) is None
        assert shell_refusal("grep", "-r", "needle", str(ordinary)) is None

    inbound = state / "inbound.log"
    inbound.symlink_to(ci)
    assert shell_refusal("cat", str(inbound)) == refused
    outbound = ci_root / "outbound.log"
    outbound.symlink_to(state / ordinary_roots[0] / "diagnostic.log")
    assert shell_refusal("cat", str(outbound)) == refused


def test_heartbeat_shell_refuses_ci_log_on_identity_lookup_error(tmp_path, monkeypatch):
    from mimir.access_control import _service_shell_read_operand_refusal, create_auth_context

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    reserved = home / "state" / "ci-job-logs"
    alias = reserved.with_name("CI-JOB-LOGS")
    # Keep the operand resolvable so shell preflight reaches the identity lookup.
    alias.mkdir(parents=True)
    log = alias / "diagnostic.log"
    log.write_text("CI diagnostic\n", encoding="utf-8")
    event = _heartbeat(home)
    auth = create_auth_context(event, enforce=True)
    samefile = Path.samefile
    lookup_failed = False

    def broken_lookup(path, other):
        nonlocal lookup_failed
        if path == alias and other == reserved:
            lookup_failed = True
            raise OSError(errno.EIO, "cannot verify CI-log directory identity")
        return samefile(path, other)

    monkeypatch.setattr(Path, "samefile", broken_lookup)
    assert _service_shell_read_operand_refusal(
        event.service_authority, ["cat", str(log.relative_to(home))],
        auth_context=auth, read_cwd=home,
    ) == "a filesystem operand is outside the read roots or withheld"
    assert lookup_failed


@pytest.mark.parametrize("names", [
    ("repo-test-logs", "REPO-TEST-LOGS"),
    ("caf\u00e9-logs", "CAFE\u0301-LOGS"),
])
def test_reserved_read_roots_fall_back_to_spelling_only_for_unavailable_names(
    tmp_path, monkeypatch, names,
):
    from mimir.read_policy import _matches_reserved_root

    state = tmp_path / "STATE"
    state.mkdir()
    _simulate_case_aliases(monkeypatch, state, resolve_aliases=True)
    reserved = tmp_path / "state" / names[0]
    alias = state / names[1]
    assert _matches_reserved_root(alias / "missing.log", reserved)
    assert not _matches_reserved_root(state / "repo-test-other" / "missing.log", reserved)

    # Distinct live directory entries do not become aliases by spelling alone.
    actual_reserved = state / reserved.name
    actual_reserved.mkdir()
    if not alias.exists():
        alias.mkdir()
        assert not _matches_reserved_root(alias / "existing.log", reserved)


@pytest.mark.parametrize(("link_path", "log_subdir"), [
    ("state/repo-test-logs", "."),
    ("state/ci-job-logs", "."),
    ("state/worklink/transcripts", "."),
    ("state", "repo-test-logs"),
    ("state", "ci-job-logs"),
    ("state", "worklink/transcripts"),
    ("state/worklink", "transcripts"),
])
def test_github_reservation_precedes_general_roots_on_both_routes(
    tmp_path, monkeypatch, link_path, log_subdir,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.read_policy import is_current_service_scoped_read_path

    home = tmp_path.resolve() / "home"
    link = home / link_path
    link.parent.mkdir(parents=True)
    # A same-depth target could match by prefix identity even without resolving state.
    target = home.parent / "configured-root" / "a" / "b" / "c" / "d" / "diagnostics"
    log = target / log_subdir / "withheld.log"
    log.parent.mkdir(parents=True)
    link.symlink_to(target, target_is_directory=True)
    log.write_text("private diagnostic")
    ordinary = target.parent / "ordinary.log"
    ordinary.write_text("ordinary diagnostic")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(
        "mimir.access_control.service_filesystem_read_roots",
        lambda *_args, **_kwargs: (home / "state", target.parent),
    )
    auth = create_auth_context(_github_poller(home), enforce=True)
    token = set_current_turn(SimpleNamespace(auth_context=auth, turn_id="reserved-log-route"))
    try:
        assert is_current_service_scoped_read_path(ordinary)
        assert not is_current_service_scoped_read_path(link / log_subdir / log.name)
        assert not is_current_service_scoped_read_path(log)
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("change", ["linked-root", "scratch-link", "scratch-refused"])
def test_glob_service_roots_follow_changes_within_one_call(tmp_path, monkeypatch, change):
    from dataclasses import replace
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context, ensure_turn_scratch
    from mimir.read_policy import _is_service_scoped_read_path, glob_read_policy_scope

    home = tmp_path.resolve()
    (home / "allowed").mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    own = ensure_turn_scratch(home, "glob-roots")
    turns = own.parent
    # The configured root is a link to a link, so its own entry never changes.
    middle = home / "middle"
    middle.symlink_to(home / "allowed", target_is_directory=True)
    grant = home / "grant"
    grant.symlink_to(middle, target_is_directory=True)
    auth = create_auth_context(_heartbeat(home), enforce=True)
    auth = replace(auth, service_authority=replace(
        auth.service_authority, filesystem_read_roots=(str(grant),),
    ))
    other = turns / "other-turn"
    other.mkdir()
    (other / "note.txt").touch()
    (own / "note.txt").touch()
    turn = SimpleNamespace(turn_id="glob-roots", auth_context=auth, turn_scratch_path=own)
    token = set_current_turn(turn)

    def allowed(path):
        return _is_service_scoped_read_path(path, auth, resolved=path)

    try:
        with glob_read_policy_scope():
            assert allowed(own / "note.txt")
            assert not allowed(other / "note.txt")
            if change == "linked-root":
                middle.unlink()
                middle.symlink_to(home / "scratch", target_is_directory=True)
            elif change == "scratch-link":
                own.rename(home / "moved")
                own.symlink_to(other, target_is_directory=True)
            else:
                turn.turn_scratch_path = None
                assert not allowed(own / "note.txt")
            assert not allowed(other / "note.txt")
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("moves", [1, 2])
def test_glob_judges_a_link_updated_during_its_check_once_more(tmp_path, monkeypatch, moves):
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    monkeypatch.delenv("MIMIR_HOME", raising=False)
    root = tmp_path.resolve()
    targets = [root / f"{index}.data" for index in range(3)]
    for target in targets:
        target.touch()
    link = root / "latest.txt"
    link.symlink_to(targets[0])
    backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
    check = backend._check_lexical_read_boundary
    judged = []

    def move_after_check(candidate, target):
        check(candidate, target)
        if candidate != link:
            return
        judged.append(target)
        if len(judged) <= moves:
            link.unlink()
            link.symlink_to(targets[len(judged)])

    monkeypatch.setattr(backend, "_check_lexical_read_boundary", move_after_check)
    result = backend.glob("latest.txt", path="/")

    assert judged == targets[:2]
    assert [entry["path"] for entry in result.matches] == (["/latest.txt"] if moves == 1 else [])


@pytest.mark.parametrize("inside_home", [False, True])
def test_glob_notices_a_moved_parent_of_a_service_root(tmp_path, monkeypatch, inside_home):
    from dataclasses import replace
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.read_policy import _service_read_routes, glob_read_policy_scope

    base = tmp_path.resolve()
    home = base / "home"
    home.mkdir()
    root = (home if inside_home else base) / "ext" / "a" / "p"
    root.mkdir(parents=True)
    moved = base / "q" / "r" / "s"
    moved.mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(_heartbeat(home), enforce=True)
    auth = replace(auth, service_authority=replace(
        auth.service_authority, filesystem_read_roots=(str(root),),
    ))
    token = set_current_turn(SimpleNamespace(turn_id="glob-moved-parent", auth_context=auth))
    try:
        with glob_read_policy_scope():
            roots, resolve_root = _service_read_routes(auth)
            assert root in roots
            assert resolve_root(root) == root
            root.parent.rename(moved / "a")
            root.parent.symlink_to(moved / "a", target_is_directory=True)
            assert resolve_root(root) == moved / "a" / "p"
    finally:
        reset_current_turn(token)


def test_glob_omits_links_to_directories(tmp_path, monkeypatch):
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    monkeypatch.delenv("MIMIR_HOME", raising=False)
    root = tmp_path.resolve()
    (root / "folder").mkdir()
    (root / "file.txt").touch()
    (root / "folder.txt").symlink_to(root / "folder", target_is_directory=True)

    result = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True).glob("*.txt", path="/")

    assert [entry["path"] for entry in result.matches] == ["/file.txt"]


@pytest.mark.parametrize("case", ["hardlink", "descendant", "unverifiable"])
def test_glob_model_guard_checks_live_targets(tmp_path, monkeypatch, case):
    from mimir.read_policy import glob_read_policy_scope, is_model_read_path_protected

    home = tmp_path.resolve()
    outbox = home / "state" / "social-outbox"
    nested = outbox / "nested"
    nested.mkdir(parents=True)
    plain = home / "state" / "plain.txt"
    plain.write_text("ordinary text\n")
    published = nested / "protected.txt"
    monkeypatch.setenv("MIMIR_HOME", str(home))
    stat = Path.stat

    with glob_read_policy_scope():
        assert not is_model_read_path_protected(plain)
        if case == "hardlink":
            os.link(plain, published)
            assert is_model_read_path_protected(plain)
            published.unlink()
            assert not is_model_read_path_protected(plain)
        elif case == "descendant":
            assert is_model_read_path_protected(nested)
        else:
            def fail_on_protected_lookup(path, **kwargs):
                if path == outbox:
                    raise PermissionError("cannot verify protected directory")
                return stat(path, **kwargs)

            monkeypatch.setattr(Path, "stat", fail_on_protected_lookup)
            assert is_model_read_path_protected(plain)


def test_glob_resolved_artifact_root_is_rechecked_after_a_rename(tmp_path, monkeypatch):
    from mimir.read_policy import (
        framework_large_tool_results_root,
        glob_read_policy_scope,
        is_large_tool_results_path,
    )

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    artifacts = framework_large_tool_results_root(home)
    artifacts.mkdir(parents=True)
    note = artifacts / "tool.txt"
    note.touch()
    relocated = home / "relocated"
    with glob_read_policy_scope():
        assert is_large_tool_results_path(note, resolved=note)
        artifacts.rename(relocated)
        artifacts.symlink_to(relocated, target_is_directory=True)
        moved_note = relocated / note.name
        assert is_large_tool_results_path(moved_note, resolved=moved_note)


def test_glob_does_not_keep_an_inactive_proposal_grant(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import CapabilityTier, build_trigger_service_principal, create_auth_context
    from mimir.models import AgentEvent
    from mimir.proposals import PollerProposalScope, poller_worktree_path
    from mimir.read_policy import _is_service_scoped_read_path, glob_read_policy_scope

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    service = build_trigger_service_principal(
        canonical="poller:research", trigger="poller", profile="research",
        tier=CapabilityTier.SCOPED_WITH_PROVENANCE,
        capabilities=("open_proposal", "read_file"), creation_path="tests",
    )
    auth = create_auth_context(AgentEvent(
        trigger="poller", channel_id="poller:research", content="go",
        service_principal=service.canonical, service_authority=service,
    ), enforce=True)
    scope = PollerProposalScope(service.canonical, "glob-proposal", "paper", "https://example.org/paper")
    worktree = poller_worktree_path(home, scope)
    worktree.mkdir(parents=True)
    note = worktree / "note.md"
    note.touch()
    auth.poller_proposal_state.scope = scope
    auth.poller_proposal_state.worktree = worktree
    auth.poller_proposal_state.active = True
    token = set_current_turn(SimpleNamespace(turn_id="glob-proposal", auth_context=auth))
    try:
        with glob_read_policy_scope():
            assert _is_service_scoped_read_path(note, auth, resolved=note)
            auth.poller_proposal_state.active = False
            assert not _is_service_scoped_read_path(note, auth, resolved=note)
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("route", ["canonical", "symlink", "unverifiable"])
def test_glob_service_grant_still_checks_ci_log_reservation(tmp_path, monkeypatch, route):
    from mimir.access_control import create_auth_context
    from mimir.read_policy import _is_service_scoped_read_path, glob_read_policy_scope

    home = tmp_path.resolve()
    reserved = home / "state" / "ci-job-logs"
    reserved.mkdir(parents=True)
    actual = reserved / "build.log"
    actual.touch()
    path = actual
    if route == "symlink":
        path = home / "state" / "linked.log"
        path.symlink_to(actual)
    elif route == "unverifiable":
        alias = home / "state" / "ci-alias"
        alias.mkdir()
        path = alias / "build.log"
        path.touch()
        samefile = Path.samefile

        def fail_lookup(left, right):
            if left == alias and right == reserved:
                raise OSError(errno.EIO, "cannot verify CI-log directory identity")
            return samefile(left, right)

        monkeypatch.setattr(Path, "samefile", fail_lookup)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(_heartbeat(home), enforce=True)
    with glob_read_policy_scope():
        assert not _is_service_scoped_read_path(path, auth, resolved=path.resolve(strict=True))


def test_github_log_reservation_precedes_large_tool_result_exemption(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.read_policy import (
        framework_large_tool_results_root,
        is_large_tool_results_path,
        protected_read_result_reason,
    )

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    artifacts = framework_large_tool_results_root(home)
    target = artifacts / "diagnostics"
    target.mkdir(parents=True)
    reserved = home / "state/ci-job-logs"
    reserved.parent.mkdir(exist_ok=True)
    reserved.symlink_to(target, target_is_directory=True)
    log = target / "withheld.log"
    log.write_text("private diagnostic")
    ordinary = artifacts / "ordinary.txt"
    ordinary.write_text("ordinary result")

    auth = create_auth_context(_github_poller(home), enforce=True)
    token = set_current_turn(SimpleNamespace(auth_context=auth, turn_id="reserved-artifact"))
    try:
        assert protected_read_result_reason(ordinary) is None
        for route in (log, reserved / log.name):
            assert is_large_tool_results_path(route)
            assert protected_read_result_reason(route) == "service_scoped_read_boundary"
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("directory", ["repo-test-logs", "ci-job-logs", "worklink/transcripts"])
def test_github_log_reservation_fails_closed_on_identity_lookup_error(
    tmp_path, monkeypatch, directory,
):
    from mimir.access_control import create_auth_context
    from mimir.read_policy import service_reserved_log_access

    home = tmp_path.resolve()
    reserved = home / "state" / directory
    reserved.mkdir(parents=True)
    alias = reserved.with_name(reserved.name.upper())
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(_github_poller(home), enforce=True)

    samefile = Path.samefile

    def broken_lookup(path, other):
        if path == alias and other == reserved:
            raise OSError(errno.EIO, "cannot verify reserved directory identity")
        return samefile(path, other)

    monkeypatch.setattr(Path, "samefile", broken_lookup)
    assert service_reserved_log_access(alias / "diagnostic.log", auth) is False


@pytest.mark.parametrize("error", [errno.EACCES, errno.ELOOP])
def test_github_log_reservation_fails_closed_on_route_resolution_error(
    tmp_path, monkeypatch, error,
):
    from mimir.access_control import create_auth_context
    from mimir.read_policy import service_reserved_log_access

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(_github_poller(home), enforce=True)
    path = home / "state/diagnostic.log"
    path.parent.mkdir(exist_ok=True)
    path.touch()
    assert service_reserved_log_access(path, auth) is None

    resolve = Path.resolve

    def broken_lookup(candidate, *, strict=False):
        if candidate == path and strict:
            raise OSError(error, "cannot resolve log route")
        return resolve(candidate, strict=strict)

    monkeypatch.setattr(Path, "resolve", broken_lookup)
    assert service_reserved_log_access(path, auth) is False


def test_github_log_reservation_reuses_roots_and_skips_unrelated_entry_probes(
    tmp_path, monkeypatch,
):
    from mimir.access_control import create_auth_context
    from mimir.read_policy import reserved_log_read_scope, service_reserved_log_access

    home = tmp_path.resolve() / "home"
    roots = [home / "state" / name for name in ("repo-test-logs", "ci-job-logs", "worklink/transcripts")]
    for root in roots:
        root.mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(_github_poller(home), enforce=True)
    checkout = home.parent / "checkout"
    checkout.mkdir()
    entries = [checkout / name for name in ("first.log", "second.log")]
    for entry in entries:
        entry.touch()
    resolve, samefile, lstat = Path.resolve, Path.samefile, Path.lstat
    resolutions = []
    inspections = []

    def record_resolve(path, **kwargs):
        resolutions.append(path)
        return resolve(path, **kwargs)

    def samefile_outside_logs(path, other):
        assert Path(other).parent not in {home / "state", home / "state/worklink"}
        return samefile(path, other)

    def record_lstat(path):
        inspections.append(path)
        return lstat(path)

    monkeypatch.setattr(Path, "resolve", record_resolve)
    monkeypatch.setattr(Path, "samefile", samefile_outside_logs)
    monkeypatch.setattr(Path, "lstat", record_lstat)
    with reserved_log_read_scope():
        for entry in entries:
            assert service_reserved_log_access(entry, auth) is None
    assert resolutions == [home, *entries]
    assert all(inspections.count(root) == 1 for root in roots)


@pytest.mark.parametrize("boundary", ["backend", "authorization", "virtual-candidate"])
def test_service_read_scope_does_not_grant_a_different_symlink_route(
    tmp_path, monkeypatch, boundary,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import _trigger_service_read_target_is_allowed, create_auth_context
    from mimir.read_policy import is_current_service_scoped_read_path

    home = tmp_path.resolve() / "home"
    home.mkdir()
    literal = home.parent / "checkout"
    if boundary == "virtual-candidate":
        # Treating a different symlink as a lexical grant here would select the
        # virtual lookalike instead of the literal path in its configured root.
        alternate = home / literal.relative_to("/")
        root = alternate.with_name("configured")
        literal.mkdir()
        (literal / "note.md").write_text("ordinary literal note", encoding="utf-8")
    else:
        alternate = literal
        root = home.parent / "configured"
    root.mkdir(parents=True)
    alternate.symlink_to(root, target_is_directory=True)
    (root / "note.md").write_text("ordinary configured note", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    event = _github_poller(home)
    auth = create_auth_context(event, enforce=True)
    roots = (root, literal) if boundary == "virtual-candidate" else (root,)
    monkeypatch.setattr(
        "mimir.access_control.service_filesystem_read_roots", lambda *args, **kwargs: roots,
    )

    def allowed(path):
        if boundary == "backend":
            return is_current_service_scoped_read_path(path)
        return _trigger_service_read_target_is_allowed(
            event.service_authority, "read_file", {"file_path": str(path)}, auth_context=auth,
        )

    token = set_current_turn(SimpleNamespace(turn_id="lexical-route", auth_context=auth))
    try:
        assert allowed(root / "note.md")
        assert not allowed(alternate / "note.md")
        if boundary == "virtual-candidate":
            assert allowed(literal / "note.md")
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("tool", ["read_file", "aread"])
@pytest.mark.parametrize(("caller", "relative", "size", "explained"), [
    ("service", "state/large.txt", 64, True),
    ("user", "state/large.txt", 64, True),
    ("service", "memory/large.md", 64, True),
    ("user", "memory/large.md", 64, False),
    ("service", "state/small.txt", 63, False),
    ("user", "state/small.txt", 63, False),
    ("service", "state/.env", 64, False),
    ("user", "state/.env", 64, False),
    ("service", ".mimir/large.txt", 64, False),
    ("user", ".mimir/large.txt", 64, False),
])
def test_oversized_read_refusal_names_the_size_only_for_an_admitted_path(
    tmp_path, monkeypatch, tool, caller, relative, size, explained,
):
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import ToolRegistry, create_auth_context
    from mimir.models import AgentEvent
    from mimir.tools.budget_gate import _admin_denial_message

    home = tmp_path.resolve() / "home"
    target = home / relative
    target.parent.mkdir(parents=True)
    target.write_text(("ghp_" + "a" * 30 if "small" in relative else "ordinary note").ljust(size, "x"))
    monkeypatch.setenv("MIMIR_HOME", str(home))

    def authorize(limit):
        monkeypatch.setattr(read_policy, "SECRET_SCAN_LIMIT_BYTES", limit)
        event = _github_poller(home) if caller == "service" else AgentEvent(
            trigger="user_message", channel_id="web-test", content="read", author="someone",
        )
        auth = create_auth_context(event, enforce=True)
        token = set_current_turn(SimpleNamespace(
            turn_id=f"limit-{limit}", turn_scratch_path=None, auth_context=auth,
        ))
        try:
            return ToolRegistry().authorize_tool(tool, auth, enforce=True, arguments={"file_path": str(target)})
        finally:
            reset_current_turn(token)

    # The limit is the only obstacle exactly where the message names it.
    assert authorize(65).allowed is explained
    scan = Mock(wraps=read_policy._file_secret_denial_reason)
    monkeypatch.setattr(read_policy, "_file_secret_denial_reason", scan)
    decision = authorize(64)
    assert not decision.allowed
    assert decision.reason == "read_scope"
    if explained:
        assert _admin_denial_message(tool, decision.reason, decision.refusal_detail) == (
            f"{tool} was refused before execution (read_scope): "
            "This file is too large to check for secrets (secret_scan_too_large)."
        )
    else:
        assert decision.refusal_detail is None
        # The refusal text doesn't cost another scan.
        assert scan.call_count <= 1


def test_refused_read_of_missing_file_logs_no_failed_hint(tmp_path, monkeypatch, caplog):
    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import ToolRegistry, create_auth_context
    from mimir.models import AgentEvent

    home = tmp_path.resolve() / "home"
    (home / "state").mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = create_auth_context(AgentEvent(
        trigger="user_message", channel_id="web-test", content="read", author="someone",
    ), enforce=True)
    token = set_current_turn(SimpleNamespace(turn_id="missing", turn_scratch_path=None, auth_context=auth))
    try:
        decision = ToolRegistry().authorize_tool(
            "read_file", auth, enforce=True, arguments={"file_path": str(home / "state" / "missing.txt")},
        )
    finally:
        reset_current_turn(token)

    assert not decision.allowed
    assert decision.refusal_detail is None
    assert "hint failed" not in caplog.text


@pytest.mark.parametrize(("turn", "path", "enforce"), [
    *(
        (turn, path, enforce)
        for turn, path in (
            (_scheduled_tick, "/memory/.git/x.md"),
            (_scheduled_tick, "/memory/server.key"),
            (_scheduled_tick, "/memory/.env"),
            (_scheduled_tick, "/memory/servers.json"),
            (_scheduled_tick, "/memory/to-git/x.md"),
            (_scheduled_tick, "/memory/to-outside/x.md"),
            (_heartbeat, "/memory/channels/other/x.md"),
            (_heartbeat, "/memory/channels/new/x.md"),
            (_heartbeat, "/memory/to-other/x.md"),
            (_heartbeat, "/memory/channels/scheduler:heartbeat/to-other/x.md"),
            (_heartbeat, "/memory/channels/scheduler:heartbeat/.env"),
            (_heartbeat, "/state/to-memory/channels/other/x.md"),
            (_github_poller, "/state/to-memory/channels/other/x.md"),
        )
        for enforce in (False, True)
    ),
    # In shadow mode only the backend refuses, and it sees where the link leads.
    (_heartbeat, "/memory/channels/other/to-own/x.md", True),
])
def test_refused_memory_path_does_not_disclose_whether_it_exists(
    turn, path, enforce, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    memory = home / "memory"
    own = memory / "channels" / "scheduler:heartbeat"
    other = memory / "channels" / "other"
    outside = tmp_path / "outside"
    for folder in (own, other, memory / ".git", outside):
        folder.mkdir(parents=True)
    (memory / "to-git").symlink_to(memory / ".git")
    (memory / "to-outside").symlink_to(outside)
    (memory / "to-other").symlink_to(other)
    (own / "to-other").symlink_to(other)
    (other / "to-own").symlink_to(own)
    (home / "state").mkdir()
    (home / "state" / "to-memory").symlink_to(memory)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(memory / "servers.json"))
    call = _file_tools(home, turn(home), enforce=enforce)

    missing = _read_answers(call, path)
    target = home / path[1:]
    target.parent.mkdir(exist_ok=True)
    target.write_text("needle\n", encoding="utf-8")

    assert _read_answers(call, path) == missing
    assert "denied" in missing["read_file"] or "refused" in missing["read_file"]
    assert "not found" not in "".join(missing.values())


@pytest.mark.parametrize("enforce", [False, True])
@pytest.mark.parametrize("namespace", ["memory/Channels", "Memory/Channels"])
def test_channel_case_aliases_refuse_file_tools_and_shell(
    enforce, namespace, tmp_path, monkeypatch, middleware_event_logger,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import _service_shell_read_operand_refusal, create_auth_context

    home = tmp_path.resolve() / "home"
    channels = home / namespace
    own = channels / "Scheduler:Heartbeat"
    own.mkdir(parents=True)
    (home / "state").mkdir()
    own_note = own / "own.md"
    own_note.write_text("needle: my own notes\n", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, channels.parent, channels, own)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    event = _heartbeat(home)
    auth = create_auth_context(event, enforce=enforce)
    call = _file_tools(home, event, enforce=enforce)
    other = channels / "other"
    other_note = other / "private.md"

    def shell(path: Path) -> str | None:
        return _service_shell_read_operand_refusal(
            event.service_authority, ["cat", str(path)], auth_context=auth, read_cwd=home,
        )

    def answers() -> dict[str, str]:
        prefix = "/" + other.relative_to(home).as_posix()
        return {
            "read_file": call("read_file", file_path=f"{prefix}/private.md"),
            "ls": call("ls", path=prefix),
            "glob": call("glob", pattern="*.md", path=prefix),
            "grep": call("grep", pattern="needle", path=prefix),
        }

    missing = answers()
    missing_shell = shell(other_note)
    missing_policy = is_memory_read_path_allowed(other_note, auth)
    other.mkdir()
    other_note.write_text("needle: another channel's notes\n", encoding="utf-8")
    assert answers() == missing
    assert missing_shell == "a filesystem operand is outside the read roots or withheld"
    assert shell(other_note) == missing_shell
    assert not missing_policy
    assert not is_memory_read_path_allowed(other_note, auth)
    for name in ("read_file", "ls", "glob"):
        assert "denied" in missing[name] or "requires an admin identity" in missing[name]
    # In shadow mode grep's result filter withholds matches silently.
    if enforce:
        assert "requires an admin identity" in missing["grep"]
    else:
        assert missing["grep"] == "No matches found"
    assert "not found" not in "".join(missing.values())

    assert is_memory_read_path_allowed(own_note, auth)
    assert shell(own_note) is None
    assert "my own notes" in call("read_file", file_path="/" + own_note.relative_to(home).as_posix())
    # The operator's bounded shell reads use the non-admin file target resolver.
    token = set_current_turn(SimpleNamespace(turn_id="bounded-shell-case-aliases", auth_context=auth))
    try:
        assert resolve_non_admin_read_target(str(own_note), scan_file=True) == own_note
        assert resolve_non_admin_read_target(str(other_note), scan_file=True) is None
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("turn", ["user", "user-shadow", "scheduled", "scheduled-shadow"])
def test_typed_reads_filter_protected_descendants_of_memory_alias(
    turn, tmp_path, monkeypatch, middleware_event_logger,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.identities import IdentityResolver
    from mimir.models import AgentEvent

    home = tmp_path.resolve() / "home"
    memory = home / "Memory"
    state = home / "state"
    state.mkdir(parents=True)
    own = memory / "channels" / "Room"
    own.mkdir(parents=True)
    (own / "own.md").write_text("needle: my own notes\n", encoding="utf-8")
    (memory / "shared.md").write_text("needle: shared notes\n", encoding="utf-8")
    protected = ("config", "prompts", "secrets")
    for folder in protected:
        directory = memory / folder
        directory.mkdir()
        (directory / "guarded.md").write_text("needle: withheld notes\n", encoding="utf-8")
    (memory / "config" / "linked").symlink_to(own, target_is_directory=True)
    _simulate_case_aliases(monkeypatch, memory, own)
    monkeypatch.setenv("MIMIR_HOME", str(home))

    resolver = None
    if turn.startswith("user"):
        (state / "identities.yaml").write_text(
            "people: [{canonical: reader, aliases: [slack-reader], access: {roles: [user]}}]\n",
            encoding="utf-8",
        )
        resolver = IdentityResolver(home)
        resolver.reload()
        event = AgentEvent(trigger="user_message", channel_id="room", author="slack-reader")
        auth = create_auth_context(event, resolver, enforce=True)
        assert auth.roles == ("user",)
        token = set_current_turn(SimpleNamespace(turn_id="indexed-memory-alias", auth_context=auth))
        try:
            # Indexed results exercise the general HOME carve-out directly.
            assert not is_protected_read_path(own / "own.md")
        finally:
            reset_current_turn(token)
    else:
        event = _scheduled_tick(home)
    call = _file_tools(home, event, enforce=not turn.endswith("-shadow"), resolver=resolver)

    # Keep both the shared root and the caller's own memory usable.
    assert "my own notes" in call("read_file", file_path="/Memory/channels/Room/own.md")
    for answer in (
        call("ls", path="/Memory"),
        call("glob", pattern="*.md", path="/Memory"),
        call("grep", pattern="needle", path="/Memory"),
    ):
        assert "shared.md" in answer
        assert "guarded.md" not in answer
        assert "withheld notes" not in answer
        assert not any(f"/Memory/{folder}" in answer for folder in protected)
    for folder in protected:
        answer = call("read_file", file_path=f"/Memory/{folder}/guarded.md")
        assert "withheld notes" not in answer
        assert any(word in answer for word in ("denied", "refused", "requires an admin identity"))
        for answer in (
            call("ls", path=f"/Memory/{folder}"),
            call("glob", pattern="*.md", path=f"/Memory/{folder}"),
            call("grep", pattern="needle", path=f"/Memory/{folder}"),
        ):
            assert "guarded.md" not in answer
            assert "withheld notes" not in answer
    # Resolving an in-root symlink must not discard the protected component of
    # the request. The same note is readable through its own channel above.
    linked = "/Memory/config/linked"
    assert "my own notes" not in call("read_file", file_path=f"{linked}/own.md")
    assert "own.md" not in call("ls", path=linked)
    assert "own.md" not in call("glob", pattern="*.md", path=linked)
    assert "my own notes" not in call("grep", pattern="needle", path=linked)


def test_protected_memory_alias_matches_lexical_and_resolved_roots(tmp_path, monkeypatch):
    from mimir.read_policy import is_current_service_protected_read_path

    home = tmp_path.resolve()
    (home / "state").mkdir()
    memory = home / "Memory"
    (memory / "prompts").mkdir(parents=True)
    (memory / "secrets").mkdir()
    safe = memory / "shared.md"
    safe.write_text("shared notes\n", encoding="utf-8")
    protected = memory / "secrets" / "guarded.md"
    protected.write_text("fixture notes\n", encoding="utf-8")
    lexical = memory / "prompts" / "link.md"
    lexical.symlink_to(safe)
    resolved = home / "link.md"
    resolved.symlink_to(protected)
    linked_directory = home / "linked"
    linked_directory.symlink_to(protected.parent, target_is_directory=True)
    _simulate_case_aliases(monkeypatch, memory, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))

    assert is_current_service_protected_read_path(lexical)
    assert is_current_service_protected_read_path(resolved)
    assert is_current_service_protected_read_path(linked_directory / "not-created.md")
    assert not is_current_service_protected_read_path(safe)
    assert is_protected_read_path(resolved)
    # The destination is readable by its own name; the requested prompts
    # component is what withholds this route to it.
    assert resolve_non_admin_read_target(str(safe), scan_file=True) == safe
    assert resolve_non_admin_read_target(str(lexical), scan_file=True) is None


def test_non_admin_route_requires_the_configured_root_spelling(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "state").mkdir(parents=True)
    root = tmp_path / "configured"
    root.mkdir()
    note = root / "note.md"
    note.write_text("reference notes\n", encoding="utf-8")
    sibling = tmp_path / "sibling"
    sibling.symlink_to(root, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr("mimir.read_policy.configured_non_admin_read_roots", lambda: (root,))

    assert resolve_non_admin_read_target(str(note), scan_file=True) == note.resolve()
    assert resolve_non_admin_read_target(str(sibling / note.name), scan_file=True) is None


def test_home_alias_does_not_inherit_source_checkout_trust(tmp_path, monkeypatch):
    from mimir.access_control import FilesystemReadTrust, _filesystem_read_trust_anchor

    home = tmp_path.resolve() / "Home"
    target = home / "state" / "Pollers" / "event.md"
    target.parent.mkdir(parents=True)
    target.write_text("external poller content\n", encoding="utf-8")
    reference = home / "memory" / "reference.md"
    reference.parent.mkdir()
    reference.write_text("ordinary reference notes\n", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, home, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home.with_name("home")))
    monkeypatch.setenv("MIMIR_SOURCE_REPO", str(home.parent))

    assert _filesystem_read_trust_anchor(str(target)) is FilesystemReadTrust.HOME_CARVE_OUT
    assert _filesystem_read_trust_anchor(str(reference)) is FilesystemReadTrust.HOME_UNANCHORED
    monkeypatch.setenv("MIMIR_HOME", str(home))
    assert _filesystem_read_trust_anchor(str(reference)) is FilesystemReadTrust.WRITE_SIDE_GATING


def test_shell_content_cwd_is_recognized_through_a_home_alias(tmp_path, monkeypatch):
    from mimir.access_control import _shell_reads_home_content

    home = tmp_path.resolve() / "Home"
    cwd = home / "state" / "Pollers"
    cwd.mkdir(parents=True)
    _simulate_case_aliases(monkeypatch, home, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home.with_name("home")))

    assert _shell_reads_home_content({"command": "cat record.txt", "cwd": str(cwd)})
    assert _shell_reads_home_content({"command": "rg needle .", "cwd": str(home / "state")})
    assert not _shell_reads_home_content({"command": "cat record.txt", "cwd": str(home)})


def test_shell_recursive_home_operand_is_recognized_outside_home(tmp_path, monkeypatch):
    from mimir.access_control import _shell_reads_home_content

    home = tmp_path / "home"
    checkout = tmp_path / "checkout"
    home.mkdir()
    checkout.mkdir()
    _simulate_case_aliases(monkeypatch, home, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    cwd = str(checkout)

    assert _shell_reads_home_content({"command": f"rg needle '{home.with_name('HOME')}'", "cwd": cwd})
    assert not _shell_reads_home_content({"command": "rg needle .", "cwd": cwd})


def test_shell_recursive_operand_lookup_error_classifies_as_outside_content(tmp_path, monkeypatch):
    from mimir.access_control import _shell_reads_home_content

    home = tmp_path.resolve() / "home"
    checkout = home.with_name("checkout")
    unknown = home.with_name("unknown")
    home.mkdir()
    checkout.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    samefile = Path.samefile

    def broken_lookup(path, other):
        if path == unknown and other == home:
            raise OSError(errno.EIO, "cannot verify search operand")
        return samefile(path, other)

    monkeypatch.setattr(Path, "samefile", broken_lookup)
    assert _shell_reads_home_content({"command": f"rg needle '{unknown}'", "cwd": str(checkout)})
    assert not _shell_reads_home_content({"command": "rg needle .", "cwd": str(checkout)})


@pytest.mark.parametrize("lookup", ["cwd", "cd"])
def test_shell_directory_lookup_error_classifies_as_outside_content(tmp_path, monkeypatch, lookup):
    from mimir.access_control import _shell_reads_home_content

    home = tmp_path.resolve() / "home"
    checkout = home.with_name("checkout")
    home.mkdir()
    checkout.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    args = (
        {"command": "cat record.txt", "cwd": str(checkout)}
        if lookup == "cwd"
        else {"command": "cd ../checkout && cat record.txt", "cwd": str(home)}
    )
    assert not _shell_reads_home_content(args)
    resolve = Path.resolve

    def broken_lookup(path, **kwargs):
        if path == checkout or path == home / "../checkout":
            raise OSError(errno.EIO, "cannot resolve shell directory")
        return resolve(path, **kwargs)

    monkeypatch.setattr(Path, "resolve", broken_lookup)
    assert _shell_reads_home_content(args)


@pytest.mark.parametrize("scope", ["static", "trigger"])
def test_service_write_root_alias_cannot_fall_back_to_broader_root(
    tmp_path, monkeypatch, scope,
):
    import json

    from mimir import access_control as ac

    broad_root = tmp_path.resolve()
    home = broad_root / "home"
    scratch = home / "scratch"
    scratch.mkdir(parents=True)
    _simulate_case_aliases(monkeypatch, home, scratch, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(ac, "_static_service_write_roots", lambda: [scratch, broad_root])

    if scope == "static":
        authorize = ac._target_within_static_service_write_roots
        restricted = home.with_name("HOME") / "private.md"
        destination = ""
    else:
        authorize = ac._target_within_trigger_service_write_roots
        restricted = scratch.with_name("SCRATCH") / "another-turn.md"
        destination = json.dumps([str(broad_root)])

    assert authorize(str(broad_root / "ordinary.md"), destination)
    assert not authorize(str(restricted), destination)


def test_read_from_case_variant_poller_state_taints_later_write(
    tmp_path, monkeypatch, middleware_event_logger,
):
    from mimir.agent import _initialize_ifc_labels

    home = tmp_path.resolve()
    incoming = home / "state" / "Pollers" / "event.md"
    incoming.parent.mkdir(parents=True)
    incoming.write_text("external poller content\n", encoding="utf-8")
    (home / "memory").mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_SOURCE_REPO", str(home))
    event = _scheduled_tick(home)
    assert not _initialize_ifc_labels(event).has_untrusted_active_ingest
    call = _file_tools(home, event, enforce=True)

    assert "external poller content" in call("read_file", file_path="/state/Pollers/event.md")
    answer = call("write_file", file_path="/memory/index.md", content="new instructions")
    assert "This turn read untrusted outside content" in answer
    assert str(incoming) in answer
    assert not (home / "memory" / "index.md").exists()


def test_scheduled_read_under_an_alias_of_shared_skills_is_leaf_only(
    tmp_path, monkeypatch, middleware_event_logger,
):
    from dataclasses import replace

    from mimir.access_control import _trigger_service_read_target_is_allowed

    home = tmp_path.resolve()
    skills = home / "SKILLS"
    directory = skills / "example"
    directory.mkdir(parents=True)
    leaf = directory / "SKILL.md"
    support = directory / "support.md"
    for path in (leaf, support):
        path.write_text("fixture contents\n", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, skills, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    service = replace(
        _scheduled_tick(home).service_authority, filesystem_read_roots=(str(skills),),
    )

    assert _trigger_service_read_target_is_allowed(service, "read_file", {"path": str(leaf)})
    assert not _trigger_service_read_target_is_allowed(service, "read_file", {"path": str(support)})


def test_absolute_home_alias_keeps_read_boundaries(tmp_path, monkeypatch, middleware_event_logger):
    from mimir.access_control import _trigger_service_read_target_is_allowed, create_auth_context
    from mimir.read_policy import is_mimir_home_root

    home = tmp_path.resolve() / "Home"
    configured_home = home.with_name("home")
    (home / "state").mkdir(parents=True)
    shared = home / "memory" / "shared.md"
    shared.parent.mkdir()
    shared.write_text("shared notes\n", encoding="utf-8")
    private = home / "operator.md"
    private.write_text("fixture notes\n", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, home, resolve_aliases=True)
    monkeypatch.setenv("MIMIR_HOME", str(configured_home))

    assert is_mimir_home_root(home)
    assert is_protected_read_path(private)
    assert resolve_non_admin_read_target(str(private)) is None
    assert resolve_non_admin_read_target(str(home)) is None
    assert resolve_non_admin_read_target(str(home), allow_home_root=True) == home
    assert resolve_non_admin_read_target(str(shared), scan_file=True) == shared
    event = _scheduled_tick(home)
    auth = create_auth_context(event, enforce=True)
    assert _trigger_service_read_target_is_allowed(
        event.service_authority, "read_file", {"file_path": str(shared)}, auth_context=auth,
    )
    assert not _trigger_service_read_target_is_allowed(
        event.service_authority, "read_file", {"file_path": str(private)}, auth_context=auth,
    )


def test_general_home_filter_does_not_treat_a_distinct_directory_as_a_memory_alias(
    tmp_path, monkeypatch,
):
    private = tmp_path / "private"
    private.mkdir()
    note = private / "note.md"
    note.write_text("fixture notes\n", encoding="utf-8")
    (tmp_path / "memory").symlink_to(private, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))

    assert is_protected_read_path(note)


def test_case_distinct_channels_keep_distinct_owners(tmp_path, monkeypatch):
    from types import SimpleNamespace

    channels = tmp_path / "memory" / "channels"
    upper, lower = channels / "Room", channels / "room"
    upper.mkdir(parents=True)
    if lower.exists():
        pytest.skip("test requires distinct directory entries for Room and room")
    lower.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    for folder in (upper, lower):
        (folder / "note.md").write_text(f"{folder.name} notes", encoding="utf-8")
    for own, other in ((upper, lower), (lower, upper)):
        auth = SimpleNamespace(channel_id=own.name)
        assert is_memory_read_path_allowed(own / "note.md", auth)
        assert not is_memory_read_path_allowed(other / "note.md", auth)
        assert not is_memory_read_path_allowed(other / "missing.md", auth)


def test_channel_ownership_does_not_follow_symlinks_or_path_ids(tmp_path, monkeypatch):
    from types import SimpleNamespace

    channels = tmp_path / "memory" / "channels"
    notes = channels / "notes"
    notes.mkdir(parents=True)
    (channels / "alias").symlink_to(notes, target_is_directory=True)
    other = channels / "other"
    other.mkdir()
    (other / "to-notes").symlink_to(notes, target_is_directory=True)
    (tmp_path / "memory-link").symlink_to(channels.parent, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))

    assert not is_memory_read_path_allowed(
        channels / "alias" / "missing.md", SimpleNamespace(channel_id="notes"),
    )
    assert not is_memory_read_path_allowed(
        notes / "missing.md", SimpleNamespace(channel_id="alias"),
    )
    assert not is_memory_read_path_allowed(
        notes / "missing.md", SimpleNamespace(channel_id=str(notes)),
    )
    assert not is_memory_read_path_allowed(
        tmp_path / "memory-link/channels/other/to-notes/missing.md",
        SimpleNamespace(channel_id="notes"),
    )


def test_unavailable_identity_does_not_allow_a_memory_or_secret_read(tmp_path, monkeypatch):
    from types import SimpleNamespace

    memory = tmp_path / "Memory"
    private_note = memory / "Channels" / "other" / "private.md"
    private_note.parent.mkdir(parents=True)
    secret = tmp_path / "op-token.txt"
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    monkeypatch.delenv("MIMIR_MCP_SERVERS_PATH", raising=False)
    samefile = Path.samefile

    def stat_failure(path: Path, other: Path) -> bool:
        if (path, other) in {
            (memory, tmp_path / "memory"),
            (secret, tmp_path / "OP-token.txt"),
        }:
            raise PermissionError("fixture could not verify identity")
        return samefile(path, other)

    monkeypatch.setattr(Path, "samefile", stat_failure)
    assert is_memory_read_path(private_note)
    assert not is_memory_read_path_allowed(private_note, SimpleNamespace(channel_id="own"))
    assert protected_read_denial_reason(private_note) == "mimir_home_read_boundary"
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret.with_name("OP-token.txt")))
    assert is_operator_secret_read_path(secret)


@pytest.mark.asyncio
async def test_file_search_filters_case_aliased_channel_results(
    tmp_path, monkeypatch, middleware_event_logger,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.search import HashEmbedder, Indexer
    from mimir.tools.extra import _SEARCH_STATE, file_search

    home = tmp_path.resolve()
    channels = home / "memory" / "Channels"
    other_note = channels / "other" / "private.md"
    own_note = channels / "own" / "own.md"
    for note in (other_note, own_note):
        note.parent.mkdir(parents=True)
    _simulate_case_aliases(monkeypatch, channels)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    indexer = Indexer(home, embedder=HashEmbedder())
    await indexer.start(run_initial_sweep=False, sweep_loop=False)
    monkeypatch.setitem(_SEARCH_STATE, "indexer", indexer)
    auth = SimpleNamespace(channel_id="own", roles=("user",), is_service=False)
    token = set_current_turn(SimpleNamespace(turn_id="search-case-aliases", auth_context=auth))
    try:
        args = {"scope": "memory", "path_prefix": "memory/CHANNELS/OTHER", "query": "needle"}
        missing = await file_search.ainvoke(args)
        other_note.write_text("needle: another channel's notes\n", encoding="utf-8")
        other_rel = other_note.relative_to(home).as_posix()
        assert await indexer.reindex_path(other_rel)
        unfiltered = await indexer.search("needle", scope="memory", path_prefix=args["path_prefix"])
        assert [result.path for result in unfiltered] == [other_rel]
        assert await file_search.ainvoke(args) == missing == "(no matches)"
        own_note.write_text("needle: my own notes\n", encoding="utf-8")
        assert await indexer.reindex_path(own_note.relative_to(home).as_posix())
        assert "my own notes" in await file_search.ainvoke({
            **args, "path_prefix": "memory/CHANNELS/OWN",
        })
    finally:
        reset_current_turn(token)
        await indexer.stop()


@pytest.mark.parametrize("mount", ["/memory", "/memory/ext"])
@pytest.mark.parametrize("path", [
    "/memory/ext/x.md", "memory/ext/x.md", "/memory/ext\\x.md", "memory\\ext\\x.md",
    "/memory//ext/./x.md", "//memory/ext/x.md",
])
def test_missing_memory_path_opens_no_file_of_an_external_root(
    mount, path, tmp_path, monkeypatch, middleware_event_logger,
):
    from mimir import access_control

    home = (tmp_path / "home").resolve()
    (home / "memory").mkdir(parents=True)
    external = tmp_path / "external"
    target = external / Path("/memory/ext/x.md").relative_to(mount)
    target.parent.mkdir(parents=True)
    target.write_text("needle\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setattr(access_control, "_configured_file_roots", lambda: [home, Path(mount)])
    call = _file_tools(home, _upgrade(home), enforce=True, external_roots={mount: external})

    def answers() -> dict[str, str]:
        return {
            **_read_answers(call, path),
            "ls": call("ls", path=path.replace("x.md", "")),
            "glob": call("glob", pattern="*.md", path=path.replace("x.md", "")),
        }

    existing = answers()
    assert all("requires an admin identity" in answer for answer in existing.values()), existing
    target.unlink()
    assert answers() == existing


@pytest.mark.parametrize("turn", [_scheduled_tick, _github_poller])
def test_link_through_a_missing_folder_opens_no_file(
    turn, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    folder = home / "memory" / "folder"
    folder.mkdir(parents=True)
    (folder / "x.md").write_text("needle\n", encoding="utf-8")
    (home / "memory" / "to-file").symlink_to("gone/../folder/x.md")
    (home / "memory" / "to-folder").symlink_to("gone/../folder")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    call = _file_tools(home, turn(home), enforce=True)
    for path in ("/memory/to-file", "/memory/to-folder", "/memory/to-folder/x.md"):
        answers = _read_answers(call, path)
        assert all("requires an admin identity" in answer for answer in answers.values()), answers


@pytest.mark.parametrize("root", ["configured", "checkout"])
def test_missing_memory_exemption_knows_each_root_of_the_file_router(
    root, tmp_path, monkeypatch,
):
    from mimir import access_control

    home = (tmp_path / "home").resolve()
    (home / "memory").mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    event = _upgrade(home)

    def allowed(path: str) -> bool:
        return access_control._trigger_service_read_target_is_allowed(
            event.service_authority, "read_file", {"file_path": path},
        )

    assert allowed("/memory/ext/gone.md")
    # Spellings that the file tools refuse.
    assert not allowed("/memory/ext/../gone.md")
    assert not allowed("/memory/ext\\..\\gone.md")
    assert not allowed(f"{home}/memory/ext/../gone.md")
    assert not allowed("~/memory/gone.md")
    mount = Path("/memory/ext")
    if root == "configured":
        monkeypatch.setattr(access_control, "_configured_file_roots", lambda: [home, mount])
    else:
        # The live router takes its checkout roots from the same function.
        monkeypatch.setattr(
            access_control, "checkout_file_tool_roots", lambda: ((str(mount), "rw"),),
        )
    assert not allowed("/memory/ext/gone.md")
    assert allowed("/memory/gone.md")


def test_shell_operand_in_memory_must_exist(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mimir.access_control import (
        _service_shell_read_operand_refusal,
        _trigger_service_read_target_is_allowed,
    )

    home = (tmp_path / "home").resolve()
    own = home / "memory" / "channels" / "scheduler:heartbeat"
    own.mkdir(parents=True)
    (home / "memory" / "deploy.key").write_text("text\n", encoding="utf-8")
    (own / "note.md").write_text("text\n", encoding="utf-8")
    (own / "broken.md").symlink_to(own / "gone.md")
    for path in ("servers.json", "secrets/x.md", "channels/other/x.md"):
        (home / "memory" / path).parent.mkdir(exist_ok=True)
        (home / "memory" / path).write_text("text\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(home / "memory" / "servers.json"))
    service = _heartbeat(home).service_authority
    auth = SimpleNamespace(channel_id="scheduler:heartbeat", service_authority=service)

    def refusal(*argv: str) -> str | None:
        return _service_shell_read_operand_refusal(
            service, list(argv), auth_context=auth, read_cwd=home,
        )

    assert "could not be resolved" in refusal("cat", "memory/gone.md")
    assert "could not be resolved" in refusal("cat", str(own / "broken.md"))
    # As before: a broken link in the own folder, and names that only file tools protect.
    assert refusal("grep", "-r", "text", str(own)) is None
    assert refusal("cat", "memory/deploy.key") is None
    assert refusal("ls", "memory/deploy.key") is None
    for path in ("servers.json", "secrets/x.md", "channels/other/x.md"):
        assert "outside the read roots or withheld" in refusal("cat", f"memory/{path}")
    # A recursive search judges a broken link by where it leads.
    for name, target, allowed in (
        ("memory", home / "memory" / "gone.md", True),
        ("other", home / "memory" / "channels" / "other" / "gone.md", False),
        ("outside", tmp_path / "gone.md", False),
    ):
        folder = home / "memory" / f"links-{name}"
        folder.mkdir()
        (folder / "broken.md").symlink_to(target)
        reason = refusal("grep", "-r", "text", str(folder))
        assert reason is None if allowed else "withheld" in reason
    # A shell opens the real /memory, not the home's.
    assert not _trigger_service_read_target_is_allowed(
        service, "read_file", {"path": "/memory/gone.md"}, auth_context=auth, shell_roots=True,
    )
    # The absolute shell operand remains literal even when the configured
    # spelling of the same home directory differs.
    _simulate_case_aliases(monkeypatch, home)
    monkeypatch.setenv("MIMIR_HOME", str(home.with_name("HOME")))
    assert refusal("cat", str(own / "note.md")) is None


@pytest.mark.parametrize("stem", [
    ".env", ".env.local", ".env.production", ".envrc", "compose.env",
    "secrets.yaml", "credentials.json", "id_rsa", "server.key",
])
@pytest.mark.parametrize("suffix", ["", ".example", ".sample", ".template", ".dist"])
@pytest.mark.parametrize("uppercase", [False, True])
def test_protected_names_and_templates(stem, suffix, uppercase, tmp_path, monkeypatch):
    monkeypatch.delenv("MIMIR_HOME", raising=False)
    name = stem + suffix
    target = tmp_path / (name.upper() if uppercase else name)
    protected = not bool(suffix)
    assert is_protected_read_path(target) is protected
    assert _has_protected_read_name(target) is protected
    assert protected_read_denial_reason(target) == (
        "protected_name_match" if protected else None
    )


@pytest.mark.parametrize("name", ["identities.yaml", "pairing_lockout.json"])
def test_pairing_security_state_is_protected_by_name(tmp_path, name):
    target = tmp_path / "state" / name
    assert is_protected_read_path(target)
    assert protected_read_denial_reason(target) == "protected_name_match"


def test_unicode_case_aliases_are_protected_on_reads_and_writes(
    tmp_path, monkeypatch, middleware_event_logger,
):
    from mimir.access_control import (
        WriteResourceAdapter,
        _target_within_static_service_write_roots,
        _trigger_service_read_target_is_allowed,
        create_auth_context,
    )

    home = tmp_path.resolve()
    state = home / "state"
    state.mkdir()
    secret_file = state / "ſecrets.json"
    secret_file.write_text("synthetic basename contents", encoding="utf-8")
    secret_dir = home / "memory" / "ſecrets"
    secret_dir.mkdir(parents=True)
    note = secret_dir / "note.md"
    note.write_text("synthetic directory contents", encoding="utf-8")
    external = state / "ſecrets" / "report.md"
    external.parent.mkdir()
    external.write_text("synthetic service-root contents", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))

    assert protected_read_denial_reason(secret_file) == "protected_name_match"
    assert _has_protected_read_name(home / "memory" / "identitieſ" / "note.md")
    event = _heartbeat(home)
    auth = create_auth_context(event, enforce=True)
    call = _file_tools(home, event, enforce=True)
    for file in (secret_file, note, external):
        args = {"file_path": "/" + file.relative_to(home).as_posix()}
        assert not _trigger_service_read_target_is_allowed(
            event.service_authority, "read_file", args, auth_context=auth,
        )
        answer = call("read_file", **args)
        assert file.read_text() not in answer
        assert "denied" in answer or "refused" in answer, answer
    ordinary, protected = str(state / "ordinary.yaml"), str(state / "identitieſ.yaml")
    assert _target_within_static_service_write_roots(ordinary, "")
    assert WriteResourceAdapter._human_target_is_allowed(ordinary)
    assert not _target_within_static_service_write_roots(protected, "")
    assert not WriteResourceAdapter._human_target_is_allowed(protected)


@pytest.mark.parametrize("roles", [(), ("admin",)])
def test_live_social_outbox_denial_reason_is_protected_name_match(
    tmp_path, monkeypatch, roles,
):
    from types import SimpleNamespace

    from mimir._context import reset_current_turn, set_current_turn

    home = tmp_path / "home"
    live = home / "state/social-outbox/feed/post.yaml"
    live.parent.mkdir(parents=True)
    live.write_text("dispatch: []\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    auth = SimpleNamespace(roles=roles, is_service=False, service_authority=None)
    token = set_current_turn(SimpleNamespace(
        turn_id="social-outbox-denial-reason", auth_context=auth,
    ))
    try:
        assert is_protected_read_path(live)
        # A human turn has no service-protected-name fallback. The shared
        # target guard must name the actual protection, not the home boundary.
        assert protected_read_denial_reason(live) == "protected_name_match"
    finally:
        reset_current_turn(token)


@pytest.mark.parametrize("name", [".env.example.local", ".env.sample.bak", ".env.examples"])
def test_template_marker_must_be_final(name, tmp_path):
    assert is_protected_read_path(tmp_path / name)


@pytest.mark.parametrize("boundary", ["credentials", "identities", "operator", "symlink"])
def test_template_does_not_bypass_other_boundaries(boundary, tmp_path, monkeypatch):
    target = tmp_path / ".env.example"
    if boundary in {"credentials", "identities"}:
        target = tmp_path / boundary / target.name
    elif boundary == "operator":
        monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(target))
    else:
        secret = tmp_path / ".env"
        secret.write_text("ordinary text\n")
        target.symlink_to(secret)
    assert is_protected_read_path(target)
    assert _has_protected_read_name(target)


@pytest.mark.parametrize("spelling", ["state/OP-token.txt", "State/op-token.txt", "StAtE/oP-ToKeN.TxT"])
def test_configured_secret_is_protected_by_file_identity(spelling, tmp_path, monkeypatch):
    home = tmp_path.resolve()
    target = home / spelling
    target.parent.mkdir()
    target.write_text("fixture content with no credential pattern", encoding="utf-8")
    ordinary = target.with_name("ordinary.txt")
    ordinary.write_text("ordinary content", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, target.parent, target)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(home / "state/op-token.txt"))

    assert is_operator_secret_read_path(target)
    assert protected_read_denial_reason(target) == "protected_name_match"
    assert not is_operator_secret_read_path(ordinary)


@pytest.mark.parametrize("configure_impossible_path", [False, True])
def test_non_directory_ancestor_cannot_name_configured_secret(
    tmp_path, monkeypatch, configure_impossible_path,
):
    regular_file = tmp_path / "operator.json"
    regular_file.write_text("operator fixture", encoding="utf-8")
    impossible = regular_file / "not-an-entry"
    secret = impossible if configure_impossible_path else regular_file
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    assert not is_operator_secret_read_path(impossible)


@pytest.mark.parametrize("blocked", ["operand", "secret"])
@pytest.mark.parametrize("resolve_raises", [False, True], ids=["stat-error", "resolve-error"])
def test_unreadable_lookup_only_protects_the_configured_secret(
    tmp_path, monkeypatch, blocked, resolve_raises,
):
    from mimir.tools._shell_env import refuse_protected_shell_operands
    from mimir.tools.refusals import ToolPolicyRefusal

    home = tmp_path.resolve()
    ordinary = home / "state" / "ordinary.md"
    ordinary.parent.mkdir()
    ordinary.write_text("public notes\n", encoding="utf-8")
    blocked_dir = home / "unreadable"
    blocked_dir.mkdir()
    secret = (blocked_dir if blocked == "secret" else ordinary.parent) / "operator.json"
    secret.write_text("operator fixture\n", encoding="utf-8")
    alias = home / "alias.json"
    alias.symlink_to(secret)
    operand = blocked_dir / (secret.name if blocked == "operand" else "literal")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))
    stat = Path.stat
    resolve = Path.resolve

    def stat_with_permissions(path, *args, **kwargs):
        # Simulate an unsearchable parent even when the test runner is root.
        if blocked_dir in path.parents:
            raise PermissionError(errno.EACCES, "fixture directory is not searchable")
        return stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat_with_permissions)
    if resolve_raises:
        def resolve_with_permissions(path, *, strict=False):
            if blocked_dir in path.parents or (blocked == "secret" and path == alias):
                raise PermissionError(errno.EACCES, "fixture directory is not searchable")
            return resolve(path, strict=strict)

        monkeypatch.setattr(Path, "resolve", resolve_with_permissions)

    refuse_protected_shell_operands(f"echo {operand.relative_to(home)}", home, "shell_exec")
    refuse_protected_shell_operands(f"echo {'x' * 4096}", home, "shell_exec")
    assert resolve_non_admin_read_target(str(ordinary), scan_file=True) == ordinary
    assert is_operator_secret_read_path(secret)
    if blocked == "secret":
        assert is_operator_secret_read_path(secret.with_name("OPERATOR.json"))
        assert not is_operator_secret_read_path(secret.with_name("unrelated.json"))
    with pytest.raises(ToolPolicyRefusal, match="protected_name_match"):
        refuse_protected_shell_operands(f"echo {alias.name}", home, "shell_exec")


@pytest.mark.parametrize("resolve_error", [
    OSError(errno.ELOOP, "fixture symlink loop"),
    RuntimeError("fixture symlink loop"),
], ids=["eloop", "runtime-error"])
def test_looping_configured_secret_does_not_block_unrelated_reads(
    tmp_path, monkeypatch, resolve_error,
):
    from mimir.tools._shell_env import refuse_protected_shell_operands
    from mimir.tools.refusals import ToolPolicyRefusal

    home = tmp_path.resolve()
    ordinary = home / "state" / "ordinary.md"
    ordinary.parent.mkdir()
    ordinary.write_text("public notes\n", encoding="utf-8")
    secret = home / "operator.json"
    secret.symlink_to(secret)
    alias = home / "alias.json"
    alias.symlink_to(secret)
    unrelated_loop = home / "other.json"
    unrelated_loop.symlink_to(unrelated_loop)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))
    resolve = Path.resolve

    def resolve_with_loop_error(path, *, strict=False):
        if path in {secret, alias, unrelated_loop}:
            raise resolve_error
        return resolve(path, strict=strict)

    monkeypatch.setattr(Path, "resolve", resolve_with_loop_error)

    assert resolve_non_admin_read_target(str(ordinary), scan_file=True) == ordinary
    assert is_operator_secret_read_path(secret)
    assert is_operator_secret_read_path(alias)
    refuse_protected_shell_operands(f"echo {unrelated_loop.name}", home, "shell_exec")
    with pytest.raises(ToolPolicyRefusal, match="protected_name_match"):
        refuse_protected_shell_operands(f"echo {alias.name}", home, "shell_exec")


def test_missing_case_variant_does_not_match_an_existing_secret(tmp_path, monkeypatch):
    state = tmp_path / "state"
    state.mkdir()
    secret = state / "Tok.json"
    secret.write_text("operator fixture\n", encoding="utf-8")
    variant = state / "TOK.json"
    if variant.exists():
        pytest.skip("test requires case-sensitive names")
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    assert not is_operator_secret_read_path(variant)
    variant.write_text("case-distinct ordinary fixture\n", encoding="utf-8")
    assert not is_operator_secret_read_path(variant)
    assert is_operator_secret_read_path(secret)
    hardlink = state / "hardlink.json"
    hardlink.hardlink_to(secret)
    assert is_operator_secret_read_path(hardlink)


def test_missing_secret_check_does_not_probe_readonly_directory(tmp_path, monkeypatch):
    secret = tmp_path / "operator.json"
    probes = []

    def readonly_probe(*args, **kwargs):
        probes.append((args, kwargs))
        raise OSError(errno.EROFS, "fixture is read-only")

    monkeypatch.setattr("mimir.memory_proposals.tempfile.TemporaryDirectory", readonly_probe)
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    assert not is_operator_secret_read_path(tmp_path / "unrelated.json")
    # There is no on-disk identity to distinguish these absent spellings.
    assert is_operator_secret_read_path(tmp_path / "OPERATOR.json")
    assert probes == []


def test_missing_configured_secret_is_protected_by_normalized_spelling(tmp_path, monkeypatch):
    secret = tmp_path / "caf\u00e9.json"
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    assert is_operator_secret_read_path(tmp_path / "CAFE\u0301.json")
    assert not is_operator_secret_read_path(tmp_path / "cafe.json")


@pytest.mark.parametrize("lookup", ["resolve", "stat"])
@pytest.mark.parametrize("error", [errno.EIO, errno.EBADF])
def test_unexpected_configured_secret_lookup_failures_keep_the_read_closed(
    tmp_path, monkeypatch, lookup, error,
):
    secret = tmp_path / "operator.json"
    secret.write_text("operator fixture", encoding="utf-8")
    operand = tmp_path / "unverified.json"
    ordinary = tmp_path / "ordinary.json"
    ordinary.write_text("ordinary fixture", encoding="utf-8")
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))
    original = getattr(Path, lookup)

    def broken_lookup(path, *args, **kwargs):
        if path == operand:
            raise OSError(error, "unverified fixture identity")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, lookup, broken_lookup)
    assert is_operator_secret_read_path(operand)
    assert not is_operator_secret_read_path(ordinary)


def test_shell_descriptor_refuses_only_an_open_configured_secret(tmp_path, monkeypatch):
    from mimir.tools._shell_env import refuse_protected_shell_operands
    from mimir.tools.refusals import ToolPolicyRefusal

    secret = tmp_path / "operator.json"
    secret.write_text("operator fixture", encoding="utf-8")
    ordinary = tmp_path / "ordinary.json"
    ordinary.write_text("ordinary fixture", encoding="utf-8")
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    fstat = os.fstat
    inspected = []

    def record_fstat(fd):
        inspected.append(fd)
        return fstat(fd)

    monkeypatch.setattr(os, "fstat", record_fstat)
    with secret.open("rb") as stream:
        fd = stream.fileno()
        command = f"cat /dev/fd/{fd}"
        with pytest.raises(ToolPolicyRefusal, match="protected_name_match"):
            refuse_protected_shell_operands(command, tmp_path, "shell_exec")
        assert fd in inspected
        with ordinary.open("rb") as other:
            refuse_protected_shell_operands(f"cat /dev/fd/{other.fileno()}", tmp_path, "shell_exec")
    with pytest.raises(OSError) as closed:
        fstat(fd)
    assert closed.value.errno == errno.EBADF
    refuse_protected_shell_operands(command, tmp_path, "shell_exec")


def test_missing_configured_secret_does_not_protect_unrelated_descriptor(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(tmp_path / "missing.json"))
    ordinary = tmp_path / "ordinary.json"
    ordinary.touch()

    with ordinary.open("rb") as stream:
        assert not is_operator_secret_read_path(Path(f"/dev/fd/{stream.fileno()}"))


def test_oversized_descriptor_is_not_a_configured_secret(tmp_path, monkeypatch):
    secret = tmp_path / "operator.json"
    secret.touch()
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))
    assert not is_operator_secret_read_path(Path(f"/dev/fd/{1 << 128}"))


def test_unexpected_descriptor_lookup_failure_is_withheld(tmp_path, monkeypatch):
    secret = tmp_path / "operator.json"
    secret.touch()
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))
    ordinary = tmp_path / "ordinary.json"
    ordinary.touch()
    fstat = os.fstat

    with ordinary.open("rb") as stream:
        descriptor = stream.fileno()
        operand = Path(f"/dev/fd/{descriptor}")
        assert not is_operator_secret_read_path(operand)

        def broken_fstat(fd):
            if fd == descriptor:
                raise OSError(errno.EIO, "cannot verify descriptor identity")
            return fstat(fd)

        monkeypatch.setattr(os, "fstat", broken_fstat)
        assert is_operator_secret_read_path(operand)


def test_descriptor_configured_as_the_secret_is_withheld(tmp_path, monkeypatch):
    secret = tmp_path / "operator.json"
    secret.touch()
    resolve, stat = Path.resolve, Path.stat

    with secret.open("rb") as stream:
        operand = Path(f"/dev/fd/{stream.fileno()}")
        monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(operand))

        # On some filesystems /dev/fd/N is a device node, so stat on the
        # configured pathname does not identify the open file.
        def resolve_descriptor(path, **kwargs):
            return path if path == operand else resolve(path, **kwargs)

        def stat_descriptor(path, **kwargs):
            return stat(Path(os.devnull) if path == operand else path, **kwargs)

        monkeypatch.setattr(Path, "resolve", resolve_descriptor)
        monkeypatch.setattr(Path, "stat", stat_descriptor)
        assert is_operator_secret_read_path(operand)


def test_existing_case_distinct_entry_is_not_the_missing_configured_secret(tmp_path, monkeypatch):
    secret = tmp_path / "operator.json"
    ordinary = secret.with_name("OPERATOR.json")
    ordinary.write_text("ordinary fixture", encoding="utf-8")
    if secret.exists():
        pytest.skip("test requires case-distinct filenames")
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(secret))

    assert not is_operator_secret_read_path(ordinary)
    assert is_operator_secret_read_path(secret)


def test_configured_secret_is_not_exempted_as_an_artifact(tmp_path, monkeypatch):
    from mimir.access_control import _trigger_service_read_target_is_allowed
    from mimir.read_policy import framework_large_tool_results_root, protected_read_result_reason

    home = tmp_path.resolve()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    artifacts = framework_large_tool_results_root(home)
    artifacts.mkdir(parents=True)
    secret = artifacts / "OP-token.txt"
    secret.write_text("fixture content with no credential pattern", encoding="utf-8")
    _simulate_case_aliases(monkeypatch, secret)
    monkeypatch.setenv("MIMIR_MCP_SERVERS_PATH", str(artifacts / "op-token.txt"))

    assert protected_read_result_reason(secret) == "protected_name_match"
    assert not _trigger_service_read_target_is_allowed(
        _heartbeat(home).service_authority, "read_file", {"file_path": str(secret)},
    )


@pytest.mark.parametrize("path", ["core", "Core/note.md", "CORE/dir/new.md"])
def test_static_service_write_guard_protects_case_variants_of_core(path):
    from mimir.access_control import _is_static_service_protected_write_path

    assert _is_static_service_protected_write_path(Path(path), under_memory_root=True)
    assert not _is_static_service_protected_write_path(Path(path))
    assert not _is_static_service_protected_write_path(Path("core-notes"), under_memory_root=True)


@pytest.mark.parametrize("operation,args", [
    ("write", ("changed",)), ("edit", ("initial", "changed")), ("replace", ("changed",)),
    ("upload_files", ()),
])
@pytest.mark.parametrize("protected", ["scheduler", "scheduler-absolute", "git", "git-pointer"])
def test_backend_write_vetoes_match_filesystem_aliases(
    protected, operation, args, tmp_path, monkeypatch,
):
    from mimir.readonly_backend import WriteGuardBackend, _RootAwareFilesystemBackend

    home = tmp_path.resolve() / "home"
    home.mkdir()
    if protected.startswith("scheduler"):
        target = home / "SCHEDULER.yaml"
        home_alias = home.with_name("HOME")
        _simulate_case_aliases(monkeypatch, home, target, resolve_aliases=True)
        monkeypatch.setenv("MIMIR_HOME", str(home_alias))
        backend = WriteGuardBackend(home, ["memory"])
        backend._writable_roots.append(home)
        reason = "scheduler.yaml is managed"
        requested = (
            str(home_alias / target.name)
            if protected == "scheduler-absolute" else f"/{target.name}"
        )
    else:
        metadata = home / ".GIT"
        target = metadata
        if protected == "git":
            metadata.mkdir()
            target = metadata / "config"
        _simulate_case_aliases(monkeypatch, metadata)
        backend = _RootAwareFilesystemBackend(root_dir=home, virtual_mode=True)
        reason = "git_metadata_readonly"
        requested = "/" + target.relative_to(home).as_posix()
    target.write_text("initial", encoding="utf-8")
    if operation == "upload_files":
        result = backend.upload_files([(requested, b"changed")])[0]
        assert result.error == "permission_denied"
    else:
        result = getattr(backend, operation)(requested, *args)
        assert reason in result.error
    assert target.read_text(encoding="utf-8") == "initial"
    assert backend.write("/memory/allowed.md", "allowed").error is None


def test_distinct_git_directory_on_case_sensitive_disk_stays_writable(tmp_path):
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    metadata = tmp_path / ".git"
    separate = tmp_path / ".GIT"
    metadata.mkdir()
    if separate.exists():
        pytest.skip("test requires distinct directory entries for .git and .GIT")
    separate.mkdir()
    backend = _RootAwareFilesystemBackend(root_dir=tmp_path, virtual_mode=True)

    assert backend.write("/.GIT/ordinary.md", "allowed").error is None
    assert (separate / "ordinary.md").read_text(encoding="utf-8") == "allowed"
    assert backend.write("/.git/ordinary.md", "withheld").error == "Write denied: git_metadata_readonly"


@pytest.mark.parametrize("protection", ["resolved", "requested", "identity"])
def test_backend_git_metadata_vetoes_each_path_independently(protection, tmp_path, monkeypatch):
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    root = tmp_path.resolve()
    if protection == "resolved":
        metadata = root / ".GIT"
        hooks = metadata / "hooks"
        hooks.mkdir(parents=True)
        (root / "visible-hooks").symlink_to(hooks, target_is_directory=True)
        _simulate_case_aliases(monkeypatch, metadata)
        requested, target = "/visible-hooks/new.txt", hooks / "new.txt"
    elif protection == "requested":
        metadata = root / "storage" / "metadata"
        metadata.mkdir(parents=True)
        git_entry = root / ".GIT"
        git_entry.symlink_to(metadata, target_is_directory=True)
        _simulate_case_aliases(monkeypatch, git_entry)
        requested, target = "/.GIT/config", metadata / "config"
    else:
        metadata = root / "metadata"
        metadata.mkdir()
        (root / ".git").symlink_to(metadata, target_is_directory=True)
        requested, target = "/metadata/config", metadata / "config"

    backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
    assert backend.write(requested, "withheld").error == "Write denied: git_metadata_readonly"
    assert not target.exists()


def test_backend_git_metadata_vetoes_case_alias_with_lookup_error(tmp_path, monkeypatch):
    from mimir.readonly_backend import _RootAwareFilesystemBackend

    root = tmp_path.resolve()
    variant = root / ".GIT"
    variant.mkdir()
    samefile = Path.samefile

    def broken_lookup(path, other):
        if path == variant and other == root / ".git":
            raise OSError(errno.EIO, "unverified Git directory identity")
        return samefile(path, other)

    monkeypatch.setattr(Path, "samefile", broken_lookup)
    backend = _RootAwareFilesystemBackend(root_dir=root, virtual_mode=True)
    assert backend.write("/.GIT/config", "withheld").error == "Write denied: git_metadata_readonly"
    assert not (variant / "config").exists()
    assert backend.write("/ordinary.md", "allowed").error is None


@pytest.mark.parametrize("virtual", [False, True])
def test_non_admin_can_read_attachments_without_widening_home(
    virtual: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    (home / "state").mkdir(parents=True)
    attachment = home / "attachments" / "fetch-cache" / "paper.txt"
    attachment.parent.mkdir(parents=True)
    attachment.write_text("extracted text\n", encoding="utf-8")
    private = home / "private" / "notes.txt"
    private.parent.mkdir()
    private.write_text("private\n", encoding="utf-8")
    scratch = home / "scratch" / "notes.txt"
    scratch.parent.mkdir()
    scratch.write_text("scratch\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))

    requested = "/attachments/fetch-cache/paper.txt" if virtual else str(attachment)
    assert resolve_non_admin_read_target(requested, scan_file=True) == attachment
    assert resolve_non_admin_read_target(str(home)) is None
    assert resolve_non_admin_read_target(str(private), scan_file=True) is None
    assert resolve_non_admin_read_target(str(scratch), scan_file=True) is None


@pytest.mark.parametrize("cache_name", ["fetch-cache", "Fetch-Cache"])
def test_non_admin_attachment_root_refuses_symlink_escape(
    cache_name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    attachments = home / "attachments"
    (home / "state").mkdir(parents=True)
    attachments.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "private.txt"
    target.write_text("private\n", encoding="utf-8")
    (attachments / "escape").symlink_to(outside, target_is_directory=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))

    assert resolve_non_admin_read_target(
        "/attachments/escape/private.txt", scan_file=True,
    ) is None

    # Being independently readable as memory does not authorize leaving the
    # specific attachment root selected by the caller.
    note = home / "memory" / "shared.md"
    note.parent.mkdir()
    note.write_text("shared notes", encoding="utf-8")
    fetch_cache = attachments / cache_name
    fetch_cache.mkdir()
    _simulate_case_aliases(monkeypatch, fetch_cache)
    (fetch_cache / "escape-to-memory").symlink_to(note.parent, target_is_directory=True)
    assert resolve_non_admin_read_target(str(note), scan_file=True) == note
    assert resolve_non_admin_read_target(
        str(fetch_cache / "escape-to-memory" / note.name), scan_file=True,
    ) is None


@pytest.mark.parametrize("selected", [False, True])
def test_derived_lease_read_root_is_coding_only(selected, tmp_path, monkeypatch):
    from mimir.access_control import _configured_file_write_roots

    home = tmp_path / "home"
    home.mkdir()
    lease_root = tmp_path / "leases"
    lease_root.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", "")
    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    if selected:
        _require_cultivate_plugin()
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate" if selected else "")
    baseline = configured_non_admin_read_roots()
    write_roots = _configured_file_write_roots()
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lease_root))

    enabled = selected
    assert derived_pr_checkout_read_root() == (lease_root if enabled else None)
    roots = configured_non_admin_read_roots()
    assert (lease_root in roots) is enabled
    assert tuple(root for root in roots if root != lease_root) == baseline
    assert _configured_file_write_roots() == write_roots


@pytest.mark.parametrize("invalid", [
    "unset", "empty", "relative", "missing", "file", "symlink", "loop",
    "system", "home", "traversal", "mode",
])
def test_invalid_lease_root_does_not_extend_read_policy(invalid, tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    leases = tmp_path / "leases"
    leases.mkdir()
    regular = tmp_path / "file"
    regular.write_text("not a directory")
    alias = tmp_path / "alias"
    alias.symlink_to(leases, target_is_directory=True)
    loop = tmp_path / "loop"
    loop.symlink_to(loop)
    values = {
        "empty": " ", "relative": "leases", "missing": str(tmp_path / "missing"),
        "file": str(regular), "symlink": str(alias), "loop": str(loop),
        "system": "/", "home": str(home),
        "traversal": str(leases / ".." / "leases"), "mode": f"{leases}:rw",
    }
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", "")
    _require_cultivate_plugin()
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.delenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", raising=False)
    baseline = configured_non_admin_read_roots()
    if invalid != "unset":
        monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", values[invalid])
    assert derived_pr_checkout_read_root() is None
    assert configured_non_admin_read_roots() == baseline
    assert not (tmp_path / "missing").exists()


def test_derived_lease_known_root_preserves_absolute_paths(tmp_path, monkeypatch):
    import mimir.read_policy as policy

    home = tmp_path / "home"
    (home / "state").mkdir(parents=True)
    physical = tmp_path / "physical"
    (physical / "leases").mkdir(parents=True)
    alias = tmp_path / "alias"
    alias.symlink_to(physical, target_is_directory=True)
    root = physical / "leases"
    lexical = alias / "leases"
    target = root / "source.py"
    target.write_text("print('public')\n")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", "")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lexical))
    _require_cultivate_plugin()
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    roots = configured_non_admin_read_roots()
    assert root in roots and lexical in roots
    # Isolate derived-root routing from the unrelated broad /tmp default.
    monkeypatch.setattr(policy, "configured_non_admin_read_roots", lambda: tuple(
        path for path in configured_non_admin_read_roots() if path != Path("/tmp")
    ))
    for requested in (target, lexical / target.name):
        assert policy.resolved_read_target_from_arguments(
            "read_file", {"file_path": str(requested)},
        ) == str(target)
        assert resolve_non_admin_read_target(str(requested), scan_file=True) == target
    outside = physical / "outside.txt"
    outside.write_text("private\n")
    (root / "escape").symlink_to(outside)
    assert resolve_non_admin_read_target(str(root / "escape"), scan_file=True) is None
    assert resolve_non_admin_read_target(str(root / ".." / outside.name)) is None
    protected = root / ".env"
    protected.write_text("private\n")
    assert resolve_non_admin_read_target(str(protected), scan_file=True) is None
    monkeypatch.setenv("MIMIR_PLUGINS", "")
    assert policy.resolved_read_target_from_arguments(
        "read_file", {"file_path": str(target)},
    ) == str(home / str(target).lstrip("/"))


@pytest.mark.parametrize("escape", ["symlink", "traversal"])
def test_derived_lease_read_containment(escape, tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "state").mkdir(parents=True)
    physical = tmp_path / "physical"
    root = physical / "leases"
    root.mkdir(parents=True)
    alias = tmp_path / "alias"
    alias.symlink_to(physical, target_is_directory=True)
    lexical = alias / "leases"
    outside = physical / "outside.txt"
    outside.write_text("outside lease\n")
    (root / "escape").symlink_to(outside)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", "")
    _require_cultivate_plugin()
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(lexical))
    requested = lexical / ("escape" if escape == "symlink" else "../outside.txt")
    # Keep /tmp enabled: a missing narrow lexical root must not fall back to it.
    assert resolve_non_admin_read_target(str(requested), scan_file=True) is None


def test_derived_lease_does_not_expand_write_configuration(tmp_path, monkeypatch):
    import os

    from mimir.access_control import _configured_file_write_roots

    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "leases"
    root.mkdir()
    monkeypatch.setenv("MIMIR_HOME", str(home))
    monkeypatch.setenv("MIMIR_FILE_TOOL_ROOTS", "")
    _require_cultivate_plugin()
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    monkeypatch.setenv("MIMIR_PR_CHECKOUT_LEASE_ROOT", str(root))
    before = _configured_file_write_roots()
    assert root in configured_non_admin_read_roots()
    assert _configured_file_write_roots() == before
    assert os.environ["MIMIR_FILE_TOOL_ROOTS"] == ""


def test_non_admin_attachment_grant_is_scoped_to_the_fetch_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the fetch cache is admitted, not `attachments/` as a whole.

    `attachments/inbound` holds files delivered by whichever channel sent them,
    so a generic home root would let a turn on one channel read another
    channel's uploads. The fetch cache holds tool-produced derivatives of
    content this agent fetched itself, including the extracted PDF text that
    `fetch_url` returns as `text_path`.
    """
    home = tmp_path / "home"
    cache = home / "attachments" / "fetch-cache"
    inbound = home / "attachments" / "inbound"
    (home / "state").mkdir(parents=True)
    cache.mkdir(parents=True)
    inbound.mkdir(parents=True)
    (cache / "extracted.txt").write_text("cached\n", encoding="utf-8")
    (inbound / "upload.txt").write_text("someone else's file\n", encoding="utf-8")
    (home / "attachments" / "loose.txt").write_text("loose\n", encoding="utf-8")
    monkeypatch.setenv("MIMIR_HOME", str(home))

    assert not is_protected_read_path(cache / "extracted.txt")
    assert resolve_non_admin_read_target(
        "/attachments/fetch-cache/extracted.txt", scan_file=True,
    ) is not None

    assert is_protected_read_path(inbound / "upload.txt")
    assert resolve_non_admin_read_target(
        "/attachments/inbound/upload.txt", scan_file=True,
    ) is None

    assert is_protected_read_path(home / "attachments" / "loose.txt")
    assert resolve_non_admin_read_target(
        "/attachments/loose.txt", scan_file=True,
    ) is None
    assert resolve_non_admin_read_target(str(home / "attachments")) is None
