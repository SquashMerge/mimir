from __future__ import annotations

from pathlib import Path

import pytest

from mimir.read_policy import (
    _has_protected_read_name,
    configured_non_admin_read_roots,
    derived_pr_checkout_read_root,
    is_memory_read_path_allowed,
    is_protected_read_path,
    protected_read_denial_reason,
    resolve_non_admin_read_target,
)


def _require_cultivate_plugin() -> None:
    """Source-path imports do not prove the optional provider is installed."""
    from mimir.plugins.discovery import discover_plugins

    if not any(candidate.name == "cultivate" for candidate in discover_plugins(enable="")):
        pytest.skip("Cultivate plugin entry point is not installed")
    pytest.importorskip("mimir_cultivate")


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
    # The spelling must be in memory/ too, not only the place it leads to.
    (home / "state").mkdir()
    (home / "state" / "alias").symlink_to(home / "memory", target_is_directory=True)
    assert not is_memory_read_path_allowed(home / "state" / "alias" / "missing.md", auth)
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


def _file_tools(home: Path, event, *, enforce: bool):
    """Call the live file tools behind the live tool gate, as one turn does."""
    import time

    from langchain.agents.middleware import ToolCallRequest
    from langchain_core.messages import ToolMessage
    from langgraph.prebuilt import ToolRuntime

    from mimir._context import reset_current_turn, set_current_turn
    from mimir.access_control import create_auth_context
    from mimir.agent import _initialize_ifc_labels
    from mimir.models import TurnContext
    from mimir.readonly_backend import MimirFilesystemMiddleware, WriteGuardBackend
    from mimir.tools.budget_gate import BudgetGateMiddleware

    labels = _initialize_ifc_labels(event)
    auth = create_auth_context(event, enforce=enforce, ifc_labels=labels)
    turn = TurnContext(
        turn_id="t-files", session_id=event.channel_id, trigger=event.trigger,
        channel_id=event.channel_id, started_at=time.monotonic(), tool_call_budget=1000,
    )
    turn.auth_context, turn.ifc_labels = auth, labels
    backend = WriteGuardBackend(home, ["memory"], guard_outside_root=True)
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
])
def test_scheduled_tick_is_told_that_a_readable_memory_path_is_missing(
    enforce, path, tmp_path, monkeypatch, middleware_event_logger,
):
    home = (tmp_path / "home").resolve()
    (home / "memory" / "channels" / "other").mkdir(parents=True)
    (home / "memory" / "file.md").write_text("text\n", encoding="utf-8")
    (home / "memory" / "link").symlink_to(home / "memory" / "channels" / "other")
    monkeypatch.setenv("MIMIR_HOME", str(home))
    call = _file_tools(home, _scheduled_tick(home), enforce=enforce)

    for spelling in (path, path[1:], str(home) + path):
        shown = spelling if spelling.startswith("/") else "/" + spelling
        assert _read_answers(call, spelling) == {
            "read_file": f"Error: File '{shown}' not found",
            "ls": f"Error: Directory '{shown}' not found or not a directory",
            "glob": "No files found",
            "grep": "No matches found",
        }


@pytest.mark.parametrize("enforce", [False, True])
@pytest.mark.parametrize(("turn", "path"), [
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
])
def test_refused_memory_path_does_not_disclose_whether_it_exists(
    enforce, turn, path, tmp_path, monkeypatch, middleware_event_logger,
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


def _read_authorizer(event):
    """Return the authorization layer's own answer, without the file backend."""
    from types import SimpleNamespace

    from mimir.access_control import _trigger_service_read_target_is_allowed

    service = event.service_authority
    auth = SimpleNamespace(channel_id=event.channel_id, service_authority=service)

    def allowed(path: str, **kwargs) -> bool:
        return _trigger_service_read_target_is_allowed(
            service, "read_file", {"file_path": path}, auth_context=auth, **kwargs,
        )

    return allowed


@pytest.mark.parametrize(("path", "expected"), [
    ("/memory/x.md", True),
    ("/memory/channels/scheduler:heartbeat/x.md", True),
    ("/memory/channels/other/x.md", False),
    ("/memory/.git/x.md", False),
    ("/memory/server.key", False),
])
def test_missing_memory_path_is_authorized_like_an_existing_one(
    path, expected, tmp_path, monkeypatch,
):
    home = (tmp_path / "home").resolve()
    target = home / path[1:]
    monkeypatch.setenv("MIMIR_HOME", str(home))
    allowed = _read_authorizer(_heartbeat(home))

    assert allowed(path) is expected
    target.parent.mkdir(parents=True)
    target.write_text("text\n", encoding="utf-8")
    assert allowed(path) is expected


def test_missing_memory_exemption_stays_out_of_shell_and_external_roots(
    tmp_path, monkeypatch,
):
    from mimir import access_control

    home = (tmp_path / "home").resolve()
    (home / "memory").mkdir(parents=True)
    monkeypatch.setenv("MIMIR_HOME", str(home))
    allowed = _read_authorizer(_heartbeat(home))

    assert allowed("/memory/gone.md")
    assert not allowed("/memory/gone.md", shell_roots=True)
    assert not allowed("/memory/gone/../gone.md")
    # The file router sends /memory/... to an external root mounted there.
    monkeypatch.setattr(access_control, "_configured_file_roots", lambda: [Path("/memory")])
    assert not allowed("/memory/gone.md")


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


def test_non_admin_attachment_root_refuses_symlink_escape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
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
