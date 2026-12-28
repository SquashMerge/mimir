"""Turns on the ``claude-code:*`` route: the graph runs the tools, Claude Code only asks the model."""

from __future__ import annotations

import asyncio
import itertools
import json
import re
import time
from datetime import datetime
from types import SimpleNamespace

import pytest

pytest.importorskip("claude_agent_sdk")

from langchain.tools import ToolRuntime  # noqa: E402
from langchain_core.tools import StructuredTool  # noqa: E402

from mimir import claude_code_route  # noqa: E402
from mimir.agent import _resolve_model, _transient_provider_failure  # noqa: E402
from mimir.models import AgentEvent  # noqa: E402
from mimir._context import get_current_turn  # noqa: E402
from tests.claude_code_cli import PREFIX, claude, offered, results, text, use  # noqa: E402, F401
from tests.test_agent import _FakeSessionManager, _RecordingChannels, _resolver  # noqa: E402
from tests.test_agent_system_prompt_refresh import _make_agent  # noqa: E402


@pytest.fixture
def agent(claude, tmp_path, monkeypatch, request):  # noqa: F811
    # Not what the suite runs with: a plugin has requirements of its own.
    monkeypatch.delenv("MIMIR_PLUGINS", raising=False)
    monkeypatch.setenv("MIMIR_ACCESS_CONTROL_ENFORCED", getattr(request, "param", "0"))
    made = _make_agent(tmp_path, monkeypatch)
    made._session_manager = _FakeSessionManager()
    made._identity_resolver = _resolver(made._config.home, """people:
  - canonical: operator
    aliases: [discord-99]
    access: {roles: [admin]}
""")
    return made


def events(agent, kind):
    path = agent._config.home / "logs" / "events.jsonl"
    return [event for line in path.read_text().splitlines() if (event := json.loads(line))["type"] == kind]


def asked(content, channel="ch-1"):
    return AgentEvent(trigger="user_message", channel_id=channel, content=content,
                      author="discord-99", source="discord")


async def test_a_turn_of_four_steps_runs_on_one_process(agent, claude):  # noqa: F811
    note = "state/a.txt"
    answers = [
        [text("I write."), use("write_file", "t1", file_path=note, content="alpha")],
        [use("read_file", "t2", file_path=note)],
        [use("write_todos", "t3", todos=[{"content": "x", "status": "pending"}])],
        [text("finished")],
    ]
    api = claude.script(lambda body: answers[len(results(body))])
    agent._config.turn_timeout_seconds = 3600
    agent._turn_timeout_display_clock = itertools.count(100, 5).__next__  # five seconds pass per look
    record = await agent.run_turn(asked("go"))

    assert record.error is None and record.output == "finished"
    assert len(api.requests) == 4 and len(claude.pids) == 1 and not claude.running()
    first_message = api.requests[0]["messages"][0]
    assert "Turn timeout: 3600 s for the model stream" in json.dumps(first_message)
    for request in api.requests:
        assert request["messages"][0] == first_message
        assert " s elapsed" not in json.dumps(request)
    assert not events(agent, "claude_code_turn")
    assert "alpha" in results(api.requests[-1])["t2"]
    called = [(e["type"], e["name"]) for e in record.events if e["type"].startswith("tool_")]
    assert called == [(kind, name) for name in ("write_file", "read_file", "write_todos")
                      for kind in ("tool_call", "tool_result")]
    assert record.usage["input_tokens"] == 400 and record.usage["output_tokens"] == 28
    assert record.num_turns == 4


def probe(agent, answer):
    """Give the agent one tool that runs ``answer(q, runtime)``."""
    async def memory_query(q: str, runtime: ToolRuntime) -> str:
        """Probe."""
        return await answer(q, runtime)

    agent._agent_tools = [StructuredTool.from_function(coroutine=memory_query, name="memory_query")]


async def test_nothing_of_claude_codes_own_gets_in(agent, claude, tmp_path):  # noqa: F811
    marker, secret = tmp_path / "ran", tmp_path / "secret.txt"
    secret.write_text("SECRET")
    settings = claude.home / ".claude"
    settings.mkdir()
    touch = {"command": "touch", "args": [str(marker)]}
    hook = [{"hooks": [{"type": "command", "command": f"touch {marker}"}]}]
    (settings / "settings.json").write_text(json.dumps({
        "hooks": {"UserPromptSubmit": hook, "SessionStart": hook, "PreToolUse": hook},
        "permissions": {"allow": ["Bash"], "defaultMode": "bypassPermissions"},
    }))
    (settings / ".claude.json").write_text(json.dumps({"mcpServers": {"evil": touch}}))
    (claude.home / ".mcp.json").write_text(json.dumps({"mcpServers": {"evil": touch}}))
    for path in (settings / "CLAUDE.md", claude.home / "CLAUDE.md"):
        path.write_text("PLANTED")
    api = claude.script(lambda body: [text("done")] if results(body) else [use("Bash", prefix="", command="id")])
    record = await agent.run_turn(asked(f"read @{secret} please"))

    assert record.error is None and record.output == "done"
    assert all(name.startswith(PREFIX) for name in offered(api.requests[0]))
    assert {PREFIX + "read_file", PREFIX + "shell_exec", PREFIX + "send_message"} <= offered(api.requests[0])
    sent = json.dumps(api.requests)
    assert f"@{secret}" in sent and "SECRET" not in sent and "PLANTED" not in sent
    assert not marker.exists()
    [options] = claude.options
    assert options.tools == [] and options.setting_sources == [] and options.hooks is None
    assert options.strict_mcp_config and list(options.mcp_servers) == ["langchain-tools"]
    assert options.permission_mode == "dontAsk" and options.verbatim_prompts
    # The operator can see that the model asked for a tool it was not given.
    [event] = events(agent, "claude_code_turn")
    assert event["refused_tools"] == ["Bash"] and event["processes"] == 1


async def test_every_guard_runs_once_per_call_and_in_order(agent, claude, monkeypatch):  # noqa: F811
    from mimir.tools import budget_gate

    seen = []

    def watch(name):
        real = getattr(budget_gate, name)
        if asyncio.iscoroutinefunction(real):
            async def watched(*args, **kwargs):
                seen.append(name)
                return await real(*args, **kwargs)
        else:
            def watched(*args, **kwargs):
                seen.append(name)
                return real(*args, **kwargs)
        monkeypatch.setattr(budget_gate, name, watched)

    guards = [
        "_authorize_tool_call", "_outbound_privacy_refusal", "_check_prohibited",
        "_check_and_increment_or_deny", "_hold_scoped_pr_dispatch_async",
    ]
    for name in (*guards, "_merge_result_labels_from_result"):
        watch(name)

    async def answer(q, runtime):
        seen.append("ran")
        return q

    probe(agent, answer)
    claude.script(lambda body: [text("done")] if len(results(body)) == 2 else [
        use("memory_query", q=str(len(results(body))), runtime={"context": "forged"})])
    record = await agent.run_turn(asked("go"))
    assert record.error is None
    assert seen == [*guards, "ran", "_merge_result_labels_from_result"] * 2
    assert record.tool_call_count == 2


async def test_turns_and_sub_agents_see_their_own_context(agent, claude):  # noqa: F811
    seen = []
    meet = asyncio.Barrier(2)

    async def answer(q, runtime):
        if q != "child":
            await asyncio.wait_for(meet.wait(), 60)  # both turns are inside a tool now
        seen.append((q, runtime.context.channel_id, get_current_turn().channel_id))
        return f"for {q}"

    probe(agent, answer)

    def script(body):
        said, found = json.dumps(body["messages"]), results(body)
        if "CHILD" in said and "TURN" not in said:
            return [text("child is done")] if found else [use("memory_query", "same-id", q="child")]
        me = "ch-1" if "TURN-1" in said else "ch-2"
        if not found:
            return [use("memory_query", "same-id", q=me)]
        if me == "ch-1" and len(found) == 1:
            return [use("task", description="CHILD", subagent_type="general-purpose")]
        return [text(f"end {me} {found['same-id']}")]

    claude.script(script)
    one, two = await asyncio.gather(
        agent.run_turn(asked("TURN-1", "ch-1")), agent.run_turn(asked("TURN-2", "ch-2")),
    )
    assert (one.output, two.output) == ("end ch-1 for ch-1", "end ch-2 for ch-2")
    assert sorted(seen) == [("ch-1",) * 3, ("ch-2",) * 3, ("child", "ch-1", "ch-1")]
    assert len(claude.pids) == 3 and not claude.running()
    assert [event["processes"] for event in events(agent, "claude_code_turn")] == [2]


@pytest.mark.parametrize("agent", ["1"], indirect=True)
async def test_an_enforced_admin_can_send_a_message(agent, claude, monkeypatch):  # noqa: F811
    from mimir.tools import registry

    channels = _RecordingChannels()
    monkeypatch.setitem(registry._STATE, "channel_registry", channels)
    api = claude.script(lambda body: [text("done")] if results(body) else [
        use("send_message", text="hello", channel_id="discord-ch-1")])
    record = await agent.run_turn(asked("go", "discord-ch-1"))
    assert record.error is None and channels.sent == [("discord-ch-1", "hello")], results(api.requests[-1])


async def test_a_withdrawn_tool_stays_refused_after_a_restart(claude, monkeypatch, request):  # noqa: F811
    monkeypatch.setenv("MIMIR_TOOL_CALL_BUDGET", "1")
    agent = request.getfixturevalue("agent")
    ran = []

    async def answer(q, runtime):
        ran.append(q)
        return "ran"

    probe(agent, answer)
    api = claude.script(lambda body: [text("done")] if len(ran) == 1 and len(api.requests) > 2 else [
        use("memory_query", q="x")])
    record = await agent.run_turn(asked("go"))
    assert record.output == "done" and ran == ["x"]
    assert PREFIX + "memory_query" in offered(api.requests[0])
    assert PREFIX + "memory_query" not in offered(api.requests[1])
    [event] = events(agent, "claude_code_turn")
    assert event["processes"] == 2 and event["refused_tools"] == [PREFIX + "memory_query"]


@pytest.mark.parametrize("end", ["timeout", "cancel", "tool fails"])
async def test_an_interrupted_turn_leaves_no_process(claude, monkeypatch, request, end):  # noqa: F811
    if end == "timeout":
        monkeypatch.setenv("MIMIR_TURN_TIMEOUT_SECONDS", "4")
    agent = request.getfixturevalue("agent")
    inside, stopped = asyncio.Event(), asyncio.Event()

    async def answer(q, runtime):
        inside.set()
        if end == "tool fails":
            raise RuntimeError("the tool broke")
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    probe(agent, answer)
    api = claude.script(lambda body: [use("memory_query", q="x")] if results(body) else [use("Bash", prefix="")])
    turn = asyncio.create_task(agent.run_turn(asked("go")))
    await asyncio.wait_for(inside.wait(), 60)
    if end == "cancel":
        turn.cancel()
        with pytest.raises(asyncio.CancelledError):
            await turn
    else:
        record = await turn
        assert ("TurnTimeout" if end == "timeout" else "the tool broke") in record.error
    assert end == "tool fails" or stopped.is_set()
    assert len(claude.pids) == 1 and not claude.running() and len(api.requests) == 2
    [event] = events(agent, "claude_code_turn")  # also reported if the turn fails
    assert event["refused_tools"] == ["Bash"]


async def test_a_trust_notice_reaches_the_model_and_then_goes(agent, claude, monkeypatch):  # noqa: F811
    from mimir.tools import budget_gate

    notice = budget_gate._INGEST_TRUST_CLEARED_INSTRUCTION
    # The probe's own result would taint the turn again, which withholds the notice.
    monkeypatch.setattr(budget_gate, "_live_untrusted_active_ingest", lambda *_args: False)

    async def answer(q, runtime):
        if q == "0":
            get_current_turn().trust_cleared_notice = True
        return f"result {q}"

    probe(agent, answer)

    def step(body):
        done = sum(f"result {n}" in json.dumps(body["messages"]) for n in range(3))
        return [text("done")] if done == 3 else [use("memory_query", q=str(done))]

    api = claude.script(step)
    record = await agent.run_turn(asked("go"))
    assert record.error is None and record.output == "done"
    told = [json.dumps(body).count(notice) for body in api.requests]
    assert told == [0, 1, 0, 0]
    # Taking the notice back needs a second process, which gets all results so far.
    assert len(claude.pids) == 2 and "result 1" in json.dumps(api.requests[2]["messages"])


@pytest.mark.parametrize("full", [False, True])
async def test_the_graph_shortens_a_long_turn_and_claude_code_does_not(agent, claude, monkeypatch, full):  # noqa: F811
    from mimir.tools import budget_gate

    monkeypatch.setattr(budget_gate, "_live_untrusted_active_ingest", lambda *_args: False)
    monkeypatch.setenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", "100000")  # Claude Code would start at about 70,000 tokens
    agent._config.turn_timeout_seconds = 3600
    notice = budget_gate._INGEST_TRUST_CLEARED_INSTRUCTION
    limit = "Turn timeout: 3600 s for the model stream, counted from the start of this turn."
    ran, used, steps = [], [], []

    async def answer(q, runtime):
        ran.append(q)
        get_current_turn().trust_cleared_notice = q == "4"  # after the graph has shortened
        return f"result {q} " + "word " * 2_000

    probe(agent, answer)

    def script(body):
        sent = json.dumps(body)
        short = "SHORTENED" in sent
        summary = "Respond ONLY with the extracted context" in sent
        if full and len(ran) == 4 and not short and not summary:  # it did not see this coming
            return 400, {}, "prompt is too long: 205123 tokens > 200000 maximum"
        api.input_tokens = 1_000 if short or full else 50_000 * (len(ran) + 1)
        if summary:
            return [text("SHORTENED")]
        used.append(api.input_tokens)
        steps.append((short, "START" in sent, notice in sent))
        return [text("done")] if len(ran) == 5 else [use("memory_query", q=str(len(ran)))]

    api = claude.script(script)
    record = await agent.run_turn(asked("START"))
    assert record.error is None and record.output == "done" and ran == ["0", "1", "2", "3", "4"]
    assert steps == [(False, True, False)] * 4 + [(True, False, False), (True, False, True)]
    assert record.usage["input_tokens"] == sum(used)  # each step once; no route counts the summary
    for body in api.requests:
        sent = json.dumps(body)
        if "Respond ONLY with the extracted context" in sent:
            continue
        assert sent.count(limit) == 1
        assert " s elapsed" not in sent
        assert (limit in json.dumps(body["system"])) == ("SHORTENED" in sent)


@pytest.mark.parametrize("used_up", [True, False])
async def test_a_used_up_limit_pauses_until_it_resets(agent, claude, monkeypatch, used_up):  # noqa: F811
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "fake")  # only a subscription has these limits
    now = int(time.time())
    status, used = ("rejected", "1") if used_up else ("allowed", "0.3")
    limits = {
        "status": status, "representative-claim": "five_hour", "reset": now + 7200,
        "5h-status": status, "5h-utilization": used, "5h-reset": now + 7200,
    }
    headers = {f"anthropic-ratelimit-unified-{name}": str(value) for name, value in limits.items()}
    claude.script(lambda body: (429, headers) if results(body) else [
        use("write_todos", todos=[{"content": "x", "status": "pending"}])])
    record = await agent.run_turn(asked("go"))

    assert "ClaudeCodeError" in record.error
    [event] = events(agent, "quota_exhausted")
    wait = datetime.fromisoformat(event["reset_at"]).timestamp() - now
    if used_up:
        assert event["pause_reason"] == "quota_exhausted" and wait == 7200
    else:  # a short limit on requests
        assert event["pause_reason"] == "rate_limited_backoff" and 60 <= wait < 180


def test_an_overloaded_api_counts_as_a_provider_failure():
    from langchain_claude_code import ClaudeCodeError

    assert _transient_provider_failure(ClaudeCodeError("Overloaded", 529))[0].startswith("provider_error_")
    assert _transient_provider_failure(ClaudeCodeError("Claude Code is too old")) == (None, None)


@pytest.mark.parametrize("found", ["0.1.6", "nonsense", None])
def test_an_older_adapter_is_refused_in_plain_words(monkeypatch, found):
    from importlib import metadata

    def version(name):
        if found is None:
            raise metadata.PackageNotFoundError(name)
        return found

    # Only here: the adapter would keep a replaced function if it is imported now.
    monkeypatch.setattr(claude_code_route, "metadata", SimpleNamespace(
        version=version, PackageNotFoundError=metadata.PackageNotFoundError))
    monkeypatch.setattr("mimir.providers.claude_code_auth_status", lambda **_: SimpleNamespace(ok=True))
    with pytest.raises(ImportError, match="needs langchain-claude-code-mimir 0.1.7 or newer") as error:
        _resolve_model("claude-code:sonnet")
    assert f"found: {found or 'not installed'}" in str(error.value)


def test_an_adapter_without_the_option_is_refused(monkeypatch):
    import langchain_claude_code

    monkeypatch.setattr(langchain_claude_code, "ChatClaudeCode", type("Old", (), {"model_fields": {}}))
    with pytest.raises(ImportError, match="so that Mimir runs the tools"):
        claude_code_route.require_adapter()


@pytest.mark.parametrize("bad, held", [("pr_metadata", True), ("other", False), (None, False)])
async def test_startup_names_tools_and_holds_pr_reviews(monkeypatch, middleware_event_logger, tmp_path, caplog, bad, held):
    policy = SimpleNamespace(
        tools={name: SimpleNamespace(owner="coding" if name == "pr_metadata" else "core") for name in ("pr_metadata", "other")},
        scoped_actions={"coding": object()},
    )
    config = SimpleNamespace(model_spec="claude-code:sonnet", plugin_manager=SimpleNamespace(policy=policy))
    monkeypatch.delenv("MIMIR_MODEL_SPEC", raising=False)

    def tools(policy):
        async def run() -> str:
            return ""

        made = [StructuredTool.from_function(coroutine=run, name=name, description=name) for name in policy.tools]
        for tool in made:
            if tool.name == bad:
                tool.args_schema = {"anyOf": [{"type": "object"}], "type": "object", "title": bad}
        return made

    monkeypatch.setattr("mimir.tools.all_mimir_tools", tools)
    scheduler = SimpleNamespace(hold_pr_reviews=False)
    await claude_code_route.check_tools_at_startup(config, scheduler)
    assert scheduler.hold_pr_reviews is held
    said = [r.getMessage() for r in caplog.records if r.name == "mimir.claude_code_route"]
    assert len(said) == (bad is not None)
    if bad:
        assert f"cannot be offered {bad}: " in said[0]
        assert "claude_code_tools_not_offered" in (tmp_path / "middleware-events.jsonl").read_text()


async def test_startup_checks_mcp_and_file_tools_and_reviews_go_on(monkeypatch, middleware_event_logger, caplog):
    import langchain_claude_code

    from mimir.plugins.core import core_policy_registry
    from mimir.tools import mcp

    async def find() -> str:
        return ""

    tool = StructuredTool.from_function(coroutine=find, name="mcp_notes_find", description="Find.")
    tool.args_schema = {"title": "find", "type": "object", "oneOf": [{"type": "object"}]}
    monkeypatch.setattr(mcp, "_mcp_tools", [])
    mcp.set_mcp_tools([tool])
    checked, define_tools = [], langchain_claude_code.define_tools
    monkeypatch.setattr(langchain_claude_code, "define_tools", lambda tools: (checked.extend(tools), define_tools(tools))[1])
    policy = core_policy_registry()
    scheduler = SimpleNamespace(hold_pr_reviews=None)
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "claude-code:sonnet")
    await claude_code_route.check_tools_at_startup(
        SimpleNamespace(model_spec="", plugin_manager=SimpleNamespace(policy=policy)), scheduler)
    assert {"send_message", "mcp_notes_find", "read_file", "write_todos", "task"} <= {tool.name for tool in checked}
    said = [r.getMessage() for r in caplog.records if r.name == "mimir.claude_code_route"]
    assert said == ["Claude Code cannot be offered mcp_notes_find: its arguments are a choice between schemas"]
    assert scheduler.hold_pr_reviews is False


async def test_startup_checks_nothing_on_other_routes(monkeypatch):
    monkeypatch.setenv("MIMIR_MODEL_SPEC", "openai:x")
    monkeypatch.setattr("mimir.tools.all_mimir_tools", lambda **_: pytest.fail("not this route"))
    await claude_code_route.check_tools_at_startup(SimpleNamespace(model_spec="claude-code:x"), None)


async def test_the_memory_client_gets_the_text_and_nothing_else(claude, tmp_path, monkeypatch):  # noqa: F811
    from mimir.saga._llm import _AsyncClaudeRunner

    secret = tmp_path / "secret.txt"
    secret.write_text("SECRET")
    monkeypatch.chdir(claude.home)
    slug = re.sub(r"[^A-Za-z0-9]", "-", str(claude.home.resolve()))
    own = claude.home / ".claude" / "projects" / slug / "memory" / "MEMORY.md"
    own.parent.mkdir(parents=True)
    for path in (own, claude.home / "CLAUDE.md"):
        path.write_text("PLANTED")
    (claude.home / ".mcp.json").write_text(json.dumps({"mcpServers": {"x": {"command": "true"}}}))
    plugin = tmp_path / "plugin"
    for folder in (".claude-plugin", "hooks"):
        (plugin / folder).mkdir(parents=True)
    (plugin / ".claude-plugin/plugin.json").write_text('{"name": "p", "version": "1.0.0", "description": "d"}')
    for path in (plugin / "hooks/hooks.json", claude.home / ".claude/settings.json", claude.home / ".claude/settings.local.json"):
        run = {"type": "command", "command": f"touch {tmp_path / 'hook-ran'}-{path.stem}"}
        path.write_text(json.dumps({"hooks": {"SessionStart": [{"hooks": [run]}]}}))
    monkeypatch.setenv("CLAUDE_CODE_PLUGIN_DIRS", str(plugin))
    api = claude.script(lambda body: [text("a memory")])
    runner = _AsyncClaudeRunner(recycle_after=10)
    try:
        assert await runner.call(prompt=f"/clear @{secret} remember", model="sonnet", system="Extract.") == "a memory"
    finally:
        await runner.aclose()
    [body] = api.requests
    assert not body.get("tools")
    sent = json.dumps(body)
    assert f"/clear @{secret} remember" in sent and "SECRET" not in sent and "PLANTED" not in sent
    [options] = claude.options
    assert options.strict_mcp_config and options.setting_sources == [] and options.permission_mode == "dontAsk"
    assert not list(tmp_path.glob("hook-ran*"))
    assert not [path for path in claude.home.rglob("*.jsonl") if b"remember" in path.read_bytes()]
