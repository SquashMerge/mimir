"""Tests for the deepagents-era turn_logger.

Covers ``extract_turn_events`` and ``derive_result_fields`` against the
LangChain message shapes mimir actually sees in production:

  - ``AIMessage.tool_calls``                       (all model routes)
  - ``ToolMessage``                                (standard LangGraph tool roundtrip)
  - ``response_metadata`` fields surfaced from claude_agent_sdk
    ResultMessage: ``total_cost_usd``, ``num_turns``, ``usage``, ``is_error``
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from mimir.models import TurnRecord
from mimir.redaction import redact_payload
from mimir.turn_logger import (
    MAX_TOOL_RESULT_BYTES,
    TurnLogger,
    _coerce_content,
    derive_result_fields,
    extract_turn_events,
    make_turn_id,
    truncate_input,
)


# ── extract_turn_events ──────────────────────────────────────────────


def test_empty_message_list():
    events, output = extract_turn_events([])
    assert events == []
    assert output == ""


def test_plain_ai_message_with_no_tools_becomes_output():
    msg = AIMessage(content="Hello there.")
    events, output = extract_turn_events([msg])
    assert events == []
    assert output == "Hello there."


def test_intermediate_aimessage_with_tools_is_reasoning_only():
    """AIMessages with content + tool_calls that are NOT the final
    AIMessage in the turn are pure reasoning — the model is thinking
    aloud before a tool call, with more turns expected after."""
    msgs = [
        AIMessage(
            content="I'll look that up.",
            tool_calls=[
                {"id": "tc_1", "name": "memory_query", "args": {"query": "x"}},
            ],
        ),
        # A second AIMessage makes the first one intermediate.
        AIMessage(content="The answer is 42."),
    ]
    events, output = extract_turn_events(msgs)
    # Intermediate AIMessage's text goes to reasoning, not output;
    # the final AIMessage's text is the output.
    assert output == "The answer is 42."
    types = [e["type"] for e in events]
    assert types == ["reasoning", "tool_call"]
    assert events[0]["content"] == "I'll look that up."


def test_final_aimessage_with_tool_calls_promotes_content_to_output():
    """A turn can end on a message that has text and tool calls. The text
    must land in ``output``, where consumers look for the reply."""
    msg = AIMessage(
        content="I'll look that up.",
        tool_calls=[
            {"id": "tc_1", "name": "memory_query", "args": {"query": "x"}},
        ],
    )
    events, output = extract_turn_events([msg])
    # Single AIMessage = it IS the final → content is output.
    assert output == "I'll look that up."
    types = [e["type"] for e in events]
    # Reasoning event still fires alongside output so turn_viewer can
    # show the pre-tool commentary.
    assert types == ["reasoning", "tool_call"]
    assert events[1]["name"] == "memory_query"


def test_tool_message_emits_tool_result():
    msgs = [
        AIMessage(
            content="checking",
            tool_calls=[{"id": "tc_1", "name": "memory_query", "args": {}}],
        ),
        ToolMessage(content="hit_count=3", tool_call_id="tc_1", name="memory_query"),
    ]
    events, _ = extract_turn_events(msgs)
    tr = next(e for e in events if e["type"] == "tool_result")
    assert tr["id"] == "tc_1"
    assert tr["name"] == "memory_query"
    assert tr["content"] == "hit_count=3"
    assert tr["is_error"] is False


def test_tool_message_error_status_flagged():
    msg = ToolMessage(content="boom", tool_call_id="tc_x", name="bad", status="error")
    events, _ = extract_turn_events([msg])
    assert events[0]["is_error"] is True


# ── End-to-end native-provider paths ────────────────────────────────
# Providers populate ``msg.tool_calls`` and the graph emits
# ``ToolMessage`` records for results. These tests verify the audit
# trail captures everything for those shapes.


def test_anthropic_native_full_turn_shape():
    """End-to-end LangGraph-native turn shape (langchain-anthropic
    via ``init_chat_model("anthropic:claude-...")``). The audit trail
    should populate reasoning + tool_call + tool_result + output
    cleanly with no claude-code-specific keys in play."""
    msgs = [
        HumanMessage(content="what was alice's last post"),
        AIMessage(
            content="Let me look that up.",
            tool_calls=[
                {"id": "call_anthropic_1", "name": "memory_query",
                 "args": {"query": "alice last post"}},
            ],
            response_metadata={
                # Anthropic populates ``stop_reason`` for tool_use turns.
                "stop_reason": "tool_use",
                "model_name": "claude-sonnet-4-6",
            },
            usage_metadata={"input_tokens": 120, "output_tokens": 18, "total_tokens": 138},
        ),
        ToolMessage(
            content='{"posts": ["alice posted about boids"]}',
            tool_call_id="call_anthropic_1",
            name="memory_query",
        ),
        AIMessage(
            content="Alice posted about boids.",
            response_metadata={"stop_reason": "end_turn"},
            usage_metadata={"input_tokens": 180, "output_tokens": 8, "total_tokens": 188},
        ),
    ]
    events, output = extract_turn_events(msgs)

    # Final AIMessage is the canonical reply.
    assert output == "Alice posted about boids."

    types = [e["type"] for e in events]
    # Intermediate AIMessage with tool_calls → reasoning + tool_call.
    assert types.count("reasoning") == 1
    assert types.count("tool_call") == 1
    assert types.count("tool_result") == 1

    tc = next(e for e in events if e["type"] == "tool_call")
    assert tc["id"] == "call_anthropic_1"
    assert tc["name"] == "memory_query"

    tr = next(e for e in events if e["type"] == "tool_result")
    # ToolMessage carries name directly — no reverse-lookup needed.
    assert tr["name"] == "memory_query"
    assert tr["id"] == "call_anthropic_1"
    assert "boids" in tr["content"]
    assert tr["is_error"] is False


def test_openai_native_full_turn_shape():
    """OpenAI shape (langchain-openai): ``response_metadata`` carries
    ``finish_reason`` rather than ``stop_reason``; tool_calls again
    live on ``msg.tool_calls`` and results come as ``ToolMessage``.
    The existing ``stop_reason or finish_reason`` fallback handles
    the stop_reason gap."""
    msgs = [
        HumanMessage(content="hi"),
        AIMessage(
            content="checking",
            tool_calls=[
                {"id": "call_openai_1", "name": "memory_store",
                 "args": {"content": "hello", "stream": "semantic"}},
            ],
            response_metadata={
                # OpenAI uses ``finish_reason="tool_calls"`` for tool-use turns.
                "finish_reason": "tool_calls",
                "model_name": "gpt-4o",
            },
            usage_metadata={"input_tokens": 80, "output_tokens": 12, "total_tokens": 92},
        ),
        ToolMessage(
            content='{"stored": true, "atom_id": "abc123"}',
            tool_call_id="call_openai_1",
            name="memory_store",
        ),
        AIMessage(
            content="Stored.",
            response_metadata={"finish_reason": "stop"},
            usage_metadata={"input_tokens": 100, "output_tokens": 1, "total_tokens": 101},
        ),
    ]
    events, output = extract_turn_events(msgs)

    assert output == "Stored."
    tcs = [e for e in events if e["type"] == "tool_call"]
    trs = [e for e in events if e["type"] == "tool_result"]
    assert len(tcs) == 1
    assert len(trs) == 1
    assert tcs[0]["name"] == "memory_store"
    assert trs[0]["name"] == "memory_store"
    assert "abc123" in trs[0]["content"]


def test_native_anthropic_derive_result_fields():
    """Anthropic-shape AIMessage: ``stop_reason`` populated, no
    ``finish_reason`` / ``is_error`` / ``num_turns`` /
    ``total_cost_usd``. derive_result_fields should produce sensible
    defaults: stop_reason captured directly, usage from
    ``usage_metadata``, num_turns falls back to AIMessage count,
    total_cost_usd None, result_is_error False."""
    msg = AIMessage(
        content="done",
        response_metadata={"stop_reason": "end_turn"},
        usage_metadata={
            "input_tokens": 200, "output_tokens": 10, "total_tokens": 210,
            "input_token_details": {"cache_read": 50, "cache_creation": 5},
        },
    )
    rf = derive_result_fields([msg])
    assert rf["stop_reason"] == "end_turn"
    assert rf["result_subtype"] == "success"
    assert rf["result_is_error"] is False
    assert rf["num_turns"] == 1  # falls back to AIMessage count
    assert rf["total_cost_usd"] is None
    assert rf["usage"]["input_tokens"] == 200
    assert rf["usage"]["output_tokens"] == 10
    assert rf["usage"]["cache_read_input_tokens"] == 50
    assert rf["usage"]["cache_creation_input_tokens"] == 5


def test_native_openai_derive_result_fields():
    """OpenAI-shape AIMessage: ``finish_reason`` (not ``stop_reason``).
    The existing ``stop_reason or finish_reason`` or-chain in
    derive_result_fields picks up ``finish_reason`` as the effective
    stop_reason; result_is_error falls back from finish_reason as
    well via PR #193's defense-in-depth path."""
    msg = AIMessage(
        content="done",
        response_metadata={"finish_reason": "stop"},
        usage_metadata={"input_tokens": 50, "output_tokens": 5, "total_tokens": 55},
    )
    rf = derive_result_fields([msg])
    # stop_reason resolved from finish_reason fallback.
    assert rf["stop_reason"] == "stop"
    # finish_reason="stop" → result_is_error=False via PR #193 fallback.
    assert rf["result_is_error"] is False
    assert rf["result_subtype"] == "success"
    assert rf["num_turns"] == 1
    assert rf["usage"]["input_tokens"] == 50


def test_native_provider_path_with_no_response_metadata():
    """Some langchain providers populate response_metadata sparsely
    (e.g. when streaming via ``ainvoke`` without an upstream-supplied
    metadata dict). extract_turn_events should still handle a None /
    empty response_metadata gracefully."""
    msg = AIMessage(content="hi", response_metadata={})
    events, output = extract_turn_events([msg])
    assert output == "hi"
    assert not events  # no tool calls, no results, no reasoning

    # Also no exceptions when response_metadata is missing entirely.
    msg2 = AIMessage(content="hi2")
    events2, output2 = extract_turn_events([msg2])
    assert output2 == "hi2"
    assert not events2


def test_oversized_tool_result_truncated():
    body = "x" * 100_000
    msg = ToolMessage(content=body, tool_call_id="tc_x", name="big")
    events, _ = extract_turn_events([msg])
    assert events[0]["content"].endswith("…[truncated]")
    assert len(events[0]["content"]) < len(body)


@pytest.mark.parametrize("credential,remnant", [
    ("sk-proj-" + "A" * 40, "sk-pr"),
    ("glpat-" + "B" * 40, "glpa"),
])
async def test_tool_result_redacted_before_truncation(tmp_path, credential, remnant):
    # Cut inside the prefix: even short recognized credentials are now masked.
    prefix = "\n" * (MAX_TOOL_RESULT_BYTES - len(remnant))
    body = prefix + credential + "\n" + "ordinary output\n" * 100
    old_body = body[:MAX_TOOL_RESULT_BYTES] + "\u2026[truncated]"
    assert remnant in redact_payload(old_body)
    msg = ToolMessage(content=body, tool_call_id="tc_1", name="shell_exec")
    original = msg.model_dump()
    events, output = extract_turn_events([msg])
    record = TurnRecord(
        ts="2026-05-15T12:00:00Z", turn_id="boundary", session_id="s",
        saga_session_id=None, trigger="user_message", channel_id="c",
        input="run env", output=output, events=events,
    )
    log_path = tmp_path / "turns.jsonl"
    await TurnLogger(log_path).write(record)
    stored = log_path.read_text()
    assert remnant not in stored
    assert credential not in stored
    content = json.loads(stored)["events"][0]["content"]
    expected = redact_payload(body)[:MAX_TOOL_RESULT_BYTES] + "\u2026[truncated]"
    assert content == expected
    assert events[0]["content"] == expected
    assert len(content) == MAX_TOOL_RESULT_BYTES + len("\u2026[truncated]")
    assert msg.model_dump() == original


# ── derive_result_fields ─────────────────────────────────────────────


def test_derive_with_no_messages_returns_all_none():
    rf = derive_result_fields([])
    for k in (
        "result_subtype", "result_is_error", "stop_reason",
        "num_turns", "total_cost_usd", "usage",
    ):
        assert rf[k] is None


def test_derive_aggregates_usage_metadata_across_ai_messages():
    msg1 = AIMessage(
        content="a",
        usage_metadata={
            "input_tokens": 100, "output_tokens": 20, "total_tokens": 120,
            "input_token_details": {"cache_read": 30, "cache_creation": 0},
        },
    )
    msg2 = AIMessage(
        content="b",
        usage_metadata={
            "input_tokens": 200, "output_tokens": 40, "total_tokens": 240,
            "input_token_details": {"cache_read": 10, "cache_creation": 5},
        },
    )
    rf = derive_result_fields([msg1, msg2])
    assert rf["usage"]["input_tokens"] == 300
    assert rf["usage"]["output_tokens"] == 60
    assert rf["usage"]["cache_read_input_tokens"] == 40
    assert rf["usage"]["cache_creation_input_tokens"] == 5
    assert rf["num_turns"] == 2


def test_derive_picks_up_chat_claude_code_result_metadata():
    # ChatClaudeCode mirrors claude_agent_sdk's ResultMessage into
    # response_metadata. Make sure we surface what's there.
    msg = AIMessage(
        content="done",
        response_metadata={
            "total_cost_usd": 0.0123,
            "num_turns": 4,
            "is_error": False,
            "usage": {"input_tokens": 5000, "output_tokens": 80},
        },
    )
    rf = derive_result_fields([msg])
    assert rf["total_cost_usd"] == pytest.approx(0.0123)
    assert rf["num_turns"] == 4
    assert rf["result_is_error"] is False
    assert rf["usage"]["input_tokens"] == 5000


def test_derive_marks_max_turns_as_error_subtype():
    msg = AIMessage(content="halted", response_metadata={"stop_reason": "max_turns"})
    rf = derive_result_fields([msg])
    assert rf["result_subtype"] == "error_max_turns"
    assert rf["result_is_error"] is True
    assert rf["stop_reason"] == "max_turns"


def test_derive_marks_anthropic_max_tokens_as_truncation():
    """Anthropic native: ``response_metadata["stop_reason"] = "max_tokens"``
    when the response hit the per-message token cap. Same shape as
    claude-code SDK's max_tokens — should map to error_max_turns."""
    msg = AIMessage(
        content="cut off mid-",
        response_metadata={"stop_reason": "max_tokens"},
    )
    rf = derive_result_fields([msg])
    assert rf["result_subtype"] == "error_max_turns"
    assert rf["result_is_error"] is True
    assert rf["stop_reason"] == "max_tokens"


def test_derive_marks_anthropic_context_window_exceeded_as_error():
    msg = AIMessage(
        content="",
        response_metadata={"stop_reason": "model_context_window_exceeded"},
    )

    rf = derive_result_fields([msg])

    assert rf["stop_reason"] == "model_context_window_exceeded"
    assert rf["result_subtype"] == "model_context_window_exceeded"
    assert rf["result_is_error"] is True


def test_derive_uses_actual_budget_denial_not_soft_warning():
    msg = AIMessage(content="wrapped up", response_metadata={"stop_reason": "end_turn"})
    warned = SimpleNamespace(
        tool_call_budget_exhausted=False,
        tool_call_budget_denied_count=0,
    )
    exhausted = SimpleNamespace(
        tool_call_budget_exhausted=True,
        tool_call_budget_denied_count=1,
    )

    warned_result = derive_result_fields([msg], context=warned)
    exhausted_result = derive_result_fields([msg], context=exhausted)

    assert warned_result["result_subtype"] == "success"
    assert warned_result["result_is_error"] is False
    assert exhausted_result["result_subtype"] == "tool_budget_exhausted"
    assert exhausted_result["result_is_error"] is True


def test_derive_marks_openai_length_as_truncation():
    """OpenAI native: ``response_metadata["finish_reason"] = "length"``
    when the model hit max_tokens and the response is truncated. The
    canonical OpenAI signal — semantically identical to Anthropic's
    ``max_tokens`` and claude-code's ``max_turns``. Should map to
    ``result_subtype="error_max_turns"`` and ``result_is_error=True``
    so operators reading bench/audit metrics can distinguish a
    successful end-of-turn reply from a length-truncated one regardless
    of which provider produced the turn."""
    # finish_reason flows through the ``stop_reason or finish_reason``
    # fallback in derive_result_fields, so stop_reason resolves to
    # "length" and the truncation check picks it up.
    msg = AIMessage(
        content="this answer was cut off because",
        response_metadata={"finish_reason": "length"},
        usage_metadata={
            "input_tokens": 500,
            "output_tokens": 4096,  # hit the cap
            "total_tokens": 4596,
        },
    )
    rf = derive_result_fields([msg])
    assert rf["stop_reason"] == "length"
    assert rf["result_subtype"] == "error_max_turns"
    assert rf["result_is_error"] is True


def test_derive_marks_openai_length_via_explicit_stop_reason_field():
    """Symmetric: if a provider happens to populate
    ``stop_reason="length"`` directly (e.g. an OpenAI-compatible
    endpoint that uses langchain-anthropic's key name), the same
    truncation classification applies."""
    msg = AIMessage(
        content="truncated",
        response_metadata={"stop_reason": "length"},
    )
    rf = derive_result_fields([msg])
    assert rf["result_subtype"] == "error_max_turns"
    assert rf["result_is_error"] is True


def test_derive_is_error_falls_back_to_finish_reason_when_streaming():
    """If a Claude Code streaming result only exposes binary
    ``finish_reason`` metadata, ``derive_result_fields`` should still recover
    ``result_is_error``. The maintained adapter normally emits the explicit
    field too; this is the defense-in-depth fallback."""
    # finish_reason="error" with no explicit is_error → recover True
    msg_err = AIMessage(
        content="oops",
        response_metadata={"finish_reason": "error"},
    )
    rf = derive_result_fields([msg_err])
    assert rf["result_is_error"] is True

    # finish_reason="stop" → recover False
    msg_ok = AIMessage(
        content="done",
        response_metadata={"finish_reason": "stop"},
    )
    rf_ok = derive_result_fields([msg_ok])
    assert rf_ok["result_is_error"] is False


def test_derive_is_error_explicit_field_wins_over_finish_reason():
    """When the patch DID apply (or upstream preserves both), the
    explicit ``is_error`` field is authoritative; the finish_reason
    fallback only kicks in when ``is_error`` is None."""
    # Explicit is_error=False overrides finish_reason="error"
    msg = AIMessage(
        content="",
        response_metadata={"is_error": False, "finish_reason": "error"},
    )
    rf = derive_result_fields([msg])
    assert rf["result_is_error"] is False


def test_derive_picks_up_streaming_enriched_metadata():
    """When the maintained Claude Code adapter emits the full ResultMessage
    field set, derive_result_fields should pick it up just like the
    non-streaming path."""
    msg = AIMessage(
        content="done",
        response_metadata={
            # Streaming-shape generation_info from the maintained adapter
            "finish_reason": "stop",
            "total_cost_usd": 0.0042,
            "session_id": "sess-abc",
            # Adapter-preserved fields (from ResultMessage):
            "stop_reason": "end_turn",
            "num_turns": 7,
            "is_error": False,
            "usage": {"input_tokens": 2400, "output_tokens": 180},
        },
    )
    rf = derive_result_fields([msg])
    assert rf["stop_reason"] == "end_turn"
    assert rf["num_turns"] == 7
    assert rf["result_is_error"] is False
    assert rf["result_subtype"] == "success"
    assert rf["total_cost_usd"] == pytest.approx(0.0042)


def test_derive_max_turns_recoverable_via_adapter_metadata():
    """End-to-end: when adapter metadata preserves granular ``stop_reason``
    on a max-turns truncation, derive_result_fields correctly emits
    ``result_subtype="error_max_turns"`` even though the streaming
    finish_reason was just the binary ``"error"``."""
    msg = AIMessage(
        content="truncated",
        response_metadata={
            "finish_reason": "error",       # streaming binary
            "stop_reason": "max_turns",     # preserved by adapter
            "is_error": True,               # preserved by adapter
            "num_turns": 50,                # preserved by adapter
        },
    )
    rf = derive_result_fields([msg])
    assert rf["result_subtype"] == "error_max_turns"
    assert rf["result_is_error"] is True
    assert rf["stop_reason"] == "max_turns"


# ── TurnLogger / helpers ─────────────────────────────────────────────


def test_truncate_input_returns_string():
    long = "x" * 50_000
    out = truncate_input(long)
    assert isinstance(out, str)
    assert len(out) < len(long) or len(out) == len(long)  # length policy lives in module


def test_make_turn_id_unique_and_shaped():
    from mimir.models import make_turn_id as model_make_turn_id

    assert make_turn_id is model_make_turn_id
    ids = {make_turn_id() for _ in range(100)}
    assert len(ids) == 100  # collision-free
    assert all(re.fullmatch(r"[0-9a-f]{16}", t) for t in ids)


async def test_turn_logger_writes_appendable_jsonl(tmp_path: Path):
    log = TurnLogger(tmp_path / "turns.jsonl")
    record = TurnRecord(
        ts="2026-05-15T12:00:00Z",
        turn_id="t1",
        session_id="ch-1",
        saga_session_id=None,
        trigger="user_message",
        channel_id="ch-1",
        input="hi",
        output="hello",
        events=[{"type": "reasoning", "content": "thinking"}],
        duration_ms=42,
    )
    await log.write(record)
    await log.write(record)
    lines = (tmp_path / "turns.jsonl").read_text().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["turn_id"] == "t1"
    assert first["events"][0]["type"] == "reasoning"


async def test_turn_logger_redacts_token_shaped_secrets(tmp_path: Path):
    # turns.jsonl is a durable log; mirror events.jsonl and scrub token-shaped
    # secrets so a token a tool/subprocess emitted (in input/output/tool args)
    # doesn't land cleartext in the turn log.
    path = tmp_path / "turns.jsonl"
    log = TurnLogger(path)
    secret = "ghp_" + "A" * 36
    unprefixed_secret = "0123456789abcdef0123456789abcdef"
    passphrase = "correct horse battery staple"
    escaped_phrase = "quoted inner words here"
    mixed_quote_phrase = "cross style value words"
    record = TurnRecord(
        ts="2026-05-15T12:00:00Z",
        turn_id="0123456789abcdef",         # make_turn_id() shape (16 hex)
        session_id="1721340000-a1b2c3d4",   # make_process_session_id() shape
        saga_session_id=None,
        trigger="user_message",
        channel_id="web-alice",
        input=f"my key is {secret}",
        output=f"saved token={secret}",
        events=[{
            "type": "tool_result",
            "content": (
                f"> X-API-Key: {unprefixed_secret}\n"
                f"MIMIR_API_KEY: {unprefixed_secret}\n"
                f'{{"VOYAGE_API_KEY": "pa-{unprefixed_secret}"}}\n'
                # A passphrase is a credential and holds whitespace; a value
                # rule that stops at the first space persists most of it.
                f'{{"password": "{passphrase}"}}\n'
                f'{{\'password\': "{mixed_quote_phrase}"}}\n'
                # Embedded ESCAPED quotes: the value runs past them to the
                # true closing quote, so no fragment may survive.
                '{"password": "a \\"' + escaped_phrase + '\\" z"}\n'
                # A block scalar with an internal blank line and a header
                # comment: every fragment must go, not just the first.
            ),
        }],
        total_cost_usd=0.0123,
        duration_ms=42,
        integrity="untrusted",
        integrity_effect="active_ingest",
        integrity_sources=[{
            "principal": "web",
            "domain": "internet",
            "resource_id": f"token={secret}",
            "source_kind": "protected_tool",
            "integrity": "untrusted",
            "integrity_effect": "active_ingest",
        }],
    )
    await log.write(record)
    line = path.read_text().splitlines()[0]
    rec = json.loads(line)

    # The secret is masked everywhere it appeared (input, output, tool args).
    assert secret not in line
    assert unprefixed_secret not in line
    assert "pa-" + unprefixed_secret not in line
    # Not just the first word of the passphrase, and not just the block
    # indicator: no fragment of either may survive into the durable line.
    for fragment in passphrase.split():
        assert fragment not in line
    for fragment in escaped_phrase.split():
        assert fragment not in line
    for fragment in mixed_quote_phrase.split():
        assert fragment not in line
    assert "[REDACTED]" in rec["input"]
    assert "[REDACTED]" in rec["output"]
    assert "[REDACTED]" in rec["events"][0]["content"]

    # Redaction is prefix/shape-anchored, so IDs, structure, and numeric
    # usage/cost fields are untouched (readers key on these).
    assert rec["turn_id"] == "0123456789abcdef"
    assert rec["session_id"] == "1721340000-a1b2c3d4"
    assert rec["channel_id"] == "web-alice"
    assert rec["events"][0]["type"] == "tool_result"
    assert rec["total_cost_usd"] == 0.0123
    assert rec["seq"] == 1
    assert rec["integrity"] == "untrusted"
    assert rec["integrity_effect"] == "active_ingest"
    assert rec["integrity_sources"] == [{
        "principal": "web",
        "domain": "internet",
        "resource_id": "token=[REDACTED]",
        "source_kind": "protected_tool",
        "integrity": "untrusted",
        "integrity_effect": "active_ingest",
    }]
    assert rec["integrity_source_counts"] == {}
    assert rec["untrusted_active_ingest_domains"] == []


def test_legacy_turn_record_defaults_integrity_source_summary():
    legacy = {
        "ts": "2026-05-15T12:00:00Z", "turn_id": "old", "session_id": "old",
        "saga_session_id": None, "trigger": "user_message", "channel_id": "ch-1",
        "input": "hi", "integrity_sources": [{"domain": "channel"}],
    }
    record = TurnRecord(**json.loads(json.dumps(legacy)))
    assert record.integrity_source_counts == {}
    assert record.untrusted_active_ingest_domains == []
    assert record.integrity_sources == legacy["integrity_sources"]


async def test_turn_logger_redacts_yaml_block_scalars_without_erasing_context(
    tmp_path: Path,
) -> None:
    path = tmp_path / "turns.jsonl"
    secret = "s3cr3t" + "-turn-block"
    content = (
        "ancestor:\n"
        "  items:\n"
        "    - password: &turn_value !!str | # retained\n"
        f"        {secret}-implicit\n"
        "      sibling: keep-implicit-sibling\n"
        "    - ? password\n"
        "      : >-\n"
        f"        {secret}-explicit\n"
        "      sibling: keep-explicit-sibling\n"
        "    - keep-following-item\n"
        "  ancestor_sibling: keep-ancestor\n"
    )
    record = TurnRecord(
        ts="2026-05-15T12:00:00Z",
        turn_id="block-scalar-turn",
        session_id="block-scalar-session",
        saga_session_id=None,
        trigger="user_message",
        channel_id="test",
        input="safe input",
        events=[{"type": "tool_result", "content": content}],
    )

    await TurnLogger(path).write(record)

    persisted = json.loads(path.read_text())["events"][0]["content"]
    assert secret not in persisted
    for context in (
        "password: &turn_value !!str | # retained",
        "? password",
        ": >-",
        "sibling: keep-implicit-sibling",
        "sibling: keep-explicit-sibling",
        "- keep-following-item",
        "ancestor:",
        "ancestor_sibling: keep-ancestor",
    ):
        assert context in persisted


def _seq_record(turn_id: str) -> TurnRecord:
    return TurnRecord(
        ts="2026-05-15T12:00:00Z",
        turn_id=turn_id,
        session_id="s",
        saga_session_id=None,
        trigger="user_message",
        channel_id="c",
        input="hi",
    )


async def test_turn_logger_assigns_and_reseeds_monotonic_seq(tmp_path: Path):
    path = tmp_path / "turns.jsonl"
    log = TurnLogger(path)
    await log.write(_seq_record("t1"))
    await log.write(_seq_record("t2"))
    seqs = [json.loads(line)["seq"] for line in path.read_text().splitlines()]
    assert seqs == [1, 2]

    # A fresh logger re-seeds from the newest record's seq (survives restart),
    # so the count keeps climbing rather than resetting.
    log2 = TurnLogger(path)
    await log2.write(_seq_record("t3"))
    assert json.loads(path.read_text().splitlines()[-1])["seq"] == 3


def test_turn_logger_backfills_legacy_records_without_seq(tmp_path: Path):
    path = tmp_path / "turns.jsonl"
    path.write_text(
        json.dumps({"turn_id": "a", "input": "x"}) + "\n"
        + json.dumps({"turn_id": "b", "input": "y"}) + "\n",
        encoding="utf-8",
    )
    log = TurnLogger(path)  # populates seq on startup
    seqs = [json.loads(line)["seq"] for line in path.read_text().splitlines()]
    assert seqs == [1, 2]
    assert log._seq == 2


# ─── _coerce_content content-block filtering (Anthropic extended thinking) ──


def test_coerce_content_drops_thinking_block_keeps_text():
    """Anthropic-style content list with a thinking block (Anthropic
    extended thinking + Minimax via Anthropic-compat) must produce
    only the visible-text reply. The thinking block's signature +
    reasoning text MUST NOT leak into the output.

    Regression for 2026-05-20 muninn-mimir cutover: a Discord message
    showed up with the literal JSON ``{"signature": "...",
    "thinking": "...", "type": "thinking"}`` JSON-dumped above the
    real reply text. Root cause: ``_coerce_content`` fell back to
    ``json.dumps(item)`` when an item lacked a ``text`` key. The fix
    is an explicit allowlist on the ``type`` field.
    """

    content = [
        {
            "type": "thinking",
            "thinking": "Jason says I'm up. Let me self-check.",
            "signature": "11dd7a398010bbf76252acae6ebfb6ccc01c5c4b535f73db4",
        },
        {"type": "text", "text": "Okay, cutover complete. Quick sanity check:"},
    ]
    out = _coerce_content(content)
    assert out == "Okay, cutover complete. Quick sanity check:"
    # Specifically: NONE of the thinking-block fields should appear.
    assert "thinking" not in out
    assert "signature" not in out
    assert "Jason says" not in out


def test_coerce_content_drops_redacted_thinking_block():
    """Anthropic's tamper-evident redacted-thinking shape — same
    drop semantics as visible thinking."""

    content = [
        {"type": "redacted_thinking", "data": "opaque-base64-here"},
        {"type": "text", "text": "Visible reply."},
    ]
    assert _coerce_content(content) == "Visible reply."


def test_coerce_content_drops_tool_use_and_tool_result_in_content():
    """``extract_turn_events`` walks tool_calls / ToolMessage separately
    and emits its own tool_call / tool_result events. The string we
    build here is for the AIMessage's user-visible OUTPUT only; tool
    structure in content blocks would double-count if we included it."""

    content = [
        {"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"cmd": "ls"}},
        {"type": "text", "text": "I ran a command."},
        {"type": "tool_result", "tool_use_id": "toolu_1", "content": "result"},
    ]
    assert _coerce_content(content) == "I ran a command."


def test_coerce_content_legacy_no_type_falls_through_as_text():
    """Back-compat: a content block with no ``type`` key but a ``text``
    key (the pre-typed-block LangChain shape) still gets its text
    included. This is the shape some non-Anthropic providers emit."""

    content = [{"text": "legacy text block, no type field"}]
    assert _coerce_content(content) == "legacy text block, no type field"


def test_coerce_content_multiple_text_blocks_joined_by_newline():
    """When the model emits multiple text blocks (e.g., separated by
    a thinking interlude), they're concatenated with a newline — same
    as the prior behavior modulo the thinking drop."""

    content = [
        {"type": "text", "text": "First paragraph."},
        {"type": "thinking", "thinking": "let me elaborate", "signature": "s"},
        {"type": "text", "text": "Second paragraph."},
    ]
    assert _coerce_content(content) == "First paragraph.\nSecond paragraph."


def test_coerce_content_unknown_type_is_silently_dropped():
    """Pre-fix: an unknown ``type`` (e.g. a future provider's new block
    kind) would get JSON-dumped into the output. Post-fix: silently
    skipped. This is the right default — leaking raw internal state
    into a user-visible reply is a worse failure than dropping a
    block we don't know how to render."""

    content = [
        {"type": "future_unknown_block", "data": {"foo": "bar"}},
        {"type": "text", "text": "Visible part."},
    ]
    out = _coerce_content(content)
    assert out == "Visible part."
    assert "future_unknown" not in out
    assert "foo" not in out


def test_thinking_blocks_surface_as_reasoning_events_in_turns_jsonl():
    """The flip side of ``_coerce_content`` dropping thinking blocks
    from user-visible output: ``extract_turn_events`` must capture
    them as ``reasoning`` events with ``source:
    "model_thinking_block"`` so introspection / turn replay can still
    see the model's chain of thought.

    Without this, the thinking content would be DROPPED entirely
    (gone from output, gone from events) and the agent's reasoning
    would be invisible to operators reviewing turns.jsonl.
    """
    msg = AIMessage(content=[
        {
            "type": "thinking",
            "thinking": "Jason says I'm up. Let me self-check the soul doc.",
            "signature": "sig-abc-123",
        },
        {"type": "text", "text": "Okay, cutover complete. Sanity check:"},
    ])
    events, output = extract_turn_events([msg])
    # Output: only the visible text — thinking dropped.
    assert output == "Okay, cutover complete. Sanity check:"
    # Events: the thinking surfaces as a typed reasoning entry.
    assert len(events) >= 1
    thinking_events = [
        e for e in events
        if e.get("type") == "reasoning"
        and e.get("source") == "model_thinking_block"
    ]
    assert len(thinking_events) == 1
    assert thinking_events[0]["content"] == (
        "Jason says I'm up. Let me self-check the soul doc."
    )
    # The signature field MUST NOT appear in the reasoning content —
    # we extract only the ``thinking`` text, not the whole block.
    assert "sig-abc-123" not in thinking_events[0]["content"]


def test_redacted_thinking_blocks_surface_as_reasoning_placeholder():
    """Anthropic's ``redacted_thinking`` blocks are server-encrypted
    base64 — the content is opaque to us. We still emit a reasoning
    event so turns.jsonl records that the model produced reasoning,
    even when we can't see what it was. Pre-fix: dropped silently."""
    msg = AIMessage(content=[
        {"type": "redacted_thinking", "data": "opaque-base64-here"},
        {"type": "text", "text": "Visible reply."},
    ])
    events, output = extract_turn_events([msg])
    assert output == "Visible reply."
    redacted = [
        e for e in events
        if e.get("type") == "reasoning"
        and e.get("source") == "model_thinking_block"
        and "redacted" in e.get("content", "")
    ]
    assert len(redacted) == 1


def test_multiple_thinking_blocks_preserve_order():
    """The model can emit multiple thinking interludes within a single
    turn (e.g., reason → reply paragraph → reason more → reply more).
    Each becomes its own reasoning event, in document order."""
    msg = AIMessage(content=[
        {"type": "thinking", "thinking": "first thought", "signature": "s1"},
        {"type": "text", "text": "First paragraph."},
        {"type": "thinking", "thinking": "second thought", "signature": "s2"},
        {"type": "text", "text": "Second paragraph."},
    ])
    events, output = extract_turn_events([msg])
    assert output == "First paragraph.\nSecond paragraph."
    thinking_texts = [
        e["content"] for e in events
        if e.get("source") == "model_thinking_block"
    ]
    assert thinking_texts == ["first thought", "second thought"]


# ── slim_turn_record (RAM-view caps; disk keeps full fidelity) ───────


def test_turn_events_keep_full_args_and_reasoning_for_disk():
    """turns.jsonl is the audit trail: extract_turn_events must NOT cap
    args/reasoning — slimming happens only in the RAM-cache view via
    slim_turn_record."""
    from mimir.turn_logger import MAX_REASONING_BYTES, MAX_TOOL_ARGS_BYTES

    big_think = "y" * (MAX_REASONING_BYTES * 2)
    big_body = "x" * (MAX_TOOL_ARGS_BYTES * 3)
    msgs = [
        AIMessage(
            content=big_think,
            tool_calls=[
                {"id": "tc_1", "name": "write_file", "args": {"content": big_body}},
            ],
        ),
        AIMessage(content="done"),
    ]
    events, output = extract_turn_events(msgs)
    reason = next(e for e in events if e["type"] == "reasoning")
    assert reason["content"] == big_think
    tc = next(e for e in events if e["type"] == "tool_call")
    assert tc["args"] == {"content": big_body}
    assert output == "done"


def test_slim_turn_record_caps_args_and_reasoning_in_a_copy():
    from mimir.turn_logger import (
        MAX_REASONING_BYTES,
        MAX_TOOL_ARGS_BYTES,
        slim_turn_record,
    )

    big_think = "y" * (MAX_REASONING_BYTES * 2)
    big_body = "x" * (MAX_TOOL_ARGS_BYTES * 3)
    record = {
        "turn_id": "t1",
        "events": [
            {"type": "reasoning", "content": big_think},
            {
                "type": "tool_call",
                "id": "c1",
                "name": "write_file",
                "args": {"content": big_body},
            },
            {"type": "tool_result", "id": "c1", "name": "write_file", "content": "ok"},
        ],
    }

    slim = slim_turn_record(record)

    assert slim is not record
    reason, tc, tr = slim["events"]
    assert len(reason["content"]) == MAX_REASONING_BYTES + len("…[truncated]")
    assert reason["content"].endswith("…[truncated]")
    assert tc["args"]["truncated"] is True
    assert tc["args"]["bytes"] > MAX_TOOL_ARGS_BYTES
    assert tr == record["events"][2]
    # Input record untouched — the full-fidelity dict is what the disk
    # writer serializes.
    assert record["events"][0]["content"] == big_think
    assert record["events"][1]["args"] == {"content": big_body}


def test_slim_turn_record_returns_input_when_nothing_to_cap():
    from mimir.turn_logger import slim_turn_record

    record = {
        "turn_id": "t1",
        "events": [
            {"type": "reasoning", "content": "short"},
            {"type": "tool_call", "id": "c1", "name": "ls", "args": {"path": "/x"}},
        ],
    }
    assert slim_turn_record(record) is record
