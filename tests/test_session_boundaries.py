"""Session-summary rendering for the prompt-assembly path.

Covers ``render_session_summaries`` layout, the chainlink #63 staleness
markers, the ``closed_since`` corrective-overrides applier, and
``count_turns_since`` arithmetic.
"""

from __future__ import annotations

import json
import logging
import subprocess
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mimir.event_logger import EventLogger
from mimir.runtime import dispatch_session_synthesis
from mimir.saga.client import SagaStore
from mimir.session_boundary_log import render_session_summaries
from mimir.session_manager import ChannelSession


@pytest.fixture
async def poller_session_end(tmp_path: Path):
    session = ChannelSession(
        saga_session_id="poller-session", channel_id="poller:github-activity",
        started_at=0, last_message_at=0, turn_count=2,
    )
    config = SimpleNamespace(
        turns_log=tmp_path / "turns.jsonl", saga_session_idle_minutes=10,
        access_control_enforced=True,
    )
    dispatcher = SimpleNamespace(enqueue=AsyncMock(return_value=True))
    events = EventLogger(tmp_path / "events.jsonl", session_id="test")
    store = SagaStore(db_path=tmp_path / "saga.db")

    def turn(turn_id, **changes):
        return {
            "turn_id": turn_id, "ts": "2026-12-28T00:00:00+00:00",
            "saga_session_id": session.saga_session_id, "channel_id": session.channel_id,
            "integrity": "trusted", "trigger": "poller", "tool_call_count": 0,
            "output": "", "events": [], "error": None, "saga_atom_ids": [],
            "injected_inputs": [], "events_partial": False,
            **changes,
        }

    async def close():
        await dispatch_session_synthesis(
            session, config=config, dispatcher=dispatcher, log_event_fn=events.log,
            saga_client=store,
        )

    try:
        yield SimpleNamespace(
            session=session, config=config, turns_log=config.turns_log, turn=turn,
            close=close, store=store, enqueue=dispatcher.enqueue,
        )
    finally:
        await store.close()


def _write_turns(path, *turns):
    path.write_text("".join(json.dumps(turn) + "\n" for turn in turns))


def _assert_synthesis_enqueued(closing):
    closing.enqueue.assert_awaited_once()
    (event,) = closing.enqueue.call_args.args
    assert event.trigger == "saga_session_end"
    assert event.channel_id == closing.session.channel_id
    assert event.extra["saga_session_id"] == closing.session.saga_session_id
    _assert_session_not_closed(closing)


def _assert_session_not_closed(closing):
    assert closing.store.connection().execute(
        "SELECT 1 FROM sessions WHERE id = ?", (closing.session.saga_session_id,),
    ).fetchone() is None


@pytest.mark.parametrize(
    "activity",
    [
        pytest.param({"trigger": "user_message"}, id="user-message"),
        pytest.param({"tool_call_count": 1}, id="tool-count"),
        pytest.param({"events": [{"type": "tool_call", "name": "repo_status"}]}, id="refused-tool"),
        pytest.param({"permission_denials": [{"tool": "x"}]}, id="permission-denial"),
        pytest.param({"events": [{"type": "reasoning", "source": "other"}]}, id="other-reasoning"),
        pytest.param(
            {"events": [{"type": "text", "source": "model_thinking_block"}]},
            id="thinking-block-text",
        ),
        pytest.param({"output": "Review completed."}, id="output"),
        pytest.param({"saga_atom_ids": ["cited-atom"]}, id="cited-atom"),
        pytest.param({"injected_inputs": [{"text": "An injected message."}]}, id="injected-message"),
        pytest.param({"error": "Stream interrupted"}, id="failed-turn"),
        pytest.param({"result_is_error": True}, id="failed-result"),
        pytest.param({"events_partial": True}, id="partial-events"),
        pytest.param({"events_truncated": True}, id="incomplete-evidence"),
    ],
)
async def test_poller_session_end_preserves_synthesis_for_activity(poller_session_end, activity):
    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier", **activity), closing.turn("latest"))

    await closing.close()

    _assert_synthesis_enqueued(closing)


async def test_poller_session_end_requires_trusted_content_for_synthesis(poller_session_end):
    closing = poller_session_end
    _write_turns(
        closing.turns_log,
        closing.turn("earlier", integrity=None, output="Legacy unclassified output."),
        closing.turn("latest", integrity="untrusted", output="Untrusted output."),
    )

    await closing.close()

    closing.enqueue.assert_not_awaited()


@pytest.mark.parametrize("has_untrusted_record", [False, True], ids=["empty", "untrusted-only"])
async def test_poller_session_end_skips_synthesis_with_missing_records_and_no_trusted_turns(
    poller_session_end, has_untrusted_record,
):
    closing = poller_session_end
    if has_untrusted_record:
        _write_turns(closing.turns_log, closing.turn("latest", integrity="untrusted"))
    else:
        _write_turns(closing.turns_log)

    await closing.close()

    closing.enqueue.assert_not_awaited()
    _assert_session_not_closed(closing)


async def test_poller_session_end_falls_back_when_direct_close_lacks_provenance(
    poller_session_end, monkeypatch,
):
    from mimir.models import InformationFlowLabels

    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))
    monkeypatch.setattr(
        "mimir.agent._initialize_ifc_labels", lambda *args, **kwargs: InformationFlowLabels(),
    )

    await closing.close()

    _assert_synthesis_enqueued(closing)


async def test_poller_session_end_falls_back_when_direct_storage_raises(
    poller_session_end, monkeypatch,
):
    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))
    end_session = AsyncMock(side_effect=OSError("SAGA storage unavailable"))
    monkeypatch.setattr(closing.store, "end_session", end_session)

    await closing.close()

    end_session.assert_awaited_once()
    _assert_synthesis_enqueued(closing)


async def test_poller_session_direct_close_uses_configured_policy(poller_session_end, monkeypatch):
    from mimir.plugins.core import (
        core_policy_registry,
        policy_scope,
        register_core_tools,
        selected_policy_registry,
    )
    from mimir.plugins.registry import PolicyRegistry

    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))
    policy = PolicyRegistry()
    register_core_tools(policy)
    closing.config.plugin_manager = SimpleNamespace(policy=policy.freeze())
    end_session = closing.store.end_session
    observed_policies = []

    async def record_policy(*args, **kwargs):
        observed_policies.append(selected_policy_registry())
        return await end_session(*args, **kwargs)

    monkeypatch.setattr(closing.store, "end_session", record_policy)
    with policy_scope(core_policy_registry()):
        await closing.close()

    (observed_policy,) = observed_policies
    assert observed_policy is policy
    closing.enqueue.assert_not_awaited()


async def test_poller_session_end_without_summary_keeps_unproven_acl_private(poller_session_end):
    from mimir.models import SessionACL

    closing = poller_session_end
    closing.session.source_acl = SessionACL(
        owner_principal="unproven", origin_channel=closing.session.channel_id,
        origin_domain="system", visibility="public", provenance_complete=False,
    )
    _write_turns(
        closing.turns_log,
        closing.turn("earlier", events=[{"type": "reasoning", "source": "model_thinking_block"}]),
        closing.turn("latest"),
    )

    await closing.close()

    closing.enqueue.assert_not_awaited()
    row = closing.store.connection().execute(
        "SELECT owner_principal, visibility FROM sessions WHERE id = ?",
        (closing.session.saga_session_id,),
    ).fetchone()
    assert row is not None
    assert tuple(row) == ("legacy_admin", "legacy_admin")


async def test_repeat_quiet_poller_session_end_keeps_first_closure_time(
    poller_session_end, monkeypatch,
):
    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))

    first_close = "2026-12-28T00:10:00+00:00"
    now = first_close
    reflect_module = import_module("mimir.saga.reflect")
    monkeypatch.setattr(reflect_module, "_utc_now_iso", lambda: now)
    await closing.close()
    now = "2026-12-28T00:20:00+00:00"
    await closing.close()

    closing.enqueue.assert_not_awaited()
    row = closing.store.connection().execute(
        "SELECT ended_at, summary, reflected_at FROM sessions WHERE id = ?",
        (closing.session.saga_session_id,),
    ).fetchone()
    assert row is not None
    assert tuple(row) == (first_close, None, None)


@pytest.mark.parametrize("association", ["created", "accessed"])
async def test_poller_session_end_preserves_synthesis_for_atoms_in_saga(poller_session_end, association):
    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))
    sid = closing.session.saga_session_id
    conn = closing.store.connection()
    with conn:
        conn.execute(
            "INSERT INTO atoms(id, content, content_hash, created_at, session_id) "
            "VALUES ('atom', 'Remember this', 'atom-hash', '2026-12-28', ?)",
            (sid if association == "created" else "some-other-session",),
        )
        if association == "accessed":
            conn.execute(
                "INSERT INTO access_events(atom_id, ts, source, session_id) "
                "VALUES ('atom', '2026-12-28', 'retrieval', ?)", (sid,),
            )

    await closing.close()

    _assert_synthesis_enqueued(closing)


@pytest.mark.parametrize("damage", [
    "missing", "corrupt", "duplicate", "extra-record", "wrong-channel", "wrong-session",
])
async def test_poller_session_end_synthesizes_with_trusted_but_incomplete_turn_evidence(
    poller_session_end, damage,
):
    closing = poller_session_end
    latest = closing.turn("latest")
    if damage == "missing":
        _write_turns(closing.turns_log, latest)
    elif damage == "corrupt":
        closing.turns_log.write_text("{partial\n" + json.dumps(latest) + "\n")
    elif damage == "duplicate":
        _write_turns(closing.turns_log, latest, latest)
    elif damage == "extra-record":
        # Two unique IDs match the session's count, but three records do not.
        _write_turns(closing.turns_log, closing.turn("earlier"), latest, latest)
    elif damage == "wrong-channel":
        _write_turns(closing.turns_log, closing.turn("earlier", channel_id="foreign"), latest)
    elif damage == "wrong-session":
        _write_turns(closing.turns_log, closing.turn("earlier", saga_session_id="foreign"), latest)

    await closing.close()

    _assert_synthesis_enqueued(closing)


@pytest.mark.parametrize("read_records", [False, True], ids=["complete-failure", "interrupted"])
async def test_poller_session_end_synthesizes_if_log_read_fails(
    poller_session_end, monkeypatch, read_records,
):
    from mimir._jsonl_tail import _tail_lines

    closing = poller_session_end
    _write_turns(closing.turns_log, closing.turn("earlier"), closing.turn("latest"))

    def fail_read(path):
        if read_records:
            yield from _tail_lines(path)
        raise OSError("read interrupted")

    monkeypatch.setattr("mimir._jsonl_tail._tail_lines", fail_read)

    await closing.close()

    _assert_synthesis_enqueued(closing)


# ---- render_session_summaries -----------------------------------------


def test_render_returns_none_for_empty():
    assert render_session_summaries([]) is None


def test_render_basic_layout():
    boundaries = [
        {
            "ts": "2026-04-29T14:02:00+00:00",
            "channel_id": "slack-eng",
            "summary": "Helped Alice debug the deploy migration.",
            "unfinished": ["heap config Monday", "verify rollback"],
        }
    ]
    out = render_session_summaries(boundaries)
    assert out is not None
    assert "2026-04-29 14:02 (slack-eng) — Helped Alice debug" in out
    assert "Unfinished: heap config Monday; verify rollback" in out


def test_render_omits_unfinished_when_empty():
    boundaries = [
        {
            "ts": "2026-04-29T14:00:00+00:00",
            "channel_id": "slack-eng",
            "summary": "Routine sync.",
            "unfinished": [],
        }
    ]
    out = render_session_summaries(boundaries)
    assert out is not None
    assert "Unfinished" not in out


def test_render_collapses_summary_newlines():
    boundaries = [
        {
            "ts": "2026-04-29T14:00:00+00:00",
            "channel_id": "x",
            "summary": "Multi-line\nsummary\nwith breaks.",
        }
    ]
    out = render_session_summaries(boundaries)
    assert "\nMulti-line\nsummary" not in (out or "")
    assert "Multi-line summary with breaks." in (out or "")


def test_render_handles_missing_fields_gracefully():
    boundaries = [{"summary": "no metadata here"}]
    out = render_session_summaries(boundaries)
    assert out is not None
    assert "no metadata here" in out
    # Channel placeholder + no timestamp prefix.
    assert "(-)" in out


@pytest.mark.asyncio
async def test_synthesized_private_boundary_is_readable_only_by_source_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mimir.models import AuthContext
    from mimir.saga.client import SagaStore

    class _Provider:
        def embed(self, text: str, *, input_type: str = "passage") -> list[float]:
            return [1.0, 0.0, 0.0, 0.0]

        def dimensions(self) -> int:
            return 4

    monkeypatch.setattr("mimir.saga.embeddings.get_provider", lambda: _Provider())
    store = SagaStore(db_path=tmp_path / "saga.db")
    await store.end_session(
        "session-alice",
        "Alice's private synthesis",
        channel_id="discord-dm",
        owner_principal="alice",
        origin_channel="discord-dm",
        origin_domain="discord",
        visibility="private",
        provenance={"created_by": "alice", "derived_by": "service:synthesis"},
        auth_context=AuthContext(
            principal="test-admin",
            canonical_principal="test-admin",
            roles=("admin",),
            event_ingress="test",
            trigger="test",
            channel_id="discord-dm",
            interactivity=None,
            saga_session_id="session-alice",
        ),
    )

    def _auth(owner: str) -> AuthContext:
        return AuthContext(
            principal=owner,
            canonical_principal=owner,
            roles=("user",),
            event_ingress="discord",
            trigger="user_message",
            channel_id="discord-dm",
            interactivity=None,
            enforcement_enabled=True,
        )

    own = await store.recent_session_boundaries(
        channel_id="discord-dm", auth_context=_auth("alice")
    )
    unrelated = await store.recent_session_boundaries(
        channel_id="discord-dm", auth_context=_auth("bob")
    )
    assert [row["session_id"] for row in own] == ["session-alice"]
    assert unrelated == []


# ---- prompt assembly integration ---------------------------------------


def test_build_turn_prompt_renders_session_summaries_section():
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt

    block = render_session_summaries(
        [{"ts": "2026-04-29T14:02:00+00:00", "channel_id": "slack-eng",
          "summary": "Helped Alice debug deploy.",
          "unfinished": ["heap config Monday"]}]
    )
    prompt = build_turn_prompt(
        AgentEvent(trigger="user_message", channel_id="slack-eng",
                   author="alice", content="hi"),
        session_summaries_block=block,
    )
    assert "## Recent session summaries" in prompt
    assert "Helped Alice debug deploy." in prompt
    assert "Unfinished: heap config Monday" in prompt


def test_build_turn_prompt_omits_session_section_when_block_none():
    from mimir.models import AgentEvent
    from mimir.prompts import build_turn_prompt

    prompt = build_turn_prompt(
        AgentEvent(trigger="user_message", channel_id="slack-eng",
                   author="alice", content="hi"),
        session_summaries_block=None,
    )
    assert "Recent session summaries" not in prompt


# ---- chainlink #63: staleness markers + closed_since applier -----------

from datetime import datetime, timezone

from mimir.session_boundary_log import (
    GithubArtifact,
    _apply_closed_since,
    _format_relative_age,
    _format_turn_count,
    count_turns_since,
    count_turns_since_many,
    validate_unfinished_work,
)


_NOW = datetime(2026, 5, 9, 18, 0, 0, tzinfo=timezone.utc)


# ---- live unfinished-work validation -----------------------------------


def _boundary(*items: str) -> list[dict]:
    return [{"summary": "prior work", "unfinished": list(items)}]


def test_validation_drops_merged_pr():
    boundaries = validate_unfinished_work(
        _boundary("PR #1187 remains open"),
        default_repo="octo/repo",
        lookup=lambda refs: {refs[0]: "MERGED"},
    )
    assert boundaries[0]["unfinished"] == []


def test_validation_keeps_open_pr_unchanged():
    item = "PR #1188 still awaits review"
    boundaries = validate_unfinished_work(
        _boundary(item),
        default_repo="octo/repo",
        lookup=lambda refs: {refs[0]: "OPEN"},
    )
    assert boundaries[0]["unfinished"] == [item]


def test_validation_drops_closed_issue():
    boundaries = validate_unfinished_work(
        _boundary("Chainlink issue #985 remains queued"),
        default_repo="octo/repo",
        lookup=lambda refs: {refs[0]: "CLOSED"},
    )
    assert boundaries[0]["unfinished"] == []


@pytest.mark.parametrize("chainlink_ref", ["chainlink #2116", "chainlink 2116"])
def test_validation_chainlink_does_not_use_lookup_slot_next_to_merged_pr(
    monkeypatch: pytest.MonkeyPatch, chainlink_ref: str,
) -> None:
    chainlink_item = f"Follow up on {chainlink_ref}"
    pr_item = "PR #1187 awaits merge"
    calls: list[str] = []

    def fake_run(args, **kwargs):
        calls.append(args[-1])
        assert "issueOrPullRequest(number:1187)" in args[-1]
        assert "number:2116" not in args[-1]
        return subprocess.CompletedProcess(
            args, 0,
            json.dumps({"data": {"a0": {"issueOrPullRequest": {
                "__typename": "PullRequest", "state": "MERGED",
            }}}}), "",
        )

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary(chainlink_item, pr_item), default_repo="octo/repo", max_lookups=1,
    )
    assert len(calls) == 1
    assert boundaries[0]["unfinished"] == [chainlink_item]


def test_validation_partial_not_found_only_marks_missing_alias_unverified(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="mimir.session_boundary_log")
    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(
            args, 1,
            json.dumps({
                "data": {
                    "a0": {"issueOrPullRequest": {
                        "__typename": "PullRequest", "state": "MERGED",
                    }},
                    "a1": {"issueOrPullRequest": None},
                    "a2": {"issueOrPullRequest": {
                        "__typename": "Issue", "state": "OPEN",
                    }},
                },
                "errors": [{
                    "type": "NOT_FOUND", "path": ["a1", "issueOrPullRequest"],
                    "message": "Could not resolve to an issue or pull request",
                }],
            }), "gh: Could not resolve to an issue or pull request\n",
        )

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary("PR #1187 merged", "issue #2116 queued", "issue #50 open"),
        default_repo="octo/repo",
    )
    assert boundaries[0]["unfinished"] == [
        "issue #2116 queued [unverified]", "issue #50 open",
    ]
    assert not [
        record for record in caplog.records
        if record.name == "mimir.session_boundary_log" and record.levelno > logging.DEBUG
    ]


@pytest.mark.parametrize("missing_node", [
    None,
    {"issueOrPullRequest": None},
    # An error must not be trusted even if its alias also contains a state.
    {"issueOrPullRequest": {"__typename": "Issue", "state": "CLOSED"}},
])
def test_validation_not_found_alias_never_drops_unknown_work(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    missing_node: dict | None,
) -> None:
    caplog.set_level(logging.DEBUG, logger="mimir.session_boundary_log")
    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(
            args, 1,
            json.dumps({
                "data": {
                    "a0": missing_node,
                    "a1": {"issueOrPullRequest": {
                        "__typename": "PullRequest", "state": "MERGED",
                    }},
                },
                "errors": [{
                    "type": "NOT_FOUND", "path": ["a0", "issueOrPullRequest"],
                }],
            }), "gh: Could not resolve to an issue or pull request\n",
        )

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary(
            "issue #2178 queued", "PR #1187 awaits merge",
            "issue #2178 and PR #1187 need follow-up",
        ),
        default_repo="octo/repo",
    )
    assert boundaries[0]["unfinished"] == [
        "issue #2178 queued [unverified]",
        "issue #2178 and PR #1187 need follow-up [unverified]",
    ]
    assert not [
        record for record in caplog.records
        if record.name == "mimir.session_boundary_log" and record.levelno > logging.DEBUG
    ]


def test_validation_all_aliases_not_found_is_not_a_request_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="mimir.session_boundary_log")
    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(
            args, 1,
            json.dumps({
                "data": {"a0": None, "a1": {"issueOrPullRequest": None}},
                "errors": [
                    {"type": "NOT_FOUND", "path": ["a0"]},
                    {"type": "NOT_FOUND", "path": ["a1", "issueOrPullRequest"]},
                ],
            }), "gh: Not found\n",
        )

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary("issue #2178 queued", "PR #2179 awaits review"),
        default_repo="octo/repo",
    )
    assert boundaries[0]["unfinished"] == [
        "issue #2178 queued [unverified]", "PR #2179 awaits review [unverified]",
    ]
    assert not [
        record for record in caplog.records
        if record.name == "mimir.session_boundary_log" and record.levelno > logging.DEBUG
    ]


@pytest.mark.parametrize("stdout", [
    "",
    json.dumps({"errors": [{"type": "UNAUTHORIZED"}]}),
    "not json",
    json.dumps({
        "data": {"a0": {"issueOrPullRequest": {
            "__typename": "PullRequest", "state": "MERGED",
        }}},
        "errors": [{"type": "UNAUTHORIZED", "path": ["a1"]}],
    }),
    *[
        pytest.param(
            json.dumps({
                "data": {
                    "a0": {"issueOrPullRequest": {
                        "__typename": "PullRequest", "state": "MERGED",
                    }},
                    "a1": None,
                },
                "errors": [{"type": "NOT_FOUND", "path": path}],
            }),
            id=f"invalid-not-found-path-{path}",
        )
        for path in (None, [], ["unrequested"], ["a2"])
    ],
    *[
        pytest.param(
            json.dumps({
                "data": {
                    "a0": {"issueOrPullRequest": {
                        "__typename": "PullRequest", "state": "MERGED",
                    }},
                    "a1": None,
                },
                "errors": [{"type": error_type, "path": ["a1"]}],
            }),
            id=f"present-alias-{error_type.lower()}",
        )
        for error_type in ("FORBIDDEN", "UNAUTHORIZED")
    ],
])
def test_validation_full_github_failure_marks_all_unverified(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, stdout: str,
) -> None:
    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(args, 1, stdout, "gh: auth failed\n")

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary("PR #1187 merged", "issue #2116 queued"),
        default_repo="octo/repo",
    )
    assert boundaries[0]["unfinished"] == [
        "PR #1187 merged [unverified]", "issue #2116 queued [unverified]",
    ]
    assert any(
        record.name == "mimir.session_boundary_log"
        and record.levelno == logging.ERROR
        and record.getMessage() == "unfinished-work GitHub validation failed"
        for record in caplog.records
    )


def test_validation_github_timeout_keeps_all_items_and_logs_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    def fake_run(args, **kwargs):
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", fake_run)
    boundaries = validate_unfinished_work(
        _boundary("PR #1187 merged", "issue #2116 queued"),
        default_repo="octo/repo",
    )
    assert boundaries[0]["unfinished"] == [
        "PR #1187 merged [unverified]", "issue #2116 queued [unverified]",
    ]
    assert any(
        record.name == "mimir.session_boundary_log"
        and record.levelno == logging.ERROR
        and record.getMessage() == "unfinished-work GitHub validation failed"
        for record in caplog.records
    )


def test_validation_failure_keeps_item_unverified_and_stale_hedge():
    def failed_lookup(refs):
        raise RuntimeError("GitHub unavailable")

    boundaries = validate_unfinished_work(
        _boundary("PR #1189 awaits review"),
        default_repo="octo/repo",
        lookup=failed_lookup,
    )
    boundaries[0]["ts"] = "2026-05-09T14:00:00+00:00"
    rendered = render_session_summaries(boundaries, now=_NOW)
    assert "PR #1189 awaits review [unverified]" in rendered
    assert "Unfinished [verify before quoting]" in rendered


def test_validation_caps_artifacts_in_single_batch():
    seen: list[GithubArtifact] = []

    def lookup(refs):
        seen.extend(refs)
        return {ref: "OPEN" for ref in refs}

    boundaries = validate_unfinished_work(
        _boundary("PR #1 open", "PR #2 open", "PR #3 open"),
        default_repo="octo/repo",
        lookup=lookup,
        max_lookups=2,
    )
    assert [ref.value for ref in seen] == ["1", "2"]
    assert boundaries[0]["unfinished"] == [
        "PR #1 open", "PR #2 open", "PR #3 open [unverified]",
    ]


def test_validation_drops_unpushed_claim_when_commit_is_remote():
    item = (
        "Commit 2f778518d on branch fix/test is locally committed "
        "but not pushed"
    )

    def lookup(refs):
        return {
            ref: "REMOTE" if ref.kind == "commit" else None
            for ref in refs
        }

    boundaries = validate_unfinished_work(
        _boundary(item), default_repo="octo/repo", lookup=lookup,
    )
    assert boundaries[0]["unfinished"] == []


def test_plain_rendering_does_not_validate_or_call_network(monkeypatch):
    def unexpected(*args, **kwargs):
        raise AssertionError("rendering must remain offline")

    monkeypatch.setattr("mimir.session_boundary_log.subprocess.run", unexpected)
    rendered = render_session_summaries(_boundary("PR #1188 still open"))
    assert "PR #1188 still open" in rendered


# ---- _format_relative_age ----------------------------------------------


def test_format_relative_age_buckets():
    """Buckets match feedback.py's ``target_age`` pattern: <1m / Nm /
    ~Nh / ~Nd. Boundary cases: 60s == 1m (not <1m), 3600s == ~1h
    (not 60m), 86400s == ~1d."""
    assert _format_relative_age("2026-05-09T17:59:30+00:00", _NOW) == "<1m ago"
    assert _format_relative_age("2026-05-09T17:30:00+00:00", _NOW) == "30m ago"
    assert _format_relative_age("2026-05-09T14:00:00+00:00", _NOW) == "~4h ago"
    assert _format_relative_age("2026-05-06T18:00:00+00:00", _NOW) == "~3d ago"


def test_format_relative_age_returns_none_when_unparseable():
    assert _format_relative_age("garbage", _NOW) is None
    assert _format_relative_age("", _NOW) is None


def test_format_relative_age_returns_none_when_now_is_none():
    """The ``now`` param is the wall-clock reference; without it,
    age can't be computed and the renderer skips the marker."""
    assert _format_relative_age("2026-05-09T14:00:00+00:00", None) is None


def test_format_relative_age_handles_z_suffix():
    """ISO-8601 with ``Z`` suffix is common — fromisoformat needs the
    ``+00:00`` form, so the parser converts it."""
    assert _format_relative_age("2026-05-09T14:00:00Z", _NOW) == "~4h ago"


# ---- _format_turn_count -------------------------------------------------


def test_format_turn_count_singular_and_plural():
    assert _format_turn_count(0) == "0 turns this channel"
    assert _format_turn_count(1) == "1 turn this channel"
    assert _format_turn_count(8) == "8 turns this channel"


# ---- _apply_closed_since -----------------------------------------------


def test_apply_closed_since_drops_substring_match():
    out = _apply_closed_since(
        ["PRs #71 + #72 awaiting operator review/merge",
         "schedule follow-up with Alice"],
        ["#71"],
    )
    # "#71" appears in the first item → dropped. Second item stays.
    assert out == ["schedule follow-up with Alice"]


def test_apply_closed_since_partial_resolution_drops_whole_item():
    """Documented behavior (chainlink #63): when only #71 of "#71 + #72"
    is resolved, the whole "PRs #71 + #72" item drops because of the
    substring match. The synthesis turn is expected to re-list the
    still-open piece (e.g. "PR #72") in the new boundary's
    ``unfinished`` so the live state carries forward."""
    out = _apply_closed_since(
        ["PRs #71 + #72 awaiting", "PR #72 still awaiting"],
        ["#71"],
    )
    # First dropped (contains #71); second kept (contains only #72).
    assert out == ["PR #72 still awaiting"]


def test_apply_closed_since_case_insensitive():
    out = _apply_closed_since(
        ["chainlink #29 G17 awaiting"],
        ["CHAINLINK #29 G17"],
    )
    assert out == []


def test_apply_closed_since_empty_refs_keeps_all():
    out = _apply_closed_since(
        ["item one", "item two"], [],
    )
    assert out == ["item one", "item two"]


def test_apply_closed_since_strips_blank_items():
    out = _apply_closed_since(
        ["", "  ", "real item"], [],
    )
    assert out == ["real item"]


# ---- _apply_closed_since: digit-aware word boundary (PR #86 nit) -------


def test_apply_closed_since_digit_boundary_short_ref_no_collision():
    """Mimir's PR #86 nit: ``#1`` must NOT substring-match ``#10`` /
    ``#100``. Digit-aware lookahead/lookbehind closes the collision
    while keeping ``#1`` matching when it stands alone."""
    out = _apply_closed_since(
        ["chainlink #1 awaiting", "PR #10 still pending", "PR #100 in flight"],
        ["#1"],
    )
    # "chainlink #1 awaiting" → #1 followed by space (not digit) → match → drop.
    # "#10 still pending" → #1 followed by 0 (digit) → no match → keep.
    # "#100 in flight" → #1 followed by 0 (digit) → no match → keep.
    assert out == ["PR #10 still pending", "PR #100 in flight"]


def test_apply_closed_since_digit_boundary_left_side():
    """Symmetric guard: ``#1`` shouldn't match a longer ref where #1
    sits at the right edge of digits (e.g. ``#11`` contains ``11``,
    where ``1`` could be confused with the second digit)."""
    out = _apply_closed_since(
        ["#11 still pending"],
        ["#1"],
    )
    # In "#11", the "#1" position is at chars 0-1, followed by digit '1' →
    # lookahead fails → no match → "#11" kept.
    assert out == ["#11 still pending"]


def test_apply_closed_since_multi_digit_refs_still_match():
    """Sanity: the digit-boundary rule doesn't break legitimate
    multi-digit refs. ``#71`` still matches ``"PR #71 awaiting"``."""
    out = _apply_closed_since(
        ["PR #71 awaiting", "PR #72 still open"],
        ["#71"],
    )
    assert out == ["PR #72 still open"]


def test_apply_closed_since_chainlink_id_with_subref():
    """Refs with internal whitespace + non-digit chars (e.g. chainlink
    sub-question IDs like ``chainlink #29 G17``) still match end-to-end
    when present verbatim."""
    out = _apply_closed_since(
        ["chainlink #29 G17 awaiting", "chainlink #29 G18 awaiting"],
        ["chainlink #29 G17"],
    )
    # G17 matches; G18 does not (different sub-id).
    assert out == ["chainlink #29 G18 awaiting"]


def test_apply_closed_since_logs_drops_at_debug(caplog):
    """Mimir's PR #86 observability nit: dropped items log at DEBUG so
    future-mimir debugging "why didn't this show up?" has an audit
    trail. Caller is expected to enable DEBUG logging when needed."""
    import logging
    with caplog.at_level(logging.DEBUG, logger="mimir.session_boundary_log"):
        _apply_closed_since(["PR #71 awaiting"], ["#71"])
    # caplog captures the ``log.debug(...)`` call inside the applier.
    drops = [
        r for r in caplog.records
        if "session_summary_unfinished_filtered" in r.getMessage()
    ]
    assert len(drops) == 1
    assert "PR #71 awaiting" in drops[0].getMessage()


# ---- closed_since asymmetry: later resolves earlier (PR #86 nit) -------


def test_closed_since_does_not_apply_to_later_boundaries():
    """Mimir's PR #86 correctness nit: T1 closes #71, T2 (later)
    re-lists ``"#71 reverted, reopened"`` as unfinished. T2's item
    must NOT be dropped — closed_since is asymmetric (later resolves
    earlier, not the other way around). Pre-fix this test would
    fail because the global aggregation was time-blind."""
    boundaries = [
        # T2 (newest first per recent() ordering) — re-lists #71 as
        # unfinished after a revert.
        {
            "ts": "2026-05-09T17:00:00+00:00",
            "channel_id": "c",
            "summary": "Revert landed.",
            "unfinished": ["#71 reverted, reopened"],
        },
        # T1 — earlier closure.
        {
            "ts": "2026-05-09T13:00:00+00:00",
            "channel_id": "c",
            "summary": "Initial #71 merge.",
            "unfinished": [],
            "closed_since": ["#71"],
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    # T2's "#71 reverted, reopened" must survive — it's the live state.
    assert "#71 reverted, reopened" in out


def test_closed_since_self_does_not_drop_self_unfinished():
    """A boundary's own closed_since records what the synthesis-turn
    resolved during the just-ended session. The boundary's own
    ``unfinished`` is the curated list of what's still open AFTER
    those closures — self-closed_since shouldn't filter
    self-unfinished. The asymmetric rule (later only) handles this
    naturally because the boundary isn't "later than" itself."""
    boundaries = [{
        "ts": "2026-05-09T17:00:00+00:00",
        "channel_id": "c",
        "summary": "s",
        "unfinished": ["#71 still has a follow-up to do"],
        "closed_since": ["#71"],  # initial #71 merge happened mid-session
    }]
    out = render_session_summaries(boundaries, now=_NOW)
    # The agent's intentional re-listing must survive its own
    # closed_since.
    assert "#71 still has a follow-up to do" in out


def test_closed_since_unparseable_timestamps_apply_conservatively():
    """When timestamps can't be parsed, comparison is impossible;
    fall back to applying all closed_since (preserves the older
    symmetric behavior). Documented edge case — production traffic
    has parseable ISO timestamps."""
    boundaries = [
        {
            "ts": "garbage-ts-1",
            "channel_id": "c",
            "summary": "s",
            "unfinished": ["#71 awaiting"],
        },
        {
            "ts": "garbage-ts-2",
            "channel_id": "c",
            "summary": "s",
            "closed_since": ["#71"],
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    assert "#71 awaiting" not in out


# ---- render_session_summaries: header markers ---------------------------


def test_render_no_markers_when_no_now_and_no_turn_counts():
    """Backwards-compat shape: legacy callers passing only
    ``boundaries`` get the original layout — no age, no turn count."""
    boundaries = [{
        "ts": "2026-05-09T14:00:00+00:00",
        "channel_id": "discord-1",
        "summary": "test",
    }]
    out = render_session_summaries(boundaries)
    assert "(discord-1)" in out
    assert "ago" not in out
    assert "turns" not in out


def test_render_age_marker_when_now_supplied():
    boundaries = [{
        "ts": "2026-05-09T14:00:00+00:00",
        "channel_id": "discord-1",
        "summary": "test",
    }]
    out = render_session_summaries(boundaries, now=_NOW)
    assert "(~4h ago) (discord-1)" in out


def test_render_turn_count_marker_when_counts_supplied():
    """Empty turn_counts dict still triggers rendering — explicit
    "0 turns this channel" is more informative than absence."""
    boundaries = [{
        "ts": "2026-05-09T14:00:00+00:00",
        "channel_id": "discord-1",
        "summary": "test",
    }]
    out = render_session_summaries(
        boundaries,
        turn_counts={"2026-05-09T14:00:00+00:00": 8},
    )
    assert "(8 turns this channel) (discord-1)" in out


def test_render_both_markers_when_both_supplied():
    """Mimir's chainlink #63 example shape: ``12:23 (~4h ago, 8 turns
    this channel) — <summary>``."""
    boundaries = [{
        "ts": "2026-05-09T14:00:00+00:00",
        "channel_id": "discord-1",
        "summary": "test",
    }]
    out = render_session_summaries(
        boundaries,
        now=_NOW,
        turn_counts={"2026-05-09T14:00:00+00:00": 8},
    )
    assert "(~4h ago, 8 turns this channel) (discord-1)" in out


# ---- render_session_summaries: [verify before quoting] suffix ----------


def test_verify_suffix_trips_on_age_alone():
    """Age >= 2h, turns < 5 → suffix appears (age signal alone is enough)."""
    boundaries = [{
        "ts": "2026-05-09T14:00:00+00:00",  # 4h ago
        "channel_id": "c",
        "summary": "s",
        "unfinished": ["item one"],
    }]
    out = render_session_summaries(
        boundaries, now=_NOW,
        turn_counts={"2026-05-09T14:00:00+00:00": 0},
        stale_age_hours=2, stale_turns=5,
    )
    assert "Unfinished [verify before quoting]: item one" in out


def test_verify_suffix_trips_on_turns_alone():
    """Age < 2h, turns >= 5 → suffix appears (turn signal alone is enough)."""
    boundaries = [{
        "ts": "2026-05-09T17:30:00+00:00",  # 30m ago — under age threshold
        "channel_id": "c",
        "summary": "s",
        "unfinished": ["item one"],
    }]
    out = render_session_summaries(
        boundaries, now=_NOW,
        turn_counts={"2026-05-09T17:30:00+00:00": 8},
        stale_age_hours=2, stale_turns=5,
    )
    assert "Unfinished [verify before quoting]: item one" in out


def test_verify_suffix_absent_when_neither_threshold_trips():
    boundaries = [{
        "ts": "2026-05-09T17:30:00+00:00",
        "channel_id": "c",
        "summary": "s",
        "unfinished": ["item one"],
    }]
    out = render_session_summaries(
        boundaries, now=_NOW,
        turn_counts={"2026-05-09T17:30:00+00:00": 2},
        stale_age_hours=2, stale_turns=5,
    )
    assert "Unfinished: item one" in out
    assert "verify before quoting" not in out


def test_thresholds_configurable():
    """Tightening the age threshold to 1h trips on the same 30m-old
    boundary IF we lower it below the actual age. Locks the
    contract that callers can tune both knobs."""
    boundaries = [{
        "ts": "2026-05-09T17:00:00+00:00",  # 1h ago
        "channel_id": "c",
        "summary": "s",
        "unfinished": ["item one"],
    }]
    out_relaxed = render_session_summaries(
        boundaries, now=_NOW,
        turn_counts={"2026-05-09T17:00:00+00:00": 0},
        stale_age_hours=2, stale_turns=5,
    )
    assert "verify before quoting" not in out_relaxed
    out_strict = render_session_summaries(
        boundaries, now=_NOW,
        turn_counts={"2026-05-09T17:00:00+00:00": 0},
        stale_age_hours=1, stale_turns=5,
    )
    assert "verify before quoting" in out_strict


# ---- render_session_summaries: closed_since applier --------------------


def test_closed_since_drops_resolved_items_from_earlier_boundary():
    """The acceptance scenario from chainlink #63: T0 boundary lists
    #71 unfinished, T2 boundary's closed_since=[#71], and the prompt
    builder drops #71 from the T0 rendering."""
    boundaries = [
        {
            "ts": "2026-05-09T14:00:00+00:00",
            "channel_id": "discord-1",
            "summary": "Worked on PRs.",
            "unfinished": ["PR #71 awaiting merge", "follow up with Alice"],
        },
        {
            "ts": "2026-05-09T17:00:00+00:00",
            "channel_id": "discord-1",
            "summary": "Followed up.",
            "unfinished": [],
            "closed_since": ["#71"],
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    # T0's "PR #71" got dropped (matches #71); "follow up with Alice"
    # remains because no closed_since ref appears in it.
    assert "PR #71 awaiting" not in out
    assert "follow up with Alice" in out


def test_closed_since_short_refs_ignored():
    """Single-character refs would over-match (e.g. "#" appears in any
    PR ref). The applier filters refs below
    ``_MIN_CLOSED_SINCE_REF_LEN`` before substring-matching."""
    boundaries = [
        {
            "ts": "2026-05-09T14:00:00+00:00",
            "channel_id": "discord-1",
            "summary": "s",
            "unfinished": ["PR #71 awaiting"],
        },
        {
            "ts": "2026-05-09T17:00:00+00:00",
            "channel_id": "discord-1",
            "summary": "s",
            "closed_since": ["#"],  # too short — should be ignored
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    assert "PR #71 awaiting" in out


def test_closed_since_aggregates_across_later_boundaries():
    """Multiple later boundaries' closed_since refs all apply to
    earlier Unfinished items."""
    boundaries = [
        {
            "ts": "2026-05-09T10:00:00+00:00",
            "channel_id": "c",
            "summary": "s",
            "unfinished": ["#71", "#72", "still open"],
        },
        {
            "ts": "2026-05-09T13:00:00+00:00",
            "channel_id": "c",
            "summary": "s",
            "closed_since": ["#71"],
        },
        {
            "ts": "2026-05-09T17:00:00+00:00",
            "channel_id": "c",
            "summary": "s",
            "closed_since": ["#72"],
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    # #71 closed by middle boundary, #72 closed by last; both drop.
    # The "still open" item stays.
    # Note: T1's unfinished list is just ["#71", "#72", "still open"];
    # only "still open" should remain after closed_since application.
    assert "still open" in out
    # Look at the rendered Unfinished line for T1 (the only boundary
    # with unfinished items): it should contain ONLY "still open".
    # Refs #71/#72 substring-match every literal occurrence of those
    # in unfinished items, so they drop.
    unfinished_lines = [l for l in out.splitlines() if "Unfinished" in l]
    assert len(unfinished_lines) == 1
    assert "#71" not in unfinished_lines[0]
    assert "#72" not in unfinished_lines[0]
    assert "still open" in unfinished_lines[0]


# ---- render: SAGA-shape compatibility (latent fix) ---------------------


def test_render_accepts_saga_native_field_names():
    """SAGA's ``get_last_sessions`` historically returned ``timestamp``
    + ``channel`` (not ``ts`` + ``channel_id``). The renderer now
    accepts both shapes so a future SAGA-sourced boundary doesn't
    show up as ``- (-) — (no summary)``."""
    boundaries = [{
        "timestamp": "2026-05-09T14:00:00+00:00",
        "channel": "discord-1",
        "summary": "saga-shape test",
    }]
    out = render_session_summaries(boundaries, now=_NOW)
    assert "2026-05-09 14:00" in out
    assert "(discord-1)" in out
    assert "saga-shape test" in out


# ---- count_turns_since --------------------------------------------------


def test_count_turns_since_basic(tmp_path: Path):
    """Walks turns.jsonl and counts records with ``ts > since`` on the
    target channel. Records on other channels and records at-or-before
    the cutoff don't contribute."""
    path = tmp_path / "turns.jsonl"
    path.write_text(
        json.dumps({"ts": "2026-05-09T13:00:00+00:00", "channel_id": "c"}) + "\n"
        + json.dumps({"ts": "2026-05-09T15:00:00+00:00", "channel_id": "c"}) + "\n"
        + json.dumps({"ts": "2026-05-09T16:00:00+00:00", "channel_id": "c"}) + "\n"
        + json.dumps({"ts": "2026-05-09T15:30:00+00:00", "channel_id": "other"}) + "\n"
    )
    n = count_turns_since(
        path, channel_id="c", since_ts="2026-05-09T14:00:00+00:00",
    )
    # 15:00 + 16:00 are after 14:00 on channel c → 2.
    # 13:00 is before; 15:30 is on the other channel.
    assert n == 2


def test_count_turns_since_missing_path_returns_zero(tmp_path: Path):
    n = count_turns_since(
        tmp_path / "nope.jsonl",
        channel_id="c", since_ts="2026-05-09T14:00:00+00:00",
    )
    assert n == 0


def test_count_turns_since_empty_since_returns_zero(tmp_path: Path):
    """Empty since_ts would otherwise match every record (any string >
    ""). Guard so a boundary with no ``ts`` doesn't accidentally count
    every turn ever."""
    path = tmp_path / "turns.jsonl"
    path.write_text(
        json.dumps({"ts": "2026-05-09T13:00:00+00:00", "channel_id": "c"}) + "\n"
    )
    n = count_turns_since(path, channel_id="c", since_ts="")
    assert n == 0


def test_count_turns_since_uses_snapshot_callable_when_supplied(tmp_path: Path):
    """The agent passes ``self._turns_snapshot.records`` so the cached
    in-memory tail is reused. Confirm the helper consults the
    callable instead of re-reading the file."""
    fake_records: list[dict] = [
        {"ts": "2026-05-09T15:00:00+00:00", "channel_id": "c"},
        {"ts": "2026-05-09T16:00:00+00:00", "channel_id": "c"},
        {"ts": "2026-05-09T13:00:00+00:00", "channel_id": "c"},
    ]
    n = count_turns_since(
        tmp_path / "does-not-exist.jsonl",
        channel_id="c",
        since_ts="2026-05-09T14:00:00+00:00",
        snapshot_records=lambda: fake_records,
    )
    assert n == 2


def test_count_turns_since_many_scans_records_once(tmp_path: Path):
    """Multiple boundary headers should be annotated from one records pass.

    The agent calls this helper inside ``asyncio.to_thread``; keeping all
    cutoffs in one synchronous pass prevents one tail-drain per recent
    boundary.
    """
    calls = 0

    def fake_records():
        nonlocal calls
        calls += 1
        return [
            {"ts": "2026-05-09T17:00:00+00:00", "channel_id": "c"},
            {"ts": "2026-05-09T15:00:00+00:00", "channel_id": "c"},
            {"ts": "2026-05-09T13:00:00+00:00", "channel_id": "c"},
            {"ts": "2026-05-09T16:00:00+00:00", "channel_id": "other"},
        ]

    counts = count_turns_since_many(
        tmp_path / "does-not-exist.jsonl",
        channel_id="c",
        since_timestamps=[
            "2026-05-09T12:00:00+00:00",
            "2026-05-09T14:00:00+00:00",
            "2026-05-09T16:00:00+00:00",
            "",
        ],
        snapshot_records=fake_records,
    )

    assert calls == 1
    assert counts == {
        "2026-05-09T12:00:00+00:00": 3,
        "2026-05-09T14:00:00+00:00": 2,
        "2026-05-09T16:00:00+00:00": 1,
    }


# ---- end-to-end T0/T1/T2 acceptance scenario ---------------------------


def test_acceptance_t0_t1_t2_drops_resolved_items():
    """Acceptance criterion from chainlink #63:
       T0:    boundary written with Unfinished=[#X]
       T0+1h: turn closes #X
       T0+2h: synthesis writes a closed_since=[#X] corrective override.
       Subsequent prompt: #X must NOT appear as unfinished.

    Feeds the renderer the same boundary shape SagaStore's
    ``recent_session_boundaries()`` returns; verifies closed_since
    aggregation flows across boundaries and drops the resolved item."""
    # Newest-first ordering matches what recent_session_boundaries()
    # produces. The renderer accepts whatever order the source supplies;
    # closed_since aggregation walks all boundaries regardless of order.
    boundaries = [
        {
            "ts": "2026-05-09T16:00:00+00:00",  # T0+2h, newer
            "channel_id": "c",
            "saga_session_id": "s2",
            "summary": "Followed up; #X merged.",
            "unfinished": [],
            "closed_since": ["#X"],
        },
        {
            "ts": "2026-05-09T14:00:00+00:00",  # T0, older
            "channel_id": "c",
            "saga_session_id": "s1",
            "summary": "Worked on #X.",
            "unfinished": ["PR #X awaiting operator merge"],
        },
    ]
    out = render_session_summaries(boundaries, now=_NOW)
    assert out is not None
    # The T0 Unfinished item containing "#X" must not appear.
    assert "PR #X awaiting operator merge" not in out
    # The corrective summary line still renders.
    assert "Followed up; #X merged." in out
