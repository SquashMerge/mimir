"""Timestamped, multi-toolchain regression fixtures for bounded CI excerpts."""

from __future__ import annotations

import inspect
import re
from io import BytesIO

import pytest

from mimir_cultivate import ci


PREFIX = b"2026-11-20T02:09:44.2169640Z "
PASSING = PREFIX + b"ok 123 - schema subtest accepts the catalog entry\n"
STEP = PREFIX + b"##[group]Run cargo test && npm test\n"
EXIT = PREFIX + b"##[error]Process completed with exit code 101.\n"


def timestamped(text):
    return b"".join(PREFIX + line + b"\n" for line in text.encode().splitlines())


FAILURES = {
    "rustc": (
        "error[E0425]: cannot find function `explain` in this scope\n"
        "   --> src/rules/explanation_groups.rs:251:9\n"
        "    |\n"
        "251 |     explain(group);\n"
        "    |     ^^^^^^^ not found in this scope\n"
    ),
    "node": (
        "\u2716 catalog SDK matches the schema (10.2ms)\n"
        "  AssertionError [ERR_ASSERTION]: Expected values to be strictly equal:\n"
        "  48 !== 45\n"
        "      at tests/mcp-catalog-sdk.test.mjs:66:10\n"
    ),
    "nextest": (
        "FAIL [ 0.011s ] trellis mcp::tools_tests::spec_table_names_are_the_catalog_names\n"
        "thread 'spec_table_names_are_the_catalog_names' panicked at src/mcp/tools_tests.rs:1339:9:\n"
        "assertion `left == right` failed\n"
        "  left: [\"actual_table\"]\n"
        " right: [\"expected_table\"]\n"
    ),
    "pytest": (
        "================ FAILURES ================\n"
        "________________ test_catalog ________________\n"
        "tests/test_catalog.py:66: in test_catalog\n"
        "E   AssertionError: 48 != 45\n"
        "================ short test summary info ================\n"
        "FAILED tests/test_catalog.py::test_catalog - AssertionError: 48 != 45\n"
        "1 failed\n"
    ),
}


@pytest.fixture(params=FAILURES)
def failed_job(request):
    failure = timestamped(FAILURES[request.param])
    # Neither retaining the first 32 KiB nor the last 32 KiB can find the cause.
    log = (
        STEP + PASSING * 1800 + failure + PASSING * 1800 + EXIT
        + timestamped("##[group]Run cleanup") + PASSING * 1800
    )
    return log, failure


def test_excerpt_keeps_timestamped_cause_step_and_exit(failed_job):
    log, failure = failed_job
    excerpt = ci._select_excerpt(BytesIO(log), ci.LOG_EXCERPT_BYTES, "")
    assert failure in excerpt
    assert STEP in excerpt
    assert EXIT in excerpt
    assert len(excerpt) <= ci.LOG_EXCERPT_BYTES
    assert ci.TRUNCATION_MARKER in excerpt
    assert re.search(rb"\[omitted \d+ bytes\]", excerpt)
    excerpt.decode("utf-8")  # The bound must not split a multibyte character.


@pytest.mark.parametrize("marker", [
    "error[E0425]: missing function",
    "error: could not compile trellis",
    "\u2716 failing catalog test",
    "not ok 42 - catalog agrees",
    "  AssertionError [ERR_ASSERTION]: catalog differs",
    "FAIL [ 0.011s ] spec_catalog",
    "thread 'spec_catalog' panicked at src/tests.rs:66:9:",
    "assertion `left == right` failed",
    "  left: 48",
    " right: 45",
    "FAILED catalog test",
    "failures:",
    "##[error]Process completed with exit code 101.",
])
def test_excerpt_never_only_passing_when_failure_marker_exists(marker):
    failure = timestamped(marker)
    log = STEP + PASSING * 1800 + failure + PASSING * 1800
    excerpt = ci._select_excerpt(BytesIO(log), 1024, "")
    assert failure in excerpt
    assert STEP in excerpt
    assert len(excerpt) <= 1024


def test_excerpt_earliest_causes_win_over_error_summaries_and_tail():
    first = timestamped(FAILURES["rustc"])
    second = timestamped(FAILURES["node"])
    log = (
        STEP + PASSING * 1800 + first + PASSING * 1800 + second
        + PASSING * 1800 + EXIT * 1000 + PASSING * 1800
    )
    excerpt = ci._select_excerpt(BytesIO(log), 2048, "")
    assert first in excerpt
    assert second in excerpt
    assert EXIT in excerpt
    assert STEP in excerpt
    assert len(excerpt) <= 2048


def test_excerpt_keeps_non_pytest_final_summary_when_budget_allows():
    failure = timestamped(FAILURES["rustc"])
    final_lines = timestamped(
        "Build summary: catalog compilation did not complete\n"
        "Build wrapper exited with status 101"
    )
    # Keep these plain final lines far from every causal/error anchor so only
    # tail selection can retain them, not diagnostic-context expansion.
    log = (
        STEP + PASSING * 20 + failure + PASSING * 1800 + EXIT
        + PASSING * 1800 + final_lines
    )
    assert len(log) > ci.LOG_EXCERPT_BYTES
    excerpt = ci._select_excerpt(BytesIO(log), 2048, "")
    assert failure in excerpt
    assert STEP in excerpt
    assert EXIT in excerpt
    assert final_lines in excerpt
    assert len(excerpt) <= 2048
    assert ci.TRUNCATION_MARKER in excerpt


def test_excerpt_names_all_omitted_regions_with_exact_byte_counts():
    failure = timestamped(FAILURES["rustc"])
    log = STEP + PASSING * 1800 + failure + PASSING * 1800 + EXIT + PASSING * 1800
    excerpt = ci._select_excerpt(BytesIO(log), 2048, "")
    omitted = sum(int(count) for count in re.findall(rb"\[omitted (\d+) bytes\]", excerpt))
    retained = re.sub(rb"\n\[omitted \d+ bytes\]\n", b"", excerpt)
    retained = retained.removesuffix(ci.TRUNCATION_MARKER)
    assert len(retained) + omitted == len(log)
    assert excerpt.endswith(ci.TRUNCATION_MARKER)


def test_excerpt_redacts_secrets_and_scrubs_controls_in_new_failure_blocks():
    token = "private-token"
    secret = "ghp_" + "A" * 36
    failure = timestamped(
        f"\x1b[31merror[E0425]: missing function {token} {secret}\x1b[0m\n"
        "  --> src/tests.rs:66:9\n"
        "\x1b]8;;https://untrusted.example\x07code frame\x1b]8;;\x07"
    )
    excerpt = ci._select_excerpt(BytesIO(PASSING * 1800 + failure + PASSING * 1800), 1024, token)
    assert b"error[E0425]" in excerpt
    assert b"src/tests.rs:66:9" in excerpt
    assert b"code frame" in excerpt
    assert token.encode() not in excerpt
    assert secret.encode() not in excerpt
    assert b"[REDACTED]" in excerpt
    assert b"\x1b" not in excerpt
    assert b"untrusted.example" not in excerpt
    assert len(excerpt) <= 1024


def test_excerpt_skips_oversized_lines_adjacent_to_failure():
    failure = timestamped(FAILURES["rustc"])
    huge = b"password=" + b"x" * ci._CHUNK_BYTES + b"secret-tail\n"
    log = PASSING * 1000 + huge + failure + huge + PASSING * 1000
    excerpt = ci._select_excerpt(BytesIO(log), 1024, "")
    assert failure in excerpt
    assert b"secret-tail" not in excerpt
    assert b"password=" not in excerpt
    assert len(excerpt) <= 1024


@pytest.mark.parametrize("marker", ["error[E0425]: missing function", "##[error]Build failed"])
def test_excerpt_keeps_prefix_of_diagnostic_line_larger_than_budget(marker):
    failure = timestamped(marker + " " + "x" * 4000)
    excerpt = ci._select_excerpt(BytesIO(PASSING * 1000 + failure + PASSING * 1000), 1024, "")
    assert marker.encode() in excerpt
    assert len(excerpt) <= 1024
    assert excerpt.endswith(ci.TRUNCATION_MARKER)


def test_excerpt_pytest_cause_and_step_win_over_oversized_summary():
    failure = timestamped(
        "= FAILURES =\n"
        "____ test_catalog ____\n"
        "E   AssertionError: 48 != 45"
    )
    summary = timestamped("= short test summary info =\n") + timestamped(
        "FAILED tests/test_catalog.py::test_catalog"
    ) * 1000
    excerpt = ci._select_excerpt(BytesIO(STEP + PASSING * 1000 + failure + summary), 1024, "")
    assert failure in excerpt
    assert STEP in excerpt
    assert len(excerpt) <= 1024


@pytest.mark.parametrize("removed,marker", [
    (rb"^\s*error(?:\[E\d+\])?:", "error[E0425]: missing function"),
    (rb"^\s*(?:\xe2\x9c\x96|not ok\b)|AssertionError", "\u2716 failing catalog test"),
    (rb"^\s*(?:\xe2\x9c\x96|not ok\b)|AssertionError", "not ok 42 - catalog agrees"),
    (rb"^\s*(?:\xe2\x9c\x96|not ok\b)|AssertionError", "AssertionError: catalog differs"),
])
def test_excerpt_marker_mutation_is_killed(monkeypatch, removed, marker):
    pattern = ci._CAUSAL_FAILURE.pattern
    assert removed in pattern
    monkeypatch.setattr(ci, "_CAUSAL_FAILURE", re.compile(pattern.replace(removed, rb"(?!)")))
    # Re-run the same regression assertion, not a separate mutation-only oracle.
    with pytest.raises(AssertionError):
        test_excerpt_never_only_passing_when_failure_marker_exists(marker)


def test_excerpt_oversized_continuation_is_not_a_failure():
    # Align the continuation with readline's bound. It must not be interpreted
    # as a new diagnostic line, nor disclose a fragment of an oversized secret.
    log = b"x" * (ci._CHUNK_BYTES + 1) + b"error[E0425]: oversized-secret\n"
    excerpt = ci._select_excerpt(BytesIO(log), 1024, "")
    assert b"oversized-secret" not in excerpt


def test_excerpt_oversized_line_guard_mutation_is_killed(monkeypatch):
    source = inspect.getsource(ci._select_excerpt)
    guard = "if len(line) > _CHUNK_BYTES or oversized:"
    assert guard in source
    namespace = dict(vars(ci))
    exec(compile(source.replace(guard, "if False:"), "<mutated-excerpt>", "exec"), namespace)
    monkeypatch.setattr(ci, "_select_excerpt", namespace["_select_excerpt"])
    with pytest.raises(AssertionError):
        test_excerpt_oversized_continuation_is_not_a_failure()


def test_excerpt_span_budget_includes_omission_labels():
    selected = []
    # The content alone fits, but both omission labels and the marker do not.
    assert not ci._add_span(selected, (100, 1100), 2000, 1024)
    assert selected == []


def test_excerpt_span_budget_guard_mutation_is_killed(monkeypatch):
    source = inspect.getsource(ci._add_span)
    guard = "if length > limit:"
    assert guard in source
    namespace = dict(vars(ci))
    exec(compile(source.replace(guard, "if False:"), "<mutated-span>", "exec"), namespace)
    monkeypatch.setattr(ci, "_add_span", namespace["_add_span"])
    with pytest.raises(AssertionError):
        test_excerpt_span_budget_includes_omission_labels()


def test_excerpt_preserves_complete_fallback_that_exactly_fits():
    log = b"context " + b"x" * 80 + b"\nfatal: command failed\ncomplete\n"
    assert ci._select_excerpt(BytesIO(log), len(log), "") == log
