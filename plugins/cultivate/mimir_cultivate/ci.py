"""Bounded CI evidence capture and cancellation classification for Cultivate."""

from __future__ import annotations

import codecs
import os
import re
import selectors
import subprocess
import tempfile
import time
import unicodedata
from collections import deque
from typing import Callable

from mimir.redaction import redact_text

LOG_EXCERPT_BYTES = 32 * 1024
TRUNCATION_MARKER = b"\n[truncated]\n"
_CHUNK_BYTES = 64 * 1024
MAX_FULL_DOWNLOAD_BYTES = 64 * 1024 * 1024
_CAUSAL_FAILURE = re.compile(
    rb"^\s*error(?:\[E\d+\])?:"
    rb"|^\s*FAIL\s+\["
    rb"|panicked at|\bassertion\b|^\s*(?:left|right):"
    rb"|^\s*(?:\xe2\x9c\x96|not ok\b)|AssertionError"
    rb"|\bFAILED\b|^\s*failures:"
)


def classify_cancelled_run(run: dict, runs: list[dict]) -> str:
    """Classify a cancellation using same-head replacement metadata."""
    return cancellation_replacement(run, runs)[0]


def cancellation_replacement(run: dict, runs: list[dict]) -> tuple[str, dict | None]:
    """Return the existing same-head classification and the row supporting it."""
    run_id = run.get("id", run.get("databaseId"))
    head = run.get("head_sha", run.get("headSha"))
    workflow = run.get("workflow_id", run.get("workflowDatabaseId"))
    if type(run_id) is not int or run_id <= 0 or not head:
        return "UNKNOWN", None
    overtaken = None
    for other in runs:
        other_id = other.get("id", other.get("databaseId"))
        if (type(other_id) is not int or other_id <= run_id
                or other.get("head_sha", other.get("headSha")) != head):
            continue
        if workflow and other.get("workflow_id", other.get("workflowDatabaseId")) == workflow:
            return "SUPERSEDED", other
        if other.get("status") == "completed" and other.get("conclusion") == "success":
            overtaken = other
    return ("OVERTAKEN_BY_SUCCESS", overtaken) if overtaken is not None else ("UNKNOWN", None)


def _clean_chunks(output, *, offset: int = 0):
    """Strip controls with constant memory, including across chunk boundaries."""
    output.seek(offset)
    state = "text"
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    while True:
        chunk = output.read(_CHUNK_BYTES)
        clean = []
        for char in decoder.decode(chunk, final=not chunk):
            byte = ord(char)
            if state == "string":
                if byte in (7, 0x9c):
                    state = "text"
                elif byte == 27:
                    state = "string_escape"
            elif state == "string_escape":
                if byte in (92, 7, 0x9c):
                    state = "text"
                elif byte != 27:
                    state = "string"
            elif state == "csi":
                if 0x40 <= byte <= 0x7e:
                    state = "text"
                elif byte == 27:
                    state = "escape"
            elif state == "escape":
                if byte == 91:
                    state = "csi"
                elif byte in (93, 80, 88, 94, 95):
                    state = "string"
                elif 0x20 <= byte <= 0x2f:
                    state = "escape_intermediate"
                else:
                    state = "escape" if byte == 27 else "text"
                    if char in "\t\n" or (byte >= 0x80 and unicodedata.category(char) not in {"Cc", "Cf"}):
                        clean.append(char)
            elif state == "escape_intermediate":
                if 0x30 <= byte <= 0x7e:
                    state = "text"
                elif byte == 27:
                    state = "escape"
            elif byte == 27:
                state = "escape"
            elif byte == 0x9b:
                state = "csi"
            elif byte in (0x90, 0x98, 0x9d, 0x9e, 0x9f):
                state = "string"
            elif char in "\t\n" or unicodedata.category(char) not in {"Cc", "Cf"}:
                clean.append(char)
        yield "".join(clean).encode("utf-8")
        if not chunk:
            return


def clean_log_tail(output, limit: int = LOG_EXCERPT_BYTES) -> bytes:
    if limit <= 0:
        return b""
    tail = bytearray()
    for chunk in _clean_chunks(output):
        tail.extend(chunk)
        del tail[:-limit]
    return bytes(tail).decode("utf-8", errors="ignore").encode("utf-8")


def _omitted_bytes(count: int) -> bytes:
    return f"\n[omitted {count} bytes]\n".encode()


def _merge_spans(spans):
    merged = []
    for start, end in sorted(spans):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def _excerpt_parts(spans, size):
    """Describe both retained offsets and every omitted region."""
    position = 0
    omitted = False
    for start, end in spans:
        if position < start:
            yield _omitted_bytes(start - position)
            omitted = True
        yield (start, end)
        position = end
    if position < size:
        yield _omitted_bytes(size - position)
        omitted = True
    if omitted:
        yield TRUNCATION_MARKER


def _add_span(selected, span, size, limit):
    merged = _merge_spans((*selected, span))
    length = sum(
        part[1] - part[0] if isinstance(part, tuple) else len(part)
        for part in _excerpt_parts(merged, size)
    )
    if length > limit:
        return False
    selected[:] = merged
    return True


def _read_spans(clean, selected, size):
    result = bytearray()
    for part in _excerpt_parts(selected, size):
        if isinstance(part, tuple):
            start, end = part
            clean.seek(start)
            result.extend(clean.read(end - start))
        else:
            result.extend(part)
    return bytes(result)


def _failure_spans(selected, blocks, errors, size, limit):
    # Earliest causal blocks win over later summaries and cleanup output.
    for start, end, before, after, _ in blocks:
        if _add_span(selected, (start, end), size, limit):
            _add_span(selected, (start, after), size, limit)
            _add_span(selected, (before, start), size, limit)
        elif not selected:
            # A valid line can still exceed the excerpt budget. Retain its
            # diagnostic prefix rather than falling back to passing output.
            _add_span(selected, (start, min(end, start + max(1, limit - 128))), size, limit)
    for span, step in errors:
        if not _add_span(selected, span, size, limit) and not selected:
            start, end = span
            _add_span(selected, (start, min(end, start + max(1, limit - 128))), size, limit)
        if step:
            _add_span(selected, step, size, limit)
    for _, _, _, _, step in blocks:
        if step:
            _add_span(selected, step, size, limit)


def _pytest_excerpt(clean, failures, summary, size: int, limit: int, blocks=(), errors=()) -> bytes:
    """Keep the summary and every failure's identity/assertion before context."""
    selected = []
    # The first pass reserves room for every test header and pytest's E lines.
    # Only then spend remaining space on traceback lines closest to those E lines.
    for kind in ("header", "error", "section"):
        for start, end, label, _ in failures:
            span = (start, end)
            if label == kind:
                _add_span(selected, span, size, limit)

    _failure_spans(selected, blocks, errors, size, limit)
    if summary:
        _add_span(selected, summary, size, limit)

    anchors = {}
    for index, (_, _, label, group) in enumerate(failures):
        if label == "error":
            anchors.setdefault(group, []).append(index)
    context = []
    for index, (start, end, label, group) in enumerate(failures):
        if label != "context":
            continue
        points = anchors.get(group, ())
        distance = min((abs(index - point) for point in points), default=len(failures))
        context.append((distance, index, (start, end)))
    for _, _, span in sorted(context):
        _add_span(selected, span, size, limit)
    return _read_spans(clean, selected, size)


def _select_excerpt(output, limit: int, token: str, *, offset: int = 0) -> bytes:
    with tempfile.TemporaryFile() as clean:
        for chunk in _clean_chunks(output, offset=offset):
            clean.write(chunk)
        size = clean.tell()
        clean.seek(0)
        recent = deque(maxlen=8)
        summary = None
        fallback = None
        following = 0
        in_summary = False
        oversized = False
        in_failures = False
        failures = []
        group = 0
        blocks = []
        errors = []
        active = deque()
        tail = deque(maxlen=8)
        step = None
        while True:
            start = clean.tell()
            line = clean.readline(_CHUNK_BYTES + 1)
            if not line:
                break
            if len(line) > _CHUNK_BYTES or oversized:
                oversized = not line.endswith(b"\n")
                recent.clear()
                active.clear()
                tail.clear()
                continue
            end = clean.tell()
            # Classify GitHub Actions payloads without their timestamp prefix;
            # retain the original bytes/offsets so excerpts preserve timestamps.
            payload = re.sub(
                rb"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ", b"", line, count=1,
            )
            if re.match(rb"^=+ (?:FAILURES|ERRORS) =+\s*$", payload):
                in_failures = True
                group += 1
                failures.append((start, end, "section", group))
                blocks.append([start, end, start, end, step])
            elif in_failures and re.match(rb"^=+ .+ =+\s*$", payload):
                in_failures = False
            elif in_failures:
                if re.match(rb"^_+ .+ _+\s*$", payload):
                    group += 1
                    label = "header"
                elif re.match(rb"^\s*E\s+", payload):
                    label = "error"
                else:
                    label = "context"
                failures.append((start, end, label, group))
            if b"short test summary info" in line:
                summary = (start, end)
                in_summary = True
            elif in_summary:
                failure = re.search(rb"\b(?:FAILED|ERROR)\b", line)
                counts = re.search(
                    rb"\b\d+ (?:failed|passed|errors?|skipped|deselected|xfailed|xpassed|warnings?)\b",
                    line,
                )
                if counts or failure:
                    summary = (summary[0], end)
                else:
                    in_summary = False
                if counts and not failure:
                    in_summary = False
            if payload.startswith(b"##[group]Run "):
                step = (start, end)
                active.clear()
                recent.clear()
            for block, _ in active:
                block[3] = end
            active = deque((block, remaining - 1) for block, remaining in active if remaining > 1)
            if payload.startswith(b"##[error]"):
                errors.append(((start, end), step))
            elif not in_failures and not in_summary and _CAUSAL_FAILURE.search(payload):
                before = recent[max(0, len(recent) - 3)] if recent else start
                block = [start, end, before, end, step]
                blocks.append(block)
                active.append((block, 4))
            if re.search(rb"\b(?:FAILED|ERROR|Error|Exception|Traceback|fatal)\b", line):
                fallback = (recent[0] if recent else start, end)
                following = 8
            elif following:
                fallback = (fallback[0], end)
                following -= 1
            recent.append(start)
            tail.append((start, end))
        if failures:
            selected = _pytest_excerpt(clean, failures, summary, size, limit, blocks, errors)
        elif blocks or errors:
            spans = []
            _failure_spans(spans, blocks, errors, size, limit)
            for span in reversed(tail):
                _add_span(spans, span, size, limit)
            selected = _read_spans(clean, spans, size)
        else:
            start, end = summary or fallback or (0, size)
            clean.seek(start)
            spans = []
            if not _add_span(spans, (start, end), size, limit):
                while clean.tell() < end:
                    start = clean.tell()
                    line = clean.readline(_CHUNK_BYTES + 1)
                    if len(line) > _CHUNK_BYTES or not _add_span(spans, (start, clean.tell()), size, limit):
                        break
            selected = _read_spans(clean, spans, size)
        text = selected.decode("utf-8", errors="replace")
        if token:
            text = text.replace(token, "[REDACTED]")
        data = redact_text(text).encode("utf-8")
        if len(data) > limit:
            budget = limit - len(TRUNCATION_MARKER)
            data = data[:budget].decode("utf-8", errors="ignore").encode("utf-8")
            data += TRUNCATION_MARKER
        return data


def capture_job_log(
    repo: str, job_id: int, *, token: str, timeout: float,
    limit: int = LOG_EXCERPT_BYTES,
    inspect_response: Callable[[bytes, bytes], int] | None = None,
) -> tuple[bytes, str]:
    """Capture through gh's authenticated redirects without exposing raw stderr."""
    if timeout <= 0:
        return b"", "HTTP status unavailable (poller time budget exhausted)"
    if (
        not isinstance(repo, str)
        or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+", repo) is None
        or repo.split("/")[-1] in {".", ".."}
        or type(job_id) is not int or job_id <= 0
    ):
        return b"", "HTTP status unavailable (invalid repository or job ID)"
    if type(limit) is not int or limit < len(TRUNCATION_MARKER):
        return b"", "HTTP status unavailable (invalid excerpt limit)"
    limit = min(limit, LOG_EXCERPT_BYTES)
    env = os.environ.copy()
    if token:
        env["GH_TOKEN"] = token
    try:
        with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as diagnostic:
            headers = ["--include", "--hostname", "github.com"] if inspect_response else []
            result = subprocess.run(
                ["gh", "api", *headers, "--allow-escape-sequences", f"repos/{repo}/actions/jobs/{job_id}/logs"],
                stdout=output, stderr=diagnostic, timeout=timeout, env=env,
            )
            offset = 0
            if inspect_response:
                output.seek(0)
                diagnostic.seek(0)
                offset = inspect_response(output.read(_CHUNK_BYTES), diagnostic.read(_CHUNK_BYTES))
            if result.returncode:
                diagnostic.seek(0)
                stderr = diagnostic.read(_CHUNK_BYTES)
                if b"escape sequences" in stderr or b"--allow-escape-sequences" in stderr:
                    return b"", "HTTP status unavailable (gh escape-sequence refusal)"
                status = re.search(rb"HTTP\s+(\d{3})", stderr)
                if (
                    status and status[1] == b"401"
                    or b"gh auth login" in stderr.lower()
                    or b"gh_token" in stderr.lower()
                ):
                    label = f"HTTP {status[1].decode()}" if status else "HTTP status unavailable"
                    return b"", f"{label} (unauthenticated gh)"
                return b"", (
                    f"HTTP {status[1].decode()}" if status
                    else "HTTP status unavailable (gh failed)"
                )
            excerpt = _select_excerpt(output, limit, token, offset=offset)
        return (excerpt, "") if excerpt else (b"", "HTTP status unavailable (empty log response)")
    except subprocess.TimeoutExpired:
        return b"", "HTTP status unavailable (log fetch timed out)"
    except OSError:
        return b"", "HTTP status unavailable (log fetch or state write failed)"


def capture_full_job_log(
    repo: str, job_id: int, *, token: str, timeout: float,
) -> bytes | None:
    """Best-effort full evidence, bounded in time, download size and retained size.

    Use gh's authenticated redirect handling, as for excerpts. Never publish a
    partial/failed download. Scrub before head/tail selection so a boundary cannot
    expose a fragment of a credential.
    """
    from mimir.ci_job_logs import MAX_LOG_BYTES

    if (timeout <= 0 or type(job_id) is not int or job_id <= 0
            or not isinstance(repo, str)
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+", repo) is None
            or repo.split("/")[-1] in {".", ".."}):
        return None
    env = os.environ.copy()
    if token:
        env["GH_TOKEN"] = token
    process = None
    deadline = time.monotonic() + min(timeout, 30.0)
    try:
        with tempfile.TemporaryFile() as output, selectors.DefaultSelector() as selector:
            process = subprocess.Popen(
                ["gh", "api", "--allow-escape-sequences", f"repos/{repo}/actions/jobs/{job_id}/logs"],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env,
            )
            selector.register(process.stdout, selectors.EVENT_READ)
            total = 0
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    return None
                chunk = os.read(process.stdout.fileno(), _CHUNK_BYTES)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_FULL_DOWNLOAD_BYTES:
                    return None
                output.write(chunk)
            if process.wait(timeout=max(0.001, deadline - time.monotonic())) != 0 or not total:
                return None
            text = b"".join(_clean_chunks(output)).decode("utf-8")
            if token:
                text = text.replace(token, "[REDACTED]")
            data = redact_text(text).encode("utf-8")
            if len(data) <= MAX_LOG_BYTES:
                return data
            # Reserve enough for the explicit omitted-byte count, including
            # UTF-8 boundary adjustment. Never cut a secret before redaction.
            budget = (MAX_LOG_BYTES - 80) // 2
            head = data[:budget].decode("utf-8", errors="ignore").encode("utf-8")
            tail = data[-budget:].decode("utf-8", errors="ignore").encode("utf-8")
            return head + _omitted_bytes(len(data) - len(head) - len(tail)) + tail
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return None
    finally:
        if process is not None:
            if process.poll() is None:
                process.kill()
            process.wait()
            if process.stdout is not None:
                process.stdout.close()
