"""Streaming tail-reader for JSONL files.

Used by operational-log readers that need recent records without loading
the full file. They read newest-first up to a small bound, but the
underlying file can grow unbounded (events.jsonl is the firehose).
Loading the whole file into memory per turn is an O(file_size) memory
spike on every prompt assembly; this module reads from the tail in
chunks so memory use stays O(chunk_size) regardless of file length.

Usage::

    for rec in tail_jsonl_records(path):
        if too_old(rec):
            break
        consume(rec)
"""

from __future__ import annotations

import json
import logging
import os
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import BinaryIO, Callable, Generic, Iterator, Protocol, TypeVar

log = logging.getLogger(__name__)

# 8 KiB per chunk. Typical JSONL records are 100 B–4 KB, so each chunk
# yields multiple records; a small bound (≤ ~20 records) almost always
# resolves in one chunk read. Bigger chunks waste memory on small files;
# smaller chunks waste seeks.
_CHUNK_BYTES = 8192
_CHECK_BYTES = 256


@dataclass
class JsonlReadStatus:
    """Outcome populated by a JSONL tail read without changing its data shape."""

    error: OSError | None = None

    @property
    def degraded(self) -> bool:
        return self.error is not None


def tail_jsonl_records(
    path: Path,
    *,
    max_records: int | None = None,
    max_lines: int | None = None,
    read_status: JsonlReadStatus | None = None,
    line_filter: Callable[[str], bool] | None = None,
) -> Iterator[dict]:
    """Yield JSON-decoded records from ``path`` newest-first.

    Streams chunks from the end of the file rather than reading the
    whole file into memory. Skips lines that fail to JSON-decode (the
    firehose may have torn lines from a crash). Yields nothing when the
    file is missing or unreadable. When ``max_records`` is set, stops
    after yielding that many decoded records. ``max_lines`` bounds scanned
    lines, including malformed records. Callers that need to distinguish an
    unreadable file from an empty one can provide ``read_status``.
    ``line_filter`` can reject raw candidate lines before JSON decoding.
    """
    if max_records is not None and max_records <= 0:
        return
    if max_lines is not None and max_lines <= 0:
        return
    try:
        path.stat()
    except FileNotFoundError:
        return
    except OSError as exc:
        if read_status is not None:
            read_status.error = exc
        return
    yielded = 0
    scanned = 0
    try:
        for line in _tail_lines(path):
            scanned += 1
            if max_lines is not None and scanned > max_lines:
                break
            line = line.strip()
            if not line or (line_filter is not None and not line_filter(line)):
                continue
            try:
                yield json.loads(line)
                yielded += 1
                if max_records is not None and yielded >= max_records:
                    break
            except json.JSONDecodeError:
                continue
    except OSError as exc:
        if read_status is not None:
            read_status.error = exc
        return


def count_lines_chunked(path: Path, *, chunk_bytes: int = 65536) -> int:
    """Count newline-terminated lines in ``path`` without reading the
    whole file into memory.

    Streams the file in 64 KiB chunks and counts ``\\n`` bytes. Used
    by ``EventLogger`` and ``TurnLogger`` at startup to learn how many
    records the existing log holds (so the trim hysteresis knows when
    to fire) without a multi-hundred-MB memory spike on a hot log.

    A trailing line without a final newline is counted as one more
    record — that's the shape of a torn write that left the file
    without a final ``\\n``. ``wc -l`` would *miss* this one; we don't.

    **Behavior note (vs. previous splitlines+strip implementation).**
    The old code dropped blank lines (``if line.strip()``); this
    counter does not — every ``\\n`` is one record. On a clean
    firehose those produce identical counts, but a torn write that
    leaves a bare ``\\n`` in the middle, or an external process
    appending an empty line, will over-count by one here. The trim
    hysteresis absorbs over-counts (a one-line drift just makes the
    next trim fire a hair sooner — not load-bearing).

    Returns 0 for missing or unreadable files.
    """
    try:
        with path.open("rb") as f:
            count = 0
            had_data = False
            last_byte: bytes = b""
            while True:
                chunk = f.read(chunk_bytes)
                if not chunk:
                    break
                had_data = True
                count += chunk.count(b"\n")
                last_byte = chunk[-1:]
            # File ended with content but no trailing newline → that's
            # one more record (the pattern most JSONL appenders never
            # produce, but a torn write can leave one behind).
            if had_data and last_byte != b"\n":
                count += 1
            return count
    except OSError:
        return 0


def _tail_lines(path: Path) -> Iterator[str]:
    """Yield lines from ``path`` newest-first, reading in fixed-size
    chunks from the end. Lines that span chunk boundaries are stitched
    correctly via a leading-fragment buffer.

    OSError is propagated to the caller (``tail_jsonl_records`` swallows
    it); we don't paper over a deleted file mid-iteration here.
    """
    with path.open("rb") as f:
        f.seek(0, 2)  # SEEK_END
        for _, lines in _reverse_chunks(f, 0, f.tell()):
            for raw in lines:
                if raw:
                    yield raw.decode("utf-8", errors="replace")


def _read_range(stream: BinaryIO, offset: int, length: int) -> bytes:
    stream.seek(offset)
    data = stream.read(length)
    if len(data) != length:
        raise OSError("JSONL file shrank during read")
    return data


def _reverse_chunks(
    stream: BinaryIO, start: int, end: int,
) -> Iterator[tuple[int, Iterator[bytes]]]:
    """Yield each chunk's end offset and its whole lines, newest first.

    ``start`` must be a line boundary. A final newline leaves an empty
    first line at ``end``; otherwise the first line is unterminated.
    """
    pos = end
    leading_fragment = b""
    while pos > start:
        read_size = min(_CHUNK_BYTES, pos - start)
        pos -= read_size
        chunk = _read_range(stream, pos, read_size) + leading_fragment
        lines = chunk.split(b"\n")
        # Defer the leading fragment until its head arrives from an earlier chunk.
        if pos > start:
            leading_fragment = lines[0]
            lines = lines[1:]
        yield pos + len(chunk), reversed(lines)


class _TimedRecord(Protocol):
    @property
    def ts(self) -> datetime: ...


_Record = TypeVar("_Record", bound=_TimedRecord)


def _fingerprints(stream: BinaryIO, end: int) -> tuple[bytes, bytes]:
    size = min(_CHECK_BYTES, end)
    head = sha256(_read_range(stream, 0, size)).digest()
    tail = sha256(_read_range(stream, end - size, size)).digest() if end > size else head
    return head, tail


@dataclass(frozen=True, slots=True)
class _FileStamp:
    device: int
    inode: int
    end: int
    fingerprints: tuple[bytes, bytes]

    def matches(self, stream: BinaryIO, stat: os.stat_result) -> bool:
        # Mimir appends or replaces the file on trim. A manual edit in the
        # middle can go unnoticed until a trim or restart if it leaves the
        # file identity and both sampled blocks intact without shortening it.
        return (
            stat.st_dev == self.device
            and stat.st_ino == self.inode
            and stat.st_size >= self.end
            and _fingerprints(stream, self.end) == self.fingerprints
        )


class ProjectedJsonlTail(Generic[_Record]):
    """Reuse a bounded suffix of projections from one append-only JSONL log.

    The cold read walks backward to the first timestamp before the cutoff,
    just like the ordinary tail reader. A wider window continues from that
    boundary; if it exceeds cache capacity, the older records are streamed
    without retaining them. No raw lines are kept across requests.
    """

    def __init__(
        self, path: Path, project: Callable[[str], _Record | None], *, max_records: int,
    ) -> None:
        self._path = path
        self._project = project
        self._lock = Lock()
        self._stamp: _FileStamp | None = None
        self._start = 0  # earliest byte covered by _records, including skipped lines
        self._resume = 0  # next append starts here, or replays the final unterminated line
        self._max_records = max_records
        self._records: deque[tuple[int, _Record]] = deque(maxlen=max_records)

    def records_since(self, cutoff: datetime) -> list[_Record]:
        """Return projections oldest first, stopping at the first old record."""
        newest_first: list[_Record] = []
        with self._lock:
            try:
                # Validate and read on the very same descriptor. A trim can
                # replace the name at any time; a later request opens the
                # replacement. Bytes appended past this snapshot's EOF are
                # read by the next request.
                with self._path.open("rb", buffering=0) as stream:
                    stat = os.fstat(stream.fileno())
                    end = stat.st_size
                    stamp = self._stamp
                    update_stamp = True
                    if not self._max_records or stamp is None or not stamp.matches(stream, stat):
                        self._records.clear()
                        self._start = end
                        self._read_older(stream, cutoff, newest_first, at_eof=True)
                    else:
                        update_stamp = end > stamp.end
                        if update_stamp:
                            self._read_append(stream, end)
                        for _, record in self._records:
                            if record.ts < cutoff:
                                break
                            newest_first.append(record)
                        else:
                            self._read_older(stream, cutoff, newest_first)
                    if update_stamp:
                        self._stamp = _FileStamp(
                            stat.st_dev, stat.st_ino, end, _fingerprints(stream, end),
                        )
            except Exception as exc:
                # A failed refresh must not leave partial projections under
                # the previous stamp. Swallow I/O errors like the tail reader.
                self._stamp = None
                self._records.clear()
                if not isinstance(exc, OSError):
                    raise
        newest_first.reverse()
        return newest_first

    def _read_records(
        self, stream: BinaryIO, start: int, end: int, *, at_eof: bool,
    ) -> Iterator[tuple[int, _Record]]:
        if at_eof:
            self._resume = end
        for offset, lines in _reverse_chunks(stream, start, end):
            for raw in lines:
                offset -= len(raw)
                if at_eof:
                    self._resume = offset
                    at_eof = False
                if raw:
                    line = raw.decode("utf-8", errors="replace").strip()
                    if line and (record := self._project(line)) is not None:
                        yield offset, record
                offset -= 1  # newline before this line

    def _read_append(self, stream: BinaryIO, end: int) -> None:
        start = self._resume
        # An unterminated line may have been valid JSON already, or may
        # become valid now. Replay just that line on growth rather than
        # retaining raw (possibly large or sensitive) fragments in memory.
        if self._records and self._records[0][0] == start:
            self._records.popleft()
        appended: list[tuple[int, _Record]] = []
        for entry in self._read_records(stream, start, end, at_eof=True):
            appended.append(entry)
            if len(appended) == self._max_records:
                break
        filled_by_append = len(appended) == self._max_records
        evicts_older = len(self._records) + len(appended) > self._max_records
        self._records.extendleft(reversed(appended))
        if filled_by_append or evicts_older:
            self._start = self._records[-1][0]

    def _read_older(
        self, stream: BinaryIO, cutoff: datetime, newest_first: list[_Record], *, at_eof: bool = False,
    ) -> None:
        all_cached = True
        for offset, record in self._read_records(stream, 0, self._start, at_eof=at_eof):
            if len(self._records) < self._max_records:
                self._records.append((offset, record))
                self._start = offset
            else:
                all_cached = False
            if record.ts < cutoff:
                break
            newest_first.append(record)
        else:
            if all_cached:
                self._start = 0
