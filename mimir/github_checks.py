"""Ask GitHub again, briefly, while a check of one pull request gets no answer.

All reads go through ``pollers._github_api_attestation`` or the forge client's ``_request``.
"""

from __future__ import annotations

import functools
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

_WAITS = (1.0, 3.0)
_LIMIT_SECONDS = 10.0  # No try starts once silence has cost a check this long.
_QUICK_SECONDS = 1.0  # Where nothing may wait, only a quicker failure is tried again.
_clock, _sleep = time.monotonic, time.sleep


@dataclass
class _Check:
    marks: dict[tuple[str, int], str]
    key: tuple[str, int]
    wait: bool = False
    spent: list[float] = field(default_factory=list)  # Shared with the checks inside this one.
    asked: list[bool] = field(default_factory=list)  # Shared with those inside that keep the same marks.
    failure: tuple[str, float] | None = None
    asking: bool = False


_check: ContextVar[_Check | None] = ContextVar("github_check", default=None)


@contextmanager
def github_check(auth_context: Any, repository: Any, number: Any, *, wait: bool | None = None) -> Iterator[Any]:
    """Repeat unanswered reads about one pull request, and mark it if one stays unanswered.

    The mark describes the last check that asked GitHub something: its first read clears an older one.

    Only a caller off the event loop that holds no lease lock may ``wait``. Others get one more
    try, at once. A check inside another one shares its time limit and its ``wait``.
    """
    if type(number) is not int:
        yield None
        return
    marks = getattr(getattr(auth_context, "ifc_state", None), "pr_trust_unanswered", None)
    key, outer = (str(repository).casefold(), number), _check.get()
    if outer is None or outer.key != key:
        outer = _Check({}, key)
    check = _Check({} if marks is None else marks, key, outer.wait if wait is None else wait, outer.spent,
                   outer.asked if outer.marks is marks else [])
    token = _check.set(check)
    try:
        yield check
    finally:
        _check.reset(token)


def github_trust_unanswered(auth_context: Any, repository: Any, number: Any) -> str | None:
    """Why GitHub left the last check of this pull request unanswered, if it did."""
    marks = getattr(getattr(auth_context, "ifc_state", None), "pr_trust_unanswered", None) or {}
    return marks.get((str(repository).casefold(), number)) if type(number) is int else None


def note_unanswered(cause: int | str, headers: Any = None) -> None:
    """Note a failed read, unless its HTTP status is an answer. A 403 is not: it can be a rate limit."""
    check = _check.get()
    if check is not None and cause not in {401, 404, 406, 409, 410, 422}:
        header = (headers or {}).get  # An exhausted quota lasts too long to wait for.
        asked = header("Retry-After") or ("inf" if header("X-RateLimit-Remaining") == "0" else "0")
        check.failure = (f"http_{cause}" if isinstance(cause, int) else cause,
                         float(asked if asked.isdecimal() else "inf"))


def asks_again(read: Callable[..., Any]) -> Callable[..., Any]:
    """Repeat a read inside a check while it notes that GitHub did not answer.

    Of nested reads, the outermost is repeated, so that a lock it takes is free during the pause.
    """
    @functools.wraps(read)
    def reading(*args: Any, **kwargs: Any) -> Any:
        check = _check.get()
        if check is None or check.asking:
            return read(*args, **kwargs)
        if not check.asked:
            check.asked.append(True)
            check.marks.pop(check.key, None)
        for pause in (*(_WAITS if check.wait else (0.0,)), float("inf")):
            check.failure, check.asking, began, result, error = None, True, _clock(), None, None
            try:
                result = read(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 — raised again below
                error = exc
            finally:
                check.asking = False
            if check.failure is None:
                break
            (cause, asked), took = check.failure, _clock() - began
            check.spent.append(took + max(pause, asked))
            if sum(check.spent) >= _LIMIT_SECONDS or not check.wait and took + asked >= _QUICK_SECONDS:
                check.marks[check.key] = cause
                break
            if check.wait:
                _sleep(max(pause, asked))
        if error is not None:
            raise error
        return result
    return reading
