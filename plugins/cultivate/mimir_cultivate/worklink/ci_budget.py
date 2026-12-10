"""Host-shared GitHub request budget for Worklink's detached CI controllers."""

from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
from pathlib import Path
import time

from mimir._atomic import atomic_write_json


_BUDGET_FILE = "state/worklink/ci-forge-budget.json"


def _load(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


class CIPollBudget:
    def __init__(self, home: Path, requests_per_hour: int):
        self.home = home
        self.path = home / _BUDGET_FILE
        # Allow a small burst for a snapshot. Leave room for that burst in the
        # hourly allowance now and when the bucket is completely full later.
        self.capacity = min(30, max(1, requests_per_hour // 10))
        self.per_second = (requests_per_hour - self.capacity or 1) / 3600

    @contextmanager
    def _update(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = _load(self.path)
            before = state.copy()
            yield state
            if state != before:
                atomic_write_json(self.path, state)

    def reserve(self, *, refund: bool = False) -> tuple[float, float]:
        """Debit one HTTP request, or return (budget delay, rate-limit retry epoch)."""
        with self._update() as state:
            retry_at = state.get("retry_at", 0)
            if not refund and retry_at > time.time():
                return 0, retry_at
            now = time.monotonic()
            updated = state.get("updated", now)
            elapsed = max(0, now - updated)
            tokens = min(self.capacity, state.get("tokens", self.capacity) + elapsed * self.per_second)
            if refund:
                tokens = min(self.capacity, tokens + 1)
            elif tokens < 1:
                if now < updated:
                    state.update(tokens=tokens, updated=now)  # Rebase after a reboot.
                return (1 - tokens) / self.per_second, 0
            else:
                tokens -= 1
            state.update(tokens=tokens, updated=now)
            return 0, 0

    def defer(self, retry_at: float) -> None:
        with self._update() as state:
            state["retry_at"] = max(retry_at, state.get("retry_at", 0))

    def interval(self, minimum: float) -> float:
        from .run_state import list_run_states, process_is_alive

        active = sum(
            run.phase in {"ci_wait", "ci_slot_wait"} and process_is_alive(run)
            for run in list_run_states(self.home)
        )
        # A routine snapshot makes two PR reads, plus reviews, checks and statuses.
        # Per-request admission also covers larger snapshots and simultaneous wakes.
        return max(minimum, 5 * max(1, active) / self.per_second)


def ci_rate_limit_until(home: Path) -> float:
    try:
        value = _load(home / _BUDGET_FILE).get("retry_at", 0)
        return value if type(value) in (int, float) else 0
    except (OSError, ValueError, TypeError, AttributeError):
        return 0  # Status is advisory; the request path still requires the budget.
