"""Repository-wide pytest collection policy, and one wait no suite may make."""

from __future__ import annotations

import sys

import pytest
from _pytest.mark.structures import NOTSET


@pytest.fixture(autouse=True)
def _no_wait_between_github_tries():
    """Repeat an unanswered trust lookup at once; tests of the waits use a fake clock."""
    forge = sys.modules.get("mimir_cultivate.forge")
    with pytest.MonkeyPatch.context() as patch:
        if forge is not None:
            patch.setattr(forge, "_retry_sleep", lambda _seconds: None)
        yield


def pytest_itemcollected(item: pytest.Item) -> None:
    """Reject parametrizations that would otherwise become vacuous skips."""
    callspec = getattr(item, "callspec", None)
    if callspec is None or item.get_closest_marker("allow_empty_parametrize"):
        return

    empty_argnames = [
        argname for argname, value in callspec.params.items() if value is NOTSET
    ]
    if empty_argnames:
        test_id = item.nodeid
        if test_id.startswith("::"):
            test_id = f"{item.path.name}{test_id}"
        raise pytest.UsageError(
            f"empty parameter set for {test_id}; "
            f"parametrize argnames: {', '.join(empty_argnames)}"
        )
