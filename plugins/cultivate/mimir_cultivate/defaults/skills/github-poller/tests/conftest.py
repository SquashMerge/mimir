"""Make ``scripts/poller.py`` importable for tests."""
from __future__ import annotations

import pytest

from github_poller_test_support import poller


@pytest.fixture
def real_base_tip_read():
    """Opt base-resolution contract tests out of the selection-only stub."""


@pytest.fixture(autouse=True)
def _base_tip_for_legacy_selection_tests(monkeypatch, request):
    if "real_base_tip_read" not in request.fixturenames:
        monkeypatch.setattr(poller, "_base_branch_tip", lambda *args: "b" * 40)


@pytest.fixture
def real_merge_queue_read():
    """Opt queue contract tests out of the legacy selection-only stub."""


@pytest.fixture
def completed_review_ci(monkeypatch):
    """Provide a finished CI snapshot for tests of review routing and content."""
    monkeypatch.setattr(poller, "_head_ci_state", lambda *args: "completed")


@pytest.fixture(autouse=True)
def _trusted_pr_authors_by_default(monkeypatch: pytest.MonkeyPatch, request):
    """Keep legacy selection tests focused; trust-policy tests override this."""
    monkeypatch.setattr(
        poller, "_pr_author_is_trusted", lambda *args, **kwargs: True,
    )
    monkeypatch.setattr(
        poller, "_pr_author_trust", lambda *args, **kwargs: (True, None),
    )
    monkeypatch.setattr(
        poller, "_github_author_is_trusted", lambda *args, **kwargs: True,
    )
    # Legacy selection tests own REST fixtures; queue-read/skip coverage lives
    # in the provider's test_merge_queue_remediation.py.
    if "real_merge_queue_read" not in request.fixturenames:
        monkeypatch.setattr(
            poller.GitHubForgeClient, "is_pull_request_queued", lambda *args, **kwargs: False,
        )


@pytest.fixture(autouse=True)
def _no_leaked_tick_budget():
    """Clear the module-level tick budget around every test.

    ``_gh_api`` clamps its subprocess timeout from this handle, so a budget left
    installed by a test that raised would silently shorten timeouts in unrelated
    tests. Reset both before and after rather than trusting the test to clean up.
    """
    poller.set_active_tick_budget(None)
    yield
    poller.set_active_tick_budget(None)
