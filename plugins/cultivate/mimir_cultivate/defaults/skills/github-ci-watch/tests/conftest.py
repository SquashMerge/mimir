"""Test configuration for github-ci-watch."""
from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def age_environment(monkeypatch):
    monkeypatch.delenv("GITHUB_CI_MAX_AGE_DAYS", raising=False)
    monkeypatch.delenv("GITHUB_CI_MAX_AGE_DAYS_BY_REPO", raising=False)


@pytest.fixture(autouse=True)
def stable_run_details(monkeypatch):
    # Existing cursor/log tests own stable list fixtures. Live-detail races
    # exercise the real reader in test_ci_live_guards.py, outside this fixture.
    from github_ci_test_support import poller
    monkeypatch.setattr(poller, "_live_run", lambda repo, run: dict(run))
