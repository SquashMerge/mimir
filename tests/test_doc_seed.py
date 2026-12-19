"""Tests for docs seeding + upgrade refresh (mimir/doc_seed.py)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from mimir import doc_seed


def _make_source(tmp_path: Path) -> Path:
    root = tmp_path / "src"
    (root / "docs" / "internal").mkdir(parents=True)
    (root / "docs" / "configuration.md").write_text("config v1\n", encoding="utf-8")
    (root / "docs" / "web-ui-auth.md").write_text("auth v1\n", encoding="utf-8")
    (root / "docs" / "internal" / "FUTURE_WORK.md").write_text("internal\n", encoding="utf-8")
    (root / "README.md").write_text("## Quickstart\n\nreadme v1\n", encoding="utf-8")
    (root / ".env.example").write_text("env v1\n", encoding="utf-8")
    return root


@pytest.fixture
def source(tmp_path, monkeypatch):
    root = _make_source(tmp_path)
    monkeypatch.setattr(doc_seed, "source_root", lambda: root)
    return root


def _home(tmp_path) -> Path:
    h = tmp_path / "home"
    h.mkdir()
    return h


def test_seed_creates_operator_docs_and_excludes_internal(source, tmp_path):
    home = _home(tmp_path)
    out = doc_seed.seed_docs(home, version="1.0")
    assert out == {
        "docs/configuration.md": "created",
        "docs/web-ui-auth.md": "created",
        "docs/README.md": "created",
        "docs/.env.example": "created",
    }
    assert (home / "docs" / "configuration.md").read_text() == "config v1\n"
    assert (home / "docs" / "README.md").exists()
    # docs/internal/ is NOT seeded into the home
    assert not (home / "docs" / "internal").exists()


@pytest.mark.parametrize("upgrade", [False, True], ids=["fresh-install", "upgrade"])
def test_seeded_index_readme_link_resolves_inside_home(source, tmp_path, upgrade):
    home = _home(tmp_path)
    original = "[README](../README.md#quickstart)\n"
    (source / "docs/index.md").write_text(original, encoding="utf-8")
    index = home / "docs/index.md"

    if upgrade:
        doc_seed.seed_docs(home, version="1.0")
        index.write_text(original, encoding="utf-8")  # Layout from before the fix.
        assert doc_seed.refresh_docs(home, version="2.0")["docs/index.md"] == "updated"
        assert doc_seed.refresh_docs(home, version="3.0")["docs/index.md"] == "unchanged"
    else:
        assert doc_seed.seed_docs(home, version="2.0")["docs/index.md"] == "created"

    (link,) = re.findall(r"\[README\]\(([^)]+)\)", index.read_text(encoding="utf-8"))
    path, fragment = link.split("#")
    target = (index.parent / path).resolve()
    assert target.is_relative_to(home)
    assert target.read_bytes() == (source / "README.md").read_bytes()
    assert fragment == "quickstart"
    assert (source / "docs/index.md").read_text(encoding="utf-8") == original


def test_seed_leaves_present_files_alone(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (home / "docs" / "configuration.md").write_text("OPERATOR EDIT\n", encoding="utf-8")
    out = doc_seed.seed_docs(home, version="1.0")
    assert out["docs/configuration.md"] == "present"
    assert (home / "docs" / "configuration.md").read_text() == "OPERATOR EDIT\n"


def test_seed_does_not_reintroduce_deleted(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (home / "docs" / "web-ui-auth.md").unlink()
    out = doc_seed.seed_docs(home, version="1.0")
    assert out["docs/web-ui-auth.md"] == "skipped_deleted"
    assert not (home / "docs" / "web-ui-auth.md").exists()


def test_restore_forces_all_including_deleted(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (home / "docs" / "web-ui-auth.md").unlink()
    (home / "docs" / "configuration.md").write_text("OPERATOR EDIT\n", encoding="utf-8")
    out = doc_seed.seed_docs(home, version="1.0", restore=True)
    assert set(out.values()) == {"restored"}
    assert (home / "docs" / "web-ui-auth.md").read_text() == "auth v1\n"      # recreated
    assert (home / "docs" / "configuration.md").read_text() == "config v1\n"  # overwritten


def test_refresh_updates_present_on_version_change(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (source / "docs" / "configuration.md").write_text("config v2\n", encoding="utf-8")
    auth_doc = home / "docs" / "web-ui-auth.md"
    auth_doc.write_bytes(b"auth v1\r\n")
    out = doc_seed.refresh_docs(home, version="2.0")
    assert out["docs/configuration.md"] == "updated"
    assert out["docs/web-ui-auth.md"] == "unchanged"
    assert auth_doc.read_bytes() == b"auth v1\r\n"
    assert (home / "docs" / "configuration.md").read_text() == "config v2\n"


def test_refresh_skips_deleted_docs(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (home / "docs" / "web-ui-auth.md").unlink()
    out = doc_seed.refresh_docs(home, version="2.0")
    assert out["docs/web-ui-auth.md"] == "skipped_deleted"
    assert not (home / "docs" / "web-ui-auth.md").exists()


def test_refresh_seeds_doc_new_in_release(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (source / "docs" / "brand-new.md").write_text("new\n", encoding="utf-8")
    out = doc_seed.refresh_docs(home, version="2.0")
    assert out["docs/brand-new.md"] == "created"
    assert (home / "docs" / "brand-new.md").read_text() == "new\n"


def test_refresh_noop_when_version_unchanged(source, tmp_path):
    home = _home(tmp_path)
    doc_seed.seed_docs(home, version="1.0")
    (source / "docs" / "configuration.md").write_text("config v2\n", encoding="utf-8")
    assert doc_seed.refresh_docs(home, version="1.0") == {}
    # unchanged on disk because refresh no-opped
    assert (home / "docs" / "configuration.md").read_text() == "config v1\n"


def test_graceful_when_no_source(tmp_path, monkeypatch):
    monkeypatch.setattr(doc_seed, "source_root", lambda: None)
    home = _home(tmp_path)
    assert doc_seed.seed_docs(home, version="1.0") == {}
    assert doc_seed.refresh_docs(home, version="1.0") == {}


def test_seed_and_refresh_publish_changed_docs(source, tmp_path):
    home = _home(tmp_path)
    existing = home / "docs/configuration.md"
    existing.parent.mkdir()
    existing.write_bytes((source / "docs/configuration.md").read_bytes())

    statuses = doc_seed.seed_docs(home, version="1.0")
    assert statuses["docs/configuration.md"] == "present"

    assert doc_seed.refresh_docs(home, version="2.0")["docs/configuration.md"] == "unchanged"
    (source / "docs/configuration.md").write_text("config v3\n")
    (source / "docs/new.md").write_text("new doc\n")
    statuses = doc_seed.refresh_docs(home, version="3.0")
    assert statuses["docs/configuration.md"] == "updated"
    assert statuses["docs/new.md"] == "created"
    for rel in ("docs/configuration.md", "docs/new.md"):
        assert (home / rel).read_bytes() == (source / rel).read_bytes()
    assert not (home / ".mimir/file-integrity.json").exists()


def test_restore_replaces_preexisting_content(source, tmp_path):
    home = _home(tmp_path)
    existing = home / "docs/configuration.md"
    existing.parent.mkdir()
    existing.write_text("untrusted edit\n")
    assert doc_seed.seed_docs(home, restore=True)["docs/configuration.md"] == "restored"
    assert existing.read_bytes() == (source / "docs/configuration.md").read_bytes()
