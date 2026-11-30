from __future__ import annotations

import errno
import os
import stat

import pytest

from mimir._rmtree import rmtree_missing_ok
from tests.rmtree_fixtures import readonly_tree  # noqa: F401


def test_default_still_refuses_readonly_tree(tmp_path, readonly_tree):
    home = readonly_tree(tmp_path / "home")
    with pytest.raises(PermissionError):
        rmtree_missing_ok(home)
    assert (home / "nested" / "fixture").exists()
    assert stat.S_IMODE(home.stat().st_mode) == 0o555


@pytest.mark.parametrize("relative", [False, True])
def test_opt_in_removes_readonly_tree(tmp_path, readonly_tree, relative):
    home = readonly_tree(tmp_path / "home")
    parent = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        rmtree_missing_ok(b"home" if relative else home,
                          dir_fd=parent if relative else None, make_writable=True)
    finally:
        os.close(parent)
    assert not home.exists()


@pytest.mark.parametrize("make_writable", [False, True])
def test_missing_tree_is_ok(tmp_path, make_writable):
    rmtree_missing_ok(tmp_path / "missing" / "home", make_writable=make_writable)


def test_symlink_in_readonly_parent_is_unlinked_not_repaired(tmp_path, readonly_tree):
    outside = readonly_tree(tmp_path / "outside")
    home = readonly_tree(tmp_path / "home")
    nested = home / "nested"
    nested.chmod(0o755)
    (nested / "fixture").unlink()
    (nested / "link").symlink_to(outside, target_is_directory=True)
    nested.chmod(0o555)
    rmtree_missing_ok(home, make_writable=True)
    assert not home.exists()
    assert stat.S_IMODE(outside.stat().st_mode) == 0o555
    assert stat.S_IMODE((outside / "nested" / "fixture").stat().st_mode) == 0o444


def test_permission_repair_never_changes_root_parent(tmp_path, readonly_tree):
    parent = readonly_tree(tmp_path / "parent")
    parent.chmod(0o755)
    home = parent / "home"
    home.mkdir()
    parent.chmod(0o555)
    fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(PermissionError):
            rmtree_missing_ok("home", dir_fd=fd, make_writable=True)
        assert stat.S_IMODE(parent.stat().st_mode) == 0o555
    finally:
        os.close(fd)
        parent.chmod(0o755)


def test_foreign_uid_permission_repair_fails_closed(tmp_path, readonly_tree, monkeypatch):
    home = readonly_tree(tmp_path / "home")
    uid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: uid + 1)
    with pytest.raises(PermissionError, match="foreign-owned"):
        rmtree_missing_ok(home, make_writable=True)
    assert stat.S_IMODE((home / "nested").stat().st_mode) == 0o555


@pytest.mark.parametrize("where", ["root", "ancestor"])
def test_symlink_root_or_ancestor_is_refused(tmp_path, readonly_tree, where):
    outside = readonly_tree(tmp_path / "outside")
    link = tmp_path / "link"
    link.symlink_to(outside, target_is_directory=True)
    path = link if where == "root" else link / "nested"
    with pytest.raises(OSError):
        rmtree_missing_ok(path, make_writable=True)
    assert link.is_symlink()
    assert (outside / "nested" / "fixture").exists()
    assert stat.S_IMODE(outside.stat().st_mode) == 0o555


def test_directory_replacement_is_refused(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    original = os.open
    replaced = False

    def replace_before_open(path, flags, *args, **kwargs):
        nonlocal replaced
        if path == "home" and not replaced:
            replaced = True
            home.rename(tmp_path / "old-home")
            home.mkdir()
            (home / "sentinel").write_text("replacement")
        return original(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", replace_before_open)
    with pytest.raises(OSError, match="directory changed"):
        rmtree_missing_ok(home, make_writable=True)
    assert (home / "sentinel").read_text() == "replacement"


def test_directory_symlink_swap_is_refused(tmp_path, monkeypatch):
    home = tmp_path / "home"
    nested = home / "nested"
    nested.mkdir(parents=True)
    (nested / "sentinel").write_text("do not remove")
    escaped = tmp_path / "escaped"
    original = os.open
    replaced = False

    def swap_before_open(path, flags, *args, **kwargs):
        nonlocal replaced
        if path == "nested" and not replaced:
            replaced = True
            nested.rename(escaped)
            nested.symlink_to(escaped, target_is_directory=True)
        return original(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", swap_before_open)
    with pytest.raises(OSError):
        rmtree_missing_ok(home, make_writable=True)
    assert (escaped / "sentinel").read_text() == "do not remove"


def test_no_fd_safe_removal_fails_closed(tmp_path, monkeypatch):
    import shutil

    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(shutil.rmtree, "avoids_symlink_attacks", False)
    with pytest.raises(NotImplementedError, match="fd-safe"):
        rmtree_missing_ok(home, make_writable=True)
    assert home.exists()


@pytest.mark.parametrize("fallback", [False, True])
def test_chmod_does_not_follow_symlink_swap(tmp_path, readonly_tree, monkeypatch, fallback):
    outside = readonly_tree(tmp_path / "outside")
    home = readonly_tree(tmp_path / "home")
    original = os.chmod

    def swap_before_chmod(path, mode, *, dir_fd=None, follow_symlinks=True):
        if dir_fd is not None:
            # Swap just before chmod, including on a platform that requires the
            # descriptor-based fallback instead of native no-follow chmod.
            (home / "nested" / "fixture").rename(home / "nested" / "saved")
            (home / "nested" / "fixture").symlink_to(outside)
            if fallback:
                raise NotImplementedError
        return original(path, mode, dir_fd=dir_fd, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(os, "chmod", swap_before_chmod)
    with pytest.raises((OSError, ValueError)):
        rmtree_missing_ok(home, make_writable=True)
    assert stat.S_IMODE(outside.stat().st_mode) == 0o555


def test_chmod_fallback_repairs_owned_entry(tmp_path, readonly_tree, monkeypatch):
    home = readonly_tree(tmp_path / "home")
    original = os.chmod

    def no_native_chmod(path, mode, *, dir_fd=None, follow_symlinks=True):
        if dir_fd is not None:
            raise NotImplementedError
        return original(path, mode, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(os, "chmod", no_native_chmod)
    rmtree_missing_ok(home, make_writable=True)
    assert not home.exists()


def test_directory_permission_repair_restores_search(tmp_path, readonly_tree):
    home = readonly_tree(tmp_path / "home")
    (home / "nested").chmod(0o444)
    rmtree_missing_ok(home, make_writable=True)
    assert not home.exists()


@pytest.mark.parametrize("suffix", ["home/..", "home/.", "home/", "home/../home"])
def test_special_path_is_refused_before_removal(tmp_path, suffix):
    home = tmp_path / "home"
    home.mkdir()
    (home / "sentinel").write_text("keep")
    with pytest.raises(ValueError, match="directory entry"):
        rmtree_missing_ok(str(tmp_path) + "/" + suffix, make_writable=True)
    assert (home / "sentinel").read_text() == "keep"


def test_entry_removed_concurrently_is_ok(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    (home / "file").write_text("gone")
    original = os.unlink

    def disappear(path, *, dir_fd=None):
        original(path, dir_fd=dir_fd)
        raise FileNotFoundError(path)

    monkeypatch.setattr(os, "unlink", disappear)
    rmtree_missing_ok(home, make_writable=True)
    assert not home.exists()


def test_busy_after_permission_repair_still_raises(tmp_path, readonly_tree, monkeypatch):
    home = readonly_tree(tmp_path / "home")
    original = os.rmdir
    calls = []

    def busy(path, *, dir_fd=None):
        if path == "nested":
            calls.append(path)
            if len(calls) == 1:
                raise PermissionError(errno.EACCES, "first attempt", path)
            raise OSError(errno.EBUSY, "still busy", path)
        return original(path, dir_fd=dir_fd)

    monkeypatch.setattr(os, "rmdir", busy)
    with pytest.raises(OSError) as caught:
        rmtree_missing_ok(home, make_writable=True)
    assert caught.value.errno == errno.EBUSY
    assert len(calls) == 2
    assert home.exists()


def test_nonpermission_error_does_not_repair(tmp_path, readonly_tree, monkeypatch):
    home = readonly_tree(tmp_path / "home")

    def busy(path, *, dir_fd=None):
        raise OSError(errno.EBUSY, "busy", path)

    monkeypatch.setattr(os, "unlink", busy)
    with pytest.raises(OSError) as caught:
        rmtree_missing_ok(home, make_writable=True)
    assert caught.value.errno == errno.EBUSY
    assert stat.S_IMODE((home / "nested").stat().st_mode) == 0o555
    assert stat.S_IMODE((home / "nested" / "fixture").stat().st_mode) == 0o444
