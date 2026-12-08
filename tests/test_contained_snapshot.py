from __future__ import annotations

import errno
import os
import shutil
import stat
import subprocess
from contextlib import contextmanager
from pathlib import Path

import pytest

from mimir.contained_snapshot import (
    SnapshotCredentialsRefused,
    SnapshotEmbeddedRepository,
    SnapshotSourceChanged,
    SnapshotUnsafeEntry,
    SnapshotUnavailable,
    SnapshotUnreadableEntry,
    create_git_snapshot,
    preflight_git_snapshot,
)


def git(root: Path, *args: str) -> bytes:
    return subprocess.run(
        ["git", "-C", str(root), *args],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ).stdout


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    root.mkdir()
    git(root, "init", "-q")
    git(root, "config", "user.email", "snapshot@example.invalid")
    git(root, "config", "user.name", "Snapshot Test")
    (root / ".gitignore").write_text("ignored-*\n")
    (root / "tracked.txt").write_text("original\n")
    git(root, "add", ".")
    git(root, "commit", "-qm", "seed")
    return root


def source_state(root: Path) -> dict[bytes, tuple[int, int, int, int, int]]:
    result = {}
    root_bytes = os.fsencode(root)
    for directory, names, files in os.walk(root_bytes):
        for name in [*names, *files]:
            path = os.path.join(directory, name)
            value = os.lstat(path)
            result[os.path.relpath(path, root_bytes)] = (
                value.st_uid,
                value.st_gid,
                stat.S_IMODE(value.st_mode),
                value.st_ino,
                value.st_mtime_ns,
            )
    return result


def add_entry(root: Path, inventory: str, name: str, content: bytes) -> None:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    if inventory == "tracked":
        git(root, "add", "-f", name)
        git(root, "commit", "-qm", f"add {name}")
    elif inventory == "ignored":
        assert name.startswith("ignored-")


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_copies_each_inventory_without_mutating_source(repository: Path, tmp_path: Path, inventory: str) -> None:
    name = "tracked.txt" if inventory == "tracked" else f"{'ignored-' if inventory == 'ignored' else ''}view.txt"
    content = f"{inventory} working view\n".encode()
    if inventory == "tracked":
        (repository / name).write_bytes(content)
    else:
        add_entry(repository, inventory, name, content)
    before = source_state(repository)
    destination = tmp_path / "snapshot"
    result = create_git_snapshot(repository, destination)
    assert (destination / name).read_bytes() == content
    assert getattr(result, f"{inventory}_count") >= 1
    assert source_state(repository) == before


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_env_example_name_exemption_still_scans_content(
    repository: Path, tmp_path: Path, inventory: str
) -> None:
    prefix = "ignored-" if inventory == "ignored" else ""
    basename = ".env.example"
    name = f"{prefix}folder/{basename}" if prefix else f"{inventory}/{basename}"
    if inventory == "ignored":
        (repository / ".gitignore").write_text("ignored-folder/\n")
        git(repository, "add", ".gitignore")
        git(repository, "commit", "-qm", "ignore folder")
    add_entry(repository, inventory, name, b"SETTING=benign\n")
    create_git_snapshot(repository, tmp_path / "benign")
    assert (tmp_path / "benign" / name).read_bytes() == b"SETTING=benign\n"
    (repository / name).write_bytes(b"SERVICE_TOKEN=do-not-copy\n")
    with pytest.raises(SnapshotCredentialsRefused, match="^Snapshot credentials refused$") as error:
        create_git_snapshot(repository, tmp_path / "refused")
    assert name not in str(error.value)
    assert not (tmp_path / "refused").exists()


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("credentials.json", b"ordinary bytes"),
        ("ordinary.txt", b"-----BEGIN PRIVATE KEY-----\nbytes"),
        ("ordinary.txt", b"client_secret: value\n"),
        ("ordinary.txt", b"arbitrary-canary"),
    ],
)
def test_credentials_refused_for_every_inventory_without_disclosure(
    repository: Path,
    tmp_path: Path,
    inventory: str,
    name: str,
    content: bytes,
) -> None:
    relative = f"ignored-{name}" if inventory == "ignored" else f"{inventory}-{name}"
    if name == "credentials.json":
        relative = f"ignored-folder/{name}" if inventory == "ignored" else f"folder/{name}"
        if inventory == "ignored":
            (repository / ".gitignore").write_text("ignored-*\nignored-folder/\n")
    add_entry(repository, inventory, relative, content)
    kwargs = {"known_sensitive": (b"arbitrary-canary",)}
    with pytest.raises(SnapshotCredentialsRefused) as error:
        create_git_snapshot(repository, tmp_path / "snapshot", **kwargs)
    rendered = str(error.value)
    assert relative not in rendered
    assert content.decode(errors="ignore") not in rendered
    assert str(repository) not in rendered
    assert error.value.relative_path_count == 1


def test_preserves_executable_and_safe_relative_symlink(repository: Path, tmp_path: Path) -> None:
    executable = repository / "run"
    executable.write_text("#!/bin/sh\n")
    executable.chmod(0o755)
    os.symlink("run", repository / "link")
    destination = tmp_path / "snapshot"
    create_git_snapshot(repository, destination)
    assert os.access(destination / "run", os.X_OK)
    assert os.readlink(destination / "link") == "run"


def test_overlays_tracked_deletion(repository: Path, tmp_path: Path) -> None:
    (repository / "tracked.txt").unlink()
    destination = tmp_path / "snapshot"
    create_git_snapshot(repository, destination)
    assert not (destination / "tracked.txt").exists()


def test_factory_control_plane_is_the_only_permitted_snapshot_exclusion(
    repository: Path, tmp_path: Path,
) -> None:
    factory = repository / ".factory" / "chainlink-1808" / "worktrees" / "slice"
    nested = repository / "vendor"
    factory.mkdir(parents=True)
    nested.mkdir()
    git(factory, "init", "-q")
    git(nested, "init", "-q")

    with pytest.raises(SnapshotEmbeddedRepository):
        preflight_git_snapshot(repository, excluded_prefixes=(b".factory",))
    with pytest.raises(ValueError, match="top-level"):
        preflight_git_snapshot(
            repository, excluded_prefixes=(b".factory/chainlink-1808",),
        )

    shutil.rmtree(nested)
    destination = tmp_path / "snapshot"
    create_git_snapshot(
        repository, destination, excluded_prefixes=(b".factory",),
    )
    assert not (destination / ".factory").exists()


@pytest.mark.parametrize("target", ["/usr/local/bin/python3", "../../outside"])
@pytest.mark.parametrize("inventory", ["tracked", "untracked"])
def test_refuses_unsafe_symlink(repository: Path, tmp_path: Path, target: str, inventory: str) -> None:
    (repository / ".gitignore").write_text(".venv/*\n!/.venv/bad-link\n")
    (repository / ".venv").mkdir()
    (repository / ".venv/bad-link").symlink_to(target)
    if inventory == "tracked":
        git(repository, "add", ".venv/bad-link")
        git(repository, "commit", "-qm", "track unsafe symlink")
        (repository / ".gitignore").write_text(".venv/\n")
    with pytest.raises(SnapshotUnsafeEntry, match="^Snapshot contains an unsafe entry$"):
        create_git_snapshot(repository, tmp_path / "snapshot")


def test_snapshot_omits_ignored_venv_without_changing_source(repository: Path, tmp_path: Path) -> None:
    (repository / ".gitignore").write_text(".venv/\nignored-*\n")
    bin_dir = repository / ".venv/bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.symlink_to("/usr/local/bin/python3")
    (bin_dir / "python3").symlink_to("python")
    (bin_dir / "activate").write_text("# activation script\n")
    (bin_dir / "cacert.pem").write_text("public CA bundle fixture\n")
    (repository / "ignored-keep").write_text("local input\n")
    before = source_state(repository)

    destination = tmp_path / "snapshot"
    result = create_git_snapshot(repository, destination)

    assert not (destination / ".venv").exists()
    assert (destination / "ignored-keep").read_text() == "local input\n"
    assert result.ignored_count == 1
    assert source_state(repository) == before
    assert os.readlink(python) == "/usr/local/bin/python3"


@pytest.mark.parametrize("target", ["/no-such-interpreter", "../outside"])
def test_snapshot_omits_ignored_unsafe_symlink_outside_output_dirs(
    repository: Path, tmp_path: Path, target: str,
) -> None:
    link = repository / "ignored-link"
    link.symlink_to(target)
    destination = tmp_path / "snapshot"

    result = create_git_snapshot(repository, destination)

    assert not os.path.lexists(destination / link.name)
    assert result.ignored_count == 0
    assert os.readlink(link) == target


def test_snapshot_omits_nested_build_output_and_preserves_source(
    repository: Path, tmp_path: Path,
) -> None:
    (repository / ".gitignore").write_text("**/build/*\n!**/build/source.txt\n")
    output = repository / "package/build"
    output.mkdir(parents=True)
    (output / "source.txt").write_text("source\n")
    (output / "artifact.txt").write_text("generated\n")
    os.mkfifo(output / "pipe")
    destination = tmp_path / "snapshot"

    result = create_git_snapshot(repository, destination)

    copied = destination / "package/build"
    assert [path.name for path in copied.iterdir()] == ["source.txt"]
    assert (copied / "source.txt").read_text() == "source\n"
    assert (output / "pipe").is_fifo()
    assert result.ignored_count == 0


def test_snapshot_ignored_venv_does_not_bypass_credentials_scan(repository: Path, tmp_path: Path) -> None:
    (repository / ".gitignore").write_text(".venv/\nignored-*\n")
    venv = repository / ".venv"
    venv.mkdir()
    (venv / "python").symlink_to("/usr/local/bin/python3")
    (repository / "ignored-config").write_text("SERVICE_TOKEN=do-not-copy\n")

    with pytest.raises(SnapshotCredentialsRefused):
        create_git_snapshot(repository, tmp_path / "snapshot")


@pytest.mark.parametrize("baseline", ["link", "directory"])
def test_snapshot_omitted_paths_remove_only_exact_baseline_files(
    repository: Path, tmp_path: Path, baseline: str,
) -> None:
    link = repository / "ignored-link"
    if baseline == "link":
        link.symlink_to("tracked.txt")
    else:
        link.mkdir()
        (link / "source.txt").write_text("committed source\n")
    git(repository, "add", "-f", link.name)
    git(repository, "commit", "-qm", "track baseline")
    git(repository, "rm", "-qr", "--cached", link.name)
    if baseline == "link":
        link.unlink()
    else:
        shutil.rmtree(link)
    link.symlink_to("/no-such-interpreter")
    destination = tmp_path / "snapshot"

    result = create_git_snapshot(repository, destination)

    if baseline == "link":
        assert not os.path.lexists(destination / link.name)
    else:
        assert (destination / link.name / "source.txt").read_text() == "committed source\n"
    assert result.ignored_count == 0


def test_snapshot_detects_changes_to_omitted_symlinks(repository, tmp_path, monkeypatch):
    import mimir.contained_snapshot as snapshot

    link = repository / "ignored-link"
    link.symlink_to("/no-such-interpreter")
    original = snapshot._overlay_entry

    def change_link(source, destination, entry):
        if entry.relative_path == b"tracked.txt":
            link.unlink()
            link.symlink_to("/another-interpreter")
        return original(source, destination, entry)

    monkeypatch.setattr(snapshot, "_overlay_entry", change_link)
    destination = tmp_path / "snapshot"
    with pytest.raises(SnapshotSourceChanged):
        create_git_snapshot(repository, destination)
    assert not destination.exists()


@pytest.mark.parametrize("inventory", ["untracked", "ignored"])
def test_refuses_special_files(repository: Path, tmp_path: Path, inventory: str) -> None:
    if not hasattr(os, "mkfifo"):
        pytest.skip("FIFO unavailable")
    name = "ignored-pipe" if inventory == "ignored" else "pipe"
    os.mkfifo(repository / name)
    with pytest.raises(SnapshotUnsafeEntry):
        create_git_snapshot(repository, tmp_path / "snapshot")


@pytest.mark.parametrize("tracked", [False, True])
def test_snapshot_refuses_nonignored_special_files_under_venv(repository, tmp_path, tracked):
    (repository / ".gitignore").write_text(".venv/*\n!/.venv/pipe\n")
    path = repository / ".venv/pipe"
    path.parent.mkdir()
    if tracked:
        path.write_text("tracked source\n")
        git(repository, "add", ".venv/pipe")
        git(repository, "commit", "-qm", "track venv entry")
        path.unlink()
        (repository / ".gitignore").write_text(".venv/\n")
    os.mkfifo(path)

    with pytest.raises(SnapshotUnsafeEntry):
        create_git_snapshot(repository, tmp_path / "snapshot")


def test_refuses_source_change_between_preflight_and_copy(
    repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.contained_snapshot as snapshot

    original = snapshot._overlay_entry
    changed = False

    def mutate_then_overlay(source: bytes, destination: bytes, entry: object) -> None:
        nonlocal changed
        if not changed and getattr(entry, "relative_path") == b"tracked.txt":
            changed = True
            (repository / "tracked.txt").write_text("raced\n")
        original(source, destination, entry)

    monkeypatch.setattr(snapshot, "_overlay_entry", mutate_then_overlay)
    with pytest.raises(SnapshotSourceChanged, match="^Snapshot source changed$"):
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert not (tmp_path / "snapshot").exists()


@pytest.mark.parametrize("error_number", [errno.EACCES, errno.EPERM])
@pytest.mark.parametrize("operation", ["open", "lstat", "read", "readlink", "walk", "copy_open", "copy_read"])
def test_snapshot_permission_failures_are_distinct_and_path_free(
    repository, tmp_path, monkeypatch, error_number, operation,
):
    import mimir.contained_snapshot as snapshot

    (repository / "link").symlink_to("tracked.txt")
    tracked = (repository / "tracked.txt").stat()
    copying = False
    original_overlay = snapshot._overlay_entry

    def overlay(*args):
        nonlocal copying
        copying = True
        return original_overlay(*args)

    monkeypatch.setattr(snapshot, "_overlay_entry", overlay)
    function = {"walk": "scandir", "copy_open": "open", "copy_read": "read"}.get(operation, operation)
    original = getattr(os, function)

    def denied(value, *args, **kwargs):
        if function == "read":
            observed = os.fstat(value)
            path = (
                str(repository / "tracked.txt")
                if (observed.st_dev, observed.st_ino) == (tracked.st_dev, tracked.st_ino) else ""
            )
        else:
            path = os.fsdecode(value) if not isinstance(value, int) else ""
        selected = (
            path == str(repository) if operation == "walk"
            else path == str(repository / ("link" if operation == "readlink" else "tracked.txt"))
        )
        if selected and (not operation.startswith("copy_") or copying):
            raise OSError(error_number, "denied", "/private/source-canary")
        return original(value, *args, **kwargs)

    monkeypatch.setattr(snapshot.os, function, denied)
    destination = tmp_path / "snapshot"
    with pytest.raises(SnapshotUnreadableEntry) as error:
        create_git_snapshot(repository, destination)
    assert error.value.reason_code == "snapshot_unreadable_entry"
    assert not isinstance(error.value, SnapshotSourceChanged)
    assert str(error.value) == "Snapshot source contains an unreadable entry"
    assert not destination.exists()


@pytest.mark.parametrize("anchor", ["target", "node_modules", "dist"])
def test_snapshot_ignored_build_outputs_are_neither_walked_nor_scanned(
    repository, tmp_path, monkeypatch, anchor,
):
    import mimir.contained_snapshot as snapshot

    (repository / ".gitignore").write_text(f"/{anchor}/\n")
    output = repository / anchor
    output.mkdir()
    (output / "credentials.json").write_text("SERVICE_TOKEN=build-artifact\n")
    os.mkfifo(output / "pipe")
    (output / "outside").symlink_to("/private/never-read")
    original = os.scandir

    def no_build_walk(path):
        assert os.fsdecode(path) != str(output), "build artifacts must not be traversed"
        return original(path)

    monkeypatch.setattr(snapshot.os, "scandir", no_build_walk)
    destination = tmp_path / "snapshot"
    result = create_git_snapshot(repository, destination, build_output_dirs=(os.fsencode(anchor),))
    assert not (destination / anchor).exists()
    assert result.ignored_count == 0
    assert (destination / "tracked.txt").read_text() == "original\n"


@pytest.mark.parametrize("source_kind", [
    "tracked", "staged", "head_deleted", "untracked", "plain_directory", "file", "ignored_file", "ignored_symlink",
])
def test_snapshot_build_output_names_never_hide_source(repository, tmp_path, source_kind):
    anchor = repository / "target"
    if source_kind in {"file", "ignored_file"}:
        anchor.write_text("source\n")
        relative = "target"
    elif source_kind == "ignored_symlink":
        anchor.symlink_to("tracked.txt")
        relative = "target"
    else:
        anchor.mkdir()
        relative = "target/source.txt"
        (repository / relative).write_text("source\n")
    if source_kind in {"tracked", "staged", "head_deleted"}:
        git(repository, "add", relative)
        if source_kind != "staged":
            git(repository, "commit", "-qm", "tracked source")
        if source_kind == "head_deleted":
            git(repository, "rm", "-q", "--cached", relative)
        if source_kind in {"tracked", "head_deleted"}:
            (repository / relative).write_text("working source\n")
    if source_kind not in {"plain_directory", "file"}:
        (repository / ".gitignore").write_text("/target/\n")
        if source_kind == "untracked":
            (repository / ".gitignore").write_text("/target/*\n!/target/source.txt\n")
        elif source_kind in {"ignored_file", "ignored_symlink"}:
            (repository / ".gitignore").write_text("/target\n")
    destination = tmp_path / "snapshot"
    create_git_snapshot(repository, destination, build_output_dirs=(b"target",))
    expected = "working source\n" if source_kind in {"tracked", "head_deleted"} else "source\n"
    if source_kind == "ignored_symlink":
        assert (destination / relative).is_symlink()
        expected = "original\n"
    assert (destination / relative).read_text() == expected


@pytest.mark.parametrize("source_kind", ["tracked", "untracked"])
def test_snapshot_build_output_source_still_gets_credential_scanned(repository, tmp_path, source_kind):
    output = repository / "target"
    output.mkdir()
    (output / "credentials.json").write_text("credential-shaped source\n")
    if source_kind == "tracked":
        git(repository, "add", "target/credentials.json")
        (repository / ".gitignore").write_text("/target/\n")
    with pytest.raises(SnapshotCredentialsRefused):
        create_git_snapshot(repository, tmp_path / "snapshot", build_output_dirs=(b"target",))


def test_snapshot_nonignored_anchor_with_ignored_children_is_not_excluded(repository, tmp_path):
    (repository / ".gitignore").write_text("/target/cache/\n")
    cache = repository / "target/cache"
    cache.mkdir(parents=True)
    (cache / "credentials.json").write_text("credential-shaped source\n")
    with pytest.raises(SnapshotCredentialsRefused):
        create_git_snapshot(repository, tmp_path / "snapshot", build_output_dirs=(b"target",))


@pytest.mark.parametrize(("query", "failure"), [
    ("check-ignore", "error"), ("check-ignore", "partial_error"),
    ("ls-tree", "error"), ("ls-tree", "partial_error"), ("ls-tree", "unterminated"),
    ("ls-tree", "no_match_error"),
])
def test_snapshot_build_output_queries_fail_closed(repository, tmp_path, query, failure):
    import mimir.contained_snapshot as snapshot

    (repository / ".gitignore").write_text("/target/\n")
    (repository / "target").mkdir()
    (repository / "target/x").write_text("build output\n")
    def runner(argv):
        if query in argv:
            return subprocess.CompletedProcess(
                argv, {"error": 2, "partial_error": 1, "unterminated": 0, "no_match_error": 1}[failure],
                b"" if failure in {"error", "no_match_error"} else b"target/",
            )
        return snapshot._subprocess_git_runner(argv)

    with pytest.raises(SnapshotUnavailable):
        create_git_snapshot(
            repository, tmp_path / "snapshot", build_output_dirs=(b"target",),
            source_git_runner=runner,
        )


def test_snapshot_new_source_under_build_anchor_is_detected(repository, tmp_path, monkeypatch):
    import mimir.contained_snapshot as snapshot

    (repository / ".git" / "info" / "exclude").write_text("/target/\n")
    (repository / "target").mkdir()
    (repository / "target/x").write_text("artifact\n")
    original = snapshot._overlay_entry

    def add_source(*args):
        (repository / ".git" / "info" / "exclude").write_text("/target/*\n!/target/source.txt\n")
        (repository / "target/source.txt").write_text("new source\n")
        return original(*args)

    monkeypatch.setattr(snapshot, "_overlay_entry", add_source)
    with pytest.raises(SnapshotSourceChanged):
        create_git_snapshot(repository, tmp_path / "snapshot", build_output_dirs=(b"target",))
    assert not (tmp_path / "snapshot").exists()


def test_bundle_snapshot_binds_head_and_cleans_artifact(
    repository: Path, tmp_path: Path,
) -> None:
    artifact = tmp_path / "handoff.bundle"

    @contextmanager
    def bundle_provider(source: Path):
        git(source, "bundle", "create", str(artifact), "--all")
        try:
            yield artifact
        finally:
            artifact.unlink(missing_ok=True)

    destination = tmp_path / "snapshot"
    expected = git(repository, "rev-parse", "HEAD").strip()
    create_git_snapshot(repository, destination, bundle_provider=bundle_provider)

    assert git(destination, "rev-parse", "HEAD").strip() == expected
    assert not artifact.exists()


def test_bundle_snapshot_refuses_wrong_head_and_cleans_artifact(
    repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = tmp_path / "handoff.bundle"
    clone_calls = 0
    subprocess_run = subprocess.run

    def capture_clone(argv, *args, **kwargs):
        nonlocal clone_calls
        if b"clone" in argv:
            clone_calls += 1
        return subprocess_run(argv, *args, **kwargs)

    git(repository, "bundle", "create", str(artifact), "--all")
    git(repository, "commit", "--allow-empty", "-qm", "advance head")

    @contextmanager
    def stale_bundle(_source: Path):
        try:
            yield artifact
        finally:
            artifact.unlink(missing_ok=True)

    monkeypatch.setattr("mimir.contained_snapshot.subprocess.run", capture_clone)
    with pytest.raises(SnapshotSourceChanged, match="^Snapshot source changed$"):
        create_git_snapshot(repository, tmp_path / "snapshot", bundle_provider=stale_bundle)
    assert clone_calls == 0
    assert not artifact.exists()
    assert not (tmp_path / "snapshot").exists()


def test_inventory_commands_are_nul_delimited(repository: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import mimir.contained_snapshot as snapshot

    calls: list[tuple[bytes, ...]] = []
    original = snapshot._run_git

    def capture(source: bytes, args: tuple[bytes, ...]) -> bytes:
        calls.append(args)
        return original(source, args)

    monkeypatch.setattr(snapshot, "_run_git", capture)
    preflight_git_snapshot(repository)
    assert len(calls) == 3
    assert all(b"-z" in call for call in calls)


def test_refuses_destination_beneath_source(repository: Path) -> None:
    with pytest.raises(SnapshotUnsafeEntry):
        create_git_snapshot(repository, repository / "new-snapshot")
    assert not (repository / "new-snapshot").exists()


_SENSITIVE_NAMES = (
    ".env",
    ".netrc",
    ".npmrc",
    ".pypirc",
    ".git-credentials",
    "credentials",
    "credentials.json",
    "auth.json",
    "service-account.json",
    "service-account-prod.json",
    "id_rsa",
    "id_dsa",
    "id_ecdsa",
    "id_ed25519",
    ".env.local",
    ".env.production",
    ".env.example.backup",
    ".ENV.EXAMPLE",
    "certificate.pem",
    "private.key",
    "archive.p12",
    "archive.pfx",
)


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
@pytest.mark.parametrize("sensitive_name", _SENSITIVE_NAMES)
def test_every_sensitive_name_category_is_refused(
    repository: Path,
    tmp_path: Path,
    inventory: str,
    sensitive_name: str,
) -> None:
    directory = "ignored-folder" if inventory == "ignored" else f"{inventory}-folder"
    relative = f"{directory}/{sensitive_name}"
    add_entry(repository, inventory, relative, b"otherwise benign\n")
    with pytest.raises(SnapshotCredentialsRefused) as error:
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert error.value.relative_path_count == 1
    assert str(error.value) == "Snapshot credentials refused"
    assert relative not in str(error.value)
    assert str(repository) not in str(error.value)
    assert not (tmp_path / "snapshot").exists()


_SECRET_KEYS = (
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "API_KEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "CLIENT_SECRET",
    "REFRESH_TOKEN",
)


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
@pytest.mark.parametrize("secret_key", _SECRET_KEYS)
@pytest.mark.parametrize("separator", ["=", ":"])
def test_every_secret_line_category_is_refused(
    repository: Path,
    tmp_path: Path,
    inventory: str,
    secret_key: str,
    separator: str,
) -> None:
    relative = f"ignored-content-{secret_key}-{ord(separator)}" if inventory == "ignored" else f"content-{inventory}-{secret_key}-{ord(separator)}"
    add_entry(repository, inventory, relative, f"prefix_{secret_key.lower()} {separator} canary\n".encode())
    with pytest.raises(SnapshotCredentialsRefused, match="^Snapshot credentials refused$"):
        create_git_snapshot(repository, tmp_path / "snapshot")


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_known_sensitive_and_private_key_categories_are_refused(
    repository: Path, tmp_path: Path, inventory: str
) -> None:
    first = f"ignored-known-{inventory}" if inventory == "ignored" else f"known-{inventory}"
    add_entry(repository, inventory, first, b"prefix arbitrary projected document suffix")
    with pytest.raises(SnapshotCredentialsRefused):
        create_git_snapshot(
            repository,
            tmp_path / "known-sensitive",
            known_sensitive=(b"arbitrary projected document", b""),
        )
    (repository / first).unlink()
    if inventory == "tracked":
        git(repository, "add", first)
        git(repository, "commit", "-qm", "remove known material")
    second = f"ignored-pem-{inventory}" if inventory == "ignored" else f"pem-{inventory}"
    add_entry(repository, inventory, second, b"-----BEGIN OPENSSH PRIVATE KEY-----\ndata")
    with pytest.raises(SnapshotCredentialsRefused):
        create_git_snapshot(repository, tmp_path / "private-key")


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_unreadable_source_is_fixed_and_non_disclosing(
    repository: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    inventory: str,
) -> None:
    import mimir.contained_snapshot as snapshot

    relative = "tracked.txt" if inventory == "tracked" else ("ignored-unreadable" if inventory == "ignored" else "untracked-unreadable")
    if inventory != "tracked":
        add_entry(repository, inventory, relative, b"benign unreadable content")
    original = snapshot.os.open
    refused_path = os.fsencode(repository / relative)

    def refuse(path: bytes, flags: int, *args: object) -> int:
        if path == refused_path:
            raise PermissionError("revealing unreadable source path")
        return original(path, flags, *args)

    monkeypatch.setattr(snapshot.os, "open", refuse)
    with pytest.raises(SnapshotSourceChanged) as error:
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert str(error.value) == "Snapshot source changed"
    assert str(repository) not in str(error.value)
    assert relative not in str(error.value)


def test_credential_commit_between_preflight_and_clone_is_refused_and_removed(
    repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.contained_snapshot as snapshot

    original = snapshot.subprocess.run
    committed = False

    def commit_before_clone(argv: list[bytes], *args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        nonlocal committed
        if b"clone" in argv and b"--no-hardlinks" in argv and not committed:
            committed = True
            (repository / ".env").write_text("benign-looking-content\n")
            git(repository, "add", ".env")
            git(repository, "commit", "-qm", "credential race")
        return original(argv, *args, **kwargs)

    monkeypatch.setattr(snapshot.subprocess, "run", commit_before_clone)
    with pytest.raises(SnapshotCredentialsRefused, match="^Snapshot credentials refused$") as error:
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert error.value.relative_path_count == 1
    assert ".env" not in str(error.value)
    assert not (tmp_path / "snapshot").exists()


def test_untracked_inventory_addition_during_overlay_is_refused_and_removed(
    repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.contained_snapshot as snapshot

    original = snapshot._overlay_entry
    added = False

    def add_then_overlay(source: bytes, destination: bytes, entry: object) -> None:
        nonlocal added
        if not added:
            added = True
            (repository / "late-file").write_text("late benign content\n")
        original(source, destination, entry)

    monkeypatch.setattr(snapshot, "_overlay_entry", add_then_overlay)
    with pytest.raises(SnapshotSourceChanged, match="^Snapshot source changed$"):
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert not (tmp_path / "snapshot").exists()


def test_head_change_without_inventory_change_is_refused_and_removed(
    repository: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import mimir.contained_snapshot as snapshot

    original = snapshot._overlay_entry
    committed = False

    def commit_then_overlay(source: bytes, destination: bytes, entry: object) -> None:
        nonlocal committed
        if not committed:
            committed = True
            git(repository, "commit", "--allow-empty", "-qm", "head race")
        original(source, destination, entry)

    monkeypatch.setattr(snapshot, "_overlay_entry", commit_then_overlay)
    with pytest.raises(SnapshotSourceChanged, match="^Snapshot source changed$"):
        create_git_snapshot(repository, tmp_path / "snapshot")
    assert not (tmp_path / "snapshot").exists()


def test_unavailable_and_unsafe_errors_are_fixed_and_non_disclosing(tmp_path: Path) -> None:
    source = tmp_path / "not-a-repository"
    source.mkdir()
    with pytest.raises(Exception) as unavailable:
        create_git_snapshot(source, tmp_path / "snapshot")
    assert type(unavailable.value).__name__ == "SnapshotUnavailable"
    assert str(unavailable.value) == "Snapshot unavailable"
    assert str(source) not in str(unavailable.value)

    git(source, "init", "-q")
    git(source, "config", "user.email", "snapshot@example.invalid")
    git(source, "config", "user.name", "Snapshot Test")
    (source / "seed").write_text("seed")
    git(source, "add", "seed")
    git(source, "commit", "-qm", "seed")
    os.symlink("../../revealing-target", source / "bad")
    with pytest.raises(SnapshotUnsafeEntry) as unsafe:
        create_git_snapshot(source, tmp_path / "unsafe-snapshot")
    assert str(unsafe.value) == "Snapshot contains an unsafe entry"
    assert "revealing-target" not in str(unsafe.value)
    assert str(source) not in str(unsafe.value)


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_executable_and_safe_symlink_are_preserved_for_every_inventory(
    repository: Path, tmp_path: Path, inventory: str
) -> None:
    executable_name = "ignored-executable" if inventory == "ignored" else f"{inventory}-executable"
    link_name = "ignored-safe-link" if inventory == "ignored" else f"{inventory}-safe-link"
    executable = repository / executable_name
    executable.write_text("#!/bin/sh\nexit 0\n")
    executable.chmod(0o755)
    os.symlink(executable_name, repository / link_name)
    if inventory == "tracked":
        git(repository, "add", executable_name, link_name)
        git(repository, "commit", "-qm", "add executable and link")
    destination = tmp_path / "snapshot"
    create_git_snapshot(repository, destination)
    assert os.access(destination / executable_name, os.X_OK)
    assert os.readlink(destination / link_name) == executable_name


def test_secret_key_with_empty_value_is_benign(repository: Path, tmp_path: Path) -> None:
    (repository / "empty-value").write_bytes(b"SERVICE_TOKEN=   \n")
    create_git_snapshot(repository, tmp_path / "snapshot")
    assert (tmp_path / "snapshot" / "empty-value").read_bytes() == b"SERVICE_TOKEN=   \n"


@pytest.mark.parametrize("inventory", ["tracked", "untracked", "ignored"])
def test_env_example_parent_component_is_not_exempt(
    repository: Path, tmp_path: Path, inventory: str
) -> None:
    base = "ignored-folder" if inventory == "ignored" else f"{inventory}-folder"
    relative = f"{base}/.env.example/benign.txt"
    add_entry(repository, inventory, relative, b"benign content")
    with pytest.raises(SnapshotCredentialsRefused, match="^Snapshot credentials refused$"):
        create_git_snapshot(repository, tmp_path / "snapshot")


def _embed_repository(parent: Path, name: str) -> Path:
    """Create a nested Git repo — what a worktree or vendored checkout looks like."""
    nested = parent / name
    nested.mkdir()
    git(nested, "init", "-q")
    git(nested, "config", "user.email", "nested@example.invalid")
    git(nested, "config", "user.name", "Nested")
    (nested / "inner.txt").write_text("inner\n")
    git(nested, "add", ".")
    git(nested, "commit", "-qm", "inner")
    return nested


@pytest.mark.parametrize("name", ["worktree-checkout", "ignored-nested"])
def test_embedded_repository_is_refused_as_its_own_condition(
    repository: Path, tmp_path: Path, name: str
) -> None:
    """A nested repo must not read as a malformed path.

    ``git ls-files --others`` will not descend into a nested repository and
    reports it as one entry with a trailing slash. That slash splits to an empty
    component, so before this was distinguished the refusal was identical to the
    one raised for ``..`` and absolute paths — which sends the reader looking for
    an attack instead of for a worktree.
    """
    _embed_repository(repository, name)

    with pytest.raises(SnapshotEmbeddedRepository) as embedded:
        preflight_git_snapshot(repository)

    assert str(embedded.value) == "Snapshot source contains an embedded Git repository"
    assert embedded.value.reason_code == "embedded_repository"


def test_embedded_repository_still_caught_by_existing_handlers(
    repository: Path,
) -> None:
    """Subclassing keeps every current ``except SnapshotUnsafeEntry`` working."""
    _embed_repository(repository, "nested")

    assert issubclass(SnapshotEmbeddedRepository, SnapshotUnsafeEntry)
    with pytest.raises(SnapshotUnsafeEntry):
        preflight_git_snapshot(repository)


def test_embedded_repository_refusal_does_not_echo_the_path(
    repository: Path, tmp_path: Path
) -> None:
    """Entry names are content a contributor chooses, so they stay out of the message.

    Mirrors the guarantee already asserted for unsafe symlinks: a refusal an
    operator or the agent reads must not carry attacker-selectable bytes.
    """
    _embed_repository(repository, "revealing-nested-name")

    with pytest.raises(SnapshotEmbeddedRepository) as embedded:
        create_git_snapshot(repository, tmp_path / "snapshot")

    assert "revealing-nested-name" not in str(embedded.value)
    assert str(repository) not in str(embedded.value)


@pytest.mark.parametrize("target", ["/etc/passwd", "../../outside"])
def test_genuinely_unsafe_paths_keep_the_generic_refusal(
    repository: Path, tmp_path: Path, target: str
) -> None:
    """The narrowing must not reclassify real unsafe entries."""
    os.symlink(target, repository / "bad-link")

    with pytest.raises(SnapshotUnsafeEntry) as unsafe:
        create_git_snapshot(repository, tmp_path / "snapshot")

    assert not isinstance(unsafe.value, SnapshotEmbeddedRepository)
    assert str(unsafe.value) == "Snapshot contains an unsafe entry"
