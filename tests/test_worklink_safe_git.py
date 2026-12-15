from __future__ import annotations

import base64
from collections.abc import Iterator
from dataclasses import dataclass, replace
import os
from pathlib import Path
import shutil
import subprocess

import pytest

pytest.importorskip("mimir_cultivate", reason="Worklink Git publication belongs to Cultivate")

import mimir._rmtree as rmtree_module
import mimir_cultivate.worklink.safe_git as safe_git_module
from mimir_cultivate.worklink.safe_git import (
    ControllerGitPublication,
    ExistingPRPushCode,
    ExistingPRPushRefusal,
    GitHubRepositoryAccess,
    GitHubRepositoryIdentity,
    SafeGitError,
    VerifiedGitHubPushCredential,
    VerifiedPRPushTarget,
)


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        check=check,
        text=True,
    )


def _repository(tmp_path: Path) -> tuple[Path, Path, str]:
    remote = tmp_path / "remote.git"
    _git(tmp_path, "init", "--bare", "-q", str(remote))
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "Trusted User")
    _git(repo, "config", "user.email", "trusted@example.test")
    _git(repo, "remote", "add", "origin", str(remote))
    (repo / "tracked.txt").write_text("initial\n")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "-qm", "initial")
    branch = _git(repo, "branch", "--show-current").stdout.strip()
    return repo, remote, branch


def _capture(repo: Path, branch: str, tmp_path: Path) -> tuple[ControllerGitPublication, int]:
    checkout_fd = os.open(repo, os.O_RDONLY | os.O_DIRECTORY)
    try:
        publication = ControllerGitPublication.capture(
            checkout_fd,
            trusted_repo=repo,
            branch=branch,
            metadata_root=tmp_path / "metadata",
        )
    except BaseException:
        os.close(checkout_fd)
        raise
    return publication, checkout_fd


def _close(publication: ControllerGitPublication, checkout_fd: int) -> None:
    publication.close()
    os.close(checkout_fd)


def test_new_test_repository_disables_auto_maintenance(tmp_path: Path) -> None:
    repo = tmp_path / "repository"
    _git(tmp_path, "init", "-q", str(repo))

    assert _git(repo, "config", "--get", "maintenance.auto").stdout.strip() == "false"


def test_publication_close_tolerates_entry_removed_mid_walk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    race = publication.metadata_path / "race"
    race.mkdir()
    first = race / "first"
    second = race / "maintenance.lock"
    first.write_text("first\n")
    second.write_text("lock\n")
    real_unlink = os.unlink
    raced = False

    def unlink(path: str | bytes, *, dir_fd: int | None = None) -> None:
        nonlocal raced
        name = os.fsdecode(path)
        if not raced and name in {first.name, second.name}:
            raced = True
            other = second if name == first.name else first
            real_unlink(other)
        real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(safe_git_module.os, "unlink", unlink)
    try:
        publication.close()
    finally:
        os.close(checkout_fd)

    assert raced
    assert not publication.metadata_path.exists()


def test_publication_close_does_not_swallow_other_rmtree_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    real_rmtree = rmtree_module.shutil.rmtree
    failure = PermissionError("permission denied")

    def rmtree(_path: object, *, onerror: object) -> None:
        onerror(os.unlink, str(publication.metadata_path), (PermissionError, failure, None))

    monkeypatch.setattr(rmtree_module.shutil, "rmtree", rmtree)
    try:
        with pytest.raises(PermissionError, match="permission denied"):
            publication.close()
    finally:
        monkeypatch.undo()
        real_rmtree(publication.metadata_path)
        os.close(checkout_fd)

    assert not publication._closed


def test_publication_uses_private_index_refs_and_objects(tmp_path: Path) -> None:
    repo, remote, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    checkout_config = (repo / ".git" / "config").read_bytes()
    (repo / "tracked.txt").write_text("worker change\n")
    try:
        publication.run("add", "tracked.txt", check=True)
        publication.run("commit", "-m", "controller commit", check=True)
        private_head = publication.run("rev-parse", "HEAD", check=True).stdout.strip()
        checkout_head = _git(repo, "rev-parse", "HEAD").stdout.strip()
        publication.push(check=True)
    finally:
        metadata_path = publication.metadata_path
        _close(publication, checkout_fd)

    assert private_head != checkout_head
    assert _git(remote, "rev-parse", f"refs/heads/{branch}").stdout.strip() == private_head
    assert (repo / ".git" / "config").read_bytes() == checkout_config
    assert _git(repo, "status", "--short").stdout == " M tracked.txt\n"
    assert not metadata_path.exists()


@pytest.mark.parametrize("legacy", [True, False], ids=["legacy", "tokened"])
@pytest.mark.parametrize("fault", ["none", "renumbered", "missing_token", "changed_token", "null_token", "owner", "mode"])
def test_publication_reattach_metadata_formats(tmp_path, monkeypatch, legacy, fault):
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    capture = publication.recovery_state()
    metadata = publication.metadata_path
    token_path = metadata / "identity-token"
    publication.preserve_metadata = True
    publication.close()
    os.close(checkout_fd)
    if legacy:
        capture.pop("metadata_token")
        token_path.unlink()  # Actual pre-upgrade metadata has no token file.
    if fault == "renumbered":
        old_identity = (metadata.stat().st_dev, metadata.stat().st_ino)
        retained = metadata.with_name(metadata.name + "-old")
        metadata.rename(retained)
        shutil.copytree(retained, metadata)
        assert (metadata.stat().st_dev, metadata.stat().st_ino) != old_identity
    elif fault == "missing_token":
        token_path.unlink(missing_ok=True)
    elif fault == "changed_token":
        token_path.write_text("changed")
    elif fault == "null_token":
        capture["metadata_token"] = None  # Present but invalid is never legacy.
    elif fault == "mode":
        metadata.chmod(0o750)
    elif fault == "owner":
        from types import SimpleNamespace
        original_fstat = os.fstat
        identity = metadata.stat()

        def wrong_owner(fd):
            value = original_fstat(fd)
            if (value.st_dev, value.st_ino) == (identity.st_dev, identity.st_ino):
                return SimpleNamespace(st_dev=value.st_dev, st_ino=value.st_ino,
                                       st_mode=value.st_mode, st_uid=value.st_uid + 1)
            return value

        monkeypatch.setattr(safe_git_module.os, "fstat", wrong_owner)
    refuses = fault in {"owner", "mode", "null_token"} or (
        legacy and fault == "renumbered"
    ) or (not legacy and fault in {"missing_token", "changed_token"})
    fd = os.open(repo, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if refuses:
            with pytest.raises((SafeGitError, OSError)):
                ControllerGitPublication.reattach(
                    fd, capture, branch=branch, metadata_root=tmp_path / "metadata",
                )
        else:
            with ControllerGitPublication.reattach(
                fd, capture, branch=branch, metadata_root=tmp_path / "metadata",
            ) as restored:
                assert restored.run("rev-parse", "HEAD", check=True).stdout.strip() == capture["initial_head"]
                recaptured = restored.recovery_state()
                if legacy:
                    assert "metadata_token" not in recaptured
                    if fault != "changed_token":
                        assert not token_path.exists()  # No implicit migration.
                else:
                    assert recaptured["metadata_token"] == capture["metadata_token"]
            # Re-checkpointing a legacy publication must remain legacy on the
            # next restart rather than emitting a present-but-invalid token.
            with ControllerGitPublication.reattach(
                fd, recaptured, branch=branch, metadata_root=tmp_path / "metadata",
            ):
                pass
    finally:
        os.close(fd)


def _reattach_refusal(tmp_path, monkeypatch, fault):
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    capture = publication.recovery_state()
    metadata = publication.metadata_path
    publication.preserve_metadata = True
    publication.close()
    os.close(checkout_fd)
    if fault == "path":
        other = tmp_path / "outside" / metadata.name
        shutil.copytree(metadata, other)
        capture["metadata_path"] = str(other)
    elif fault == "branch":
        capture["branch"] = "another-attempt"
    elif fault == "metadata_token":
        capture["metadata_token"] = (
            ("0" if capture["metadata_token"][0] != "0" else "1")
            + capture["metadata_token"][1:]
        )
    elif fault.endswith("_identity"):
        capture[fault]["inode"] += 1
    elif fault == "mode":
        metadata.chmod(0o755)
    elif fault == "owner":
        from types import SimpleNamespace
        fstat = os.fstat
        inode = metadata.stat().st_ino

        def changed_owner(fd):
            value = fstat(fd)
            if value.st_ino == inode:
                return SimpleNamespace(st_dev=value.st_dev, st_ino=value.st_ino,
                                       st_mode=value.st_mode, st_uid=value.st_uid + 1)
            return value

        monkeypatch.setattr(safe_git_module.os, "fstat", changed_owner)
    elif fault == "corrupt":
        # Syntactically valid, but no commit object: index parsing alone cannot
        # prove that the retained publication still names a usable commit.
        (metadata / "git/HEAD").write_text("f" * 40 + "\n")
    elif fault == "missing_index":
        (metadata / "index").unlink()
    elif fault == "corrupt_index":
        (metadata / "index").write_bytes(b"corrupt index")
    fd = os.open(repo, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises((OSError, SafeGitError, subprocess.CalledProcessError)):
            restored = ControllerGitPublication.reattach(
                fd, capture, branch=branch, metadata_root=tmp_path / "metadata",
            )
            restored.close()
    finally:
        os.close(fd)


@pytest.mark.parametrize("fault", [
    "path", "branch", "checkout_identity", "git_identity", "object_identity",
    "metadata_token", "mode", "owner", "corrupt", "missing_index", "corrupt_index",
])
def test_publication_reattach_refuses_changed_capture(tmp_path, monkeypatch, fault):
    _reattach_refusal(tmp_path, monkeypatch, fault)


@pytest.mark.parametrize("fault,old,new", [
    ("path",
     'metadata_path.parent != metadata_root or not metadata_path.name.startswith("publication-")',
     "False"),
    ("branch", 'capture["branch"] != branch or capture["branch_ref"] != _validated_branch_ref(branch)',
     "False"),
    *[(f"{name}_identity",
       'GitDirectoryIdentity.from_fd(fd) != GitDirectoryIdentity(**capture[f"{name}_identity"])',
       "False") for name in ("checkout", "git", "object")],
    *[(fault, '_validate_metadata_token(metadata_fd, capture.get("metadata_token"))', "pass")
      for fault in ("metadata_token", "mode", "owner")],
    ("corrupt", 'publication.run("rev-parse", "--verify", "HEAD^{commit}", check=True)', "pass"),
    ("missing_index", 'os.stat("index", dir_fd=metadata_fd, follow_symlinks=False)', "pass"),
    ("corrupt_index", 'publication.run("ls-files", "--stage", check=True)', "pass"),
])
def test_publication_reattach_guard_mutants(tmp_path, monkeypatch, fault, old, new):
    import inspect
    import textwrap
    from types import FunctionType
    original = ControllerGitPublication.reattach.__func__
    source = textwrap.dedent(inspect.getsource(original)).replace("@classmethod\n", "", 1)
    assert old in source
    namespace = dict(vars(safe_git_module))
    exec(compile(source.replace(old, new, 1), "<publication-reattach-mutant>", "exec"), namespace)
    compiled = namespace["reattach"]
    mutant = FunctionType(compiled.__code__, vars(safe_git_module))
    monkeypatch.setattr(ControllerGitPublication, "reattach", classmethod(mutant))
    with pytest.raises(pytest.fail.Exception):
        _reattach_refusal(tmp_path, monkeypatch, fault)


def test_publication_ignores_hostile_checkout_config_and_hooks(tmp_path: Path) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    canary = tmp_path / "hook-ran"
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    hook = hooks / "pre-commit"
    hook.write_text(f"#!/bin/sh\ntouch {canary}\nexit 9\n")
    hook.chmod(0o755)
    hostile_include = tmp_path / "hostile-config"
    hostile_include.write_text("[alias]\nattack = !false\n")
    _git(repo, "config", "core.hooksPath", str(hooks))
    _git(repo, "config", "include.path", str(hostile_include))
    (repo / "tracked.txt").write_text("worker change\n")
    try:
        publication.run("add", "tracked.txt", check=True)
        publication.run("commit", "-m", "safe commit", check=True)
    finally:
        _close(publication, checkout_fd)

    assert not canary.exists()
    config = (repo / ".git" / "config").read_text()
    assert "hooksPath" in config
    assert "[include]" in config


def test_publication_uses_only_captured_ordered_helpers(tmp_path: Path) -> None:
    repo, _, branch = _repository(tmp_path)
    first = "!f() { echo username=trusted; }; f"
    second = "!f() { echo password=trusted-secret; }; f"
    hostile = "!f() { echo username=hostile; echo password=hostile; }; f"
    _git(repo, "config", "--add", "credential.helper", first)
    _git(repo, "config", "--add", "credential.helper", second)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    _git(repo, "config", "--unset-all", "credential.helper")
    _git(repo, "config", "credential.helper", hostile)
    try:
        result = publication.run(
            "credential",
            "fill",
            input="protocol=https\nhost=example.test\n\n",
            check=True,
        )
    finally:
        _close(publication, checkout_fd)

    assert publication.credential_settings[-2:] == (
        ("credential.helper", first),
        ("credential.helper", second),
    )
    assert "username=trusted" in result.stdout
    assert "password=trusted-secret" in result.stdout
    assert "hostile" not in result.stdout


def test_publication_uses_a_url_scoped_credential_helper(tmp_path: Path) -> None:
    """A helper written under ``credential.<url>.helper`` must reach the push.

    ``gh auth setup-git`` writes exactly this shape, so reading only the unscoped
    ``credential.helper`` captured nothing on a normally configured host and every
    publication pushed unauthenticated.
    """
    repo, _, branch = _repository(tmp_path)
    helper = "!f() { echo username=scoped; echo password=scoped-secret; }; f"
    _git(repo, "config", "--add", "credential.https://example.test.helper", helper)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    try:
        result = publication.run(
            "credential",
            "fill",
            input="protocol=https\nhost=example.test\n\n",
            check=True,
        )
    finally:
        _close(publication, checkout_fd)

    assert ("credential.https://example.test.helper", helper) in publication.credential_settings
    assert "username=scoped" in result.stdout
    assert "password=scoped-secret" in result.stdout


def test_publication_keeps_a_scoped_helper_off_other_hosts(tmp_path: Path) -> None:
    """Scoping is preserved, so one host's helper is never offered to another."""
    repo, _, branch = _repository(tmp_path)
    helper = "!f() { echo username=elsewhere; echo password=elsewhere-secret; }; f"
    _git(repo, "config", "--add", "credential.https://elsewhere.test.helper", helper)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    try:
        # No helper claims example.test, so the fill cannot complete — that failure is
        # the point. check=False because refusing to supply another host's credential
        # is the correct outcome, not an error in the test.
        result = publication.run(
            "credential",
            "fill",
            input="protocol=https\nhost=example.test\n\n",
            check=False,
        )
    finally:
        _close(publication, checkout_fd)

    assert ("credential.https://elsewhere.test.helper", helper) in publication.credential_settings
    assert "elsewhere-secret" not in result.stdout
    assert result.returncode != 0
    # The failure must name the real cause, not a bogus askpass exec.
    assert "cannot exec" not in result.stderr


def test_publication_askpass_never_names_an_unexecutable_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Git execs the askpass value, so it must not name a non-executable file.

    Pointing it at /dev/null made a missing credential surface as
    "cannot exec '/dev/null': Permission denied", which named the wrong cause.
    """
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    captured: dict[str, object] = {}

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured["environment"] = kwargs["env"]
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setenv("GIT_ASKPASS", "/tmp/worker-askpass")
    monkeypatch.setenv("SSH_ASKPASS", "/tmp/worker-ssh-askpass")
    monkeypatch.setattr(safe_git_module.subprocess, "run", run)
    try:
        publication.run("status", check=True)
    finally:
        monkeypatch.undo()
        _close(publication, checkout_fd)

    environment = captured["environment"]
    # The worker's value must not survive, and what replaces it must not be a path
    # Git would try to exec.
    assert environment["GIT_ASKPASS"] == ""
    assert environment["SSH_ASKPASS"] == ""
    assert environment["GIT_TERMINAL_PROMPT"] == "0"


def test_push_uses_captured_literal_url_and_exact_branch_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, remote, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    _git(repo, "remote", "set-url", "origin", str(tmp_path / "hostile.git"))
    captured: list[list[str]] = []
    real_run = safe_git_module.subprocess.run

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(safe_git_module.subprocess, "run", run)
    try:
        publication.push(check=True)
    finally:
        monkeypatch.setattr(safe_git_module.subprocess, "run", real_run)
        _close(publication, checkout_fd)

    command = captured[-1]
    assert command[-3:] == ["push", str(remote), f"HEAD:refs/heads/{branch}"]
    assert "origin" not in command
    assert not any(value == "credential.helper=" for value in command)


def test_publication_fails_closed_when_git_directory_is_replaced(tmp_path: Path) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    (repo / ".git").rename(repo / ".git-original")
    (repo / ".git").mkdir()
    try:
        with pytest.raises(SafeGitError, match="replaced"):
            publication.run("status", "--short")
    finally:
        _close(publication, checkout_fd)


def test_publication_fails_closed_when_object_database_is_replaced(tmp_path: Path) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    (repo / ".git" / "objects").rename(repo / ".git" / "objects-original")
    (repo / ".git" / "objects").mkdir()
    try:
        with pytest.raises(SafeGitError, match="object database was replaced"):
            publication.run("status", "--short")
    finally:
        _close(publication, checkout_fd)


def test_publication_scrubs_git_prompt_and_config_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _, branch = _repository(tmp_path)
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    captured: dict[str, object] = {}

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured["command"] = command
        captured["environment"] = kwargs["env"]
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setenv("GIT_CONFIG_PARAMETERS", "'alias.attack=!false'")
    monkeypatch.setenv("GIT_ASKPASS", "/tmp/worker-askpass")
    monkeypatch.setenv("SSH_AUTH_SOCK", "/tmp/worker-agent")
    monkeypatch.setattr(safe_git_module.subprocess, "run", run)
    try:
        publication.run("status", check=True)
    finally:
        monkeypatch.undo()
        _close(publication, checkout_fd)

    command = captured["command"]
    environment = captured["environment"]
    assert "core.hooksPath=/dev/null" in command
    assert "credential.helper=" not in command
    assert "GIT_CONFIG_PARAMETERS" not in environment
    assert environment["GIT_CONFIG_GLOBAL"] == os.devnull
    assert environment["GIT_ASKPASS"] == ""
    assert "SSH_AUTH_SOCK" not in environment


def test_capture_rejects_invalid_branch_and_missing_remote(tmp_path: Path) -> None:
    repo, _, branch = _repository(tmp_path)
    checkout_fd = os.open(repo, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(SafeGitError, match="branch is invalid"):
            ControllerGitPublication.capture(
                checkout_fd,
                trusted_repo=repo,
                branch="../escape",
                metadata_root=tmp_path / "metadata",
            )
        _git(repo, "remote", "remove", "origin")
        with pytest.raises(SafeGitError, match="URL is unavailable"):
            ControllerGitPublication.capture(
                checkout_fd,
                trusted_repo=repo,
                branch=branch,
                metadata_root=tmp_path / "metadata",
            )
    finally:
        os.close(checkout_fd)


@dataclass
class _PRTransport:
    repo: Path
    base: Path
    fork: Path
    publication: ControllerGitPublication
    target: VerifiedPRPushTarget
    credential: VerifiedGitHubPushCredential
    pushes: list[tuple[list[str], dict[str, str]]]

    def commit(self, message: str = "controller change") -> str:
        self.publication.run("commit", "--allow-empty", "-m", message, check=True)
        return self.publication.run("rev-parse", "HEAD", check=True).stdout.strip()

    def assert_refs(self, *, base: str, fork: str) -> None:
        assert _git(self.base, "rev-parse", self.target.head_ref).stdout.strip() == base
        assert _git(self.fork, "rev-parse", self.target.head_ref).stdout.strip() == fork


def _write_git_hook(git_dir: Path, name: str, script: str) -> None:
    hooks = git_dir / "hooks"
    hooks.mkdir(exist_ok=True)
    hook = hooks / name
    hook.write_text(f"#!/bin/sh\n{script}\n")
    hook.chmod(0o755)


@pytest.fixture
def pr_transport(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_PRTransport]:
    repo, base, branch = _repository(tmp_path)
    fork = tmp_path / "fork.git"
    _git(tmp_path, "init", "--bare", "-q", str(fork))
    ref = "refs/heads/review/patch"
    initial = _git(repo, "rev-parse", "HEAD").stdout.strip()
    for remote in (base, fork):
        _git(repo, "push", str(remote), f"{initial}:{ref}", f"{initial}:refs/heads/other")

    _git(repo, "config", "credential.helper", "!false")
    publication, checkout_fd = _capture(repo, branch, tmp_path)
    base_repo = GitHubRepositoryIdentity(repository_id=10, slug="upstream/project")
    head_repo = GitHubRepositoryIdentity(repository_id=20, slug="contributor/project")
    credential = VerifiedGitHubPushCredential(principal_id=30, token="test-token")
    target = VerifiedPRPushTarget(
        base_repo=base_repo,
        head_repo=head_repo,
        head_ref=ref,
        expected_oid=initial,
        head_access=GitHubRepositoryAccess(repository=head_repo, principal_id=30, can_push=False),
        base_access=GitHubRepositoryAccess(repository=base_repo, principal_id=30, can_push=True),
        maintainer_edit_eligible=True,
    )
    remotes = {
        "https://github.com/upstream/project.git": base,
        "https://github.com/contributor/project.git": fork,
    }
    pushes = []
    real_run = subprocess.run

    def run(command: list[str], **kwargs):
        if "--porcelain" in command and "push" in command:
            pushes.append((command, kwargs["env"]))
            *options, url, refspec = command
            # Swap only the wire transport. Git still advertises, checks and
            # updates the real bare ref using the production lease and refspec.
            push = options.index("push")
            command = [
                *options[:push], "-c", "protocol.file.allow=always", *options[push:],
                str(remotes[url]), refspec,
            ]
        return real_run(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    try:
        yield _PRTransport(repo, base, fork, publication, target, credential, pushes)
    finally:
        _close(publication, checkout_fd)


@pytest.mark.parametrize("authorization", ["same-repo", "fork-push", "maintainer-edit"])
def test_pr_remediation_pushes_only_the_verified_repo_ref_and_candidate(
    pr_transport: _PRTransport, monkeypatch: pytest.MonkeyPatch, authorization: str,
) -> None:
    pr = pr_transport
    target = pr.target
    if authorization == "same-repo":
        assert target.base_access is not None
        target = replace(
            target, head_repo=target.base_repo, head_access=target.base_access,
            base_access=None, maintainer_edit_eligible=False,
        )
    elif authorization == "fork-push":
        target = replace(
            target, head_access=replace(target.head_access, can_push=True),
            base_access=None, maintainer_edit_eligible=False,
        )

    candidate = pr.commit()
    assert pr.commit("not the tested candidate") != candidate
    _write_git_hook(pr.publication.metadata_path / "git", "pre-push", "exit 9")
    _git(pr.repo, "remote", "set-url", "origin", "/worker/origin")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "2")
    for index in range(2):
        monkeypatch.setenv(f"GIT_CONFIG_KEY_{index}", "credential.helper")
        monkeypatch.setenv(f"GIT_CONFIG_VALUE_{index}", "!false")

    pr.publication.push_existing_pr(target, credential=pr.credential, candidate_oid=candidate)

    expected = target.expected_oid
    if authorization == "same-repo":
        pr.assert_refs(base=candidate, fork=expected)
    else:
        pr.assert_refs(base=expected, fork=candidate)
    for remote in (pr.base, pr.fork):
        assert _git(remote, "rev-parse", "refs/heads/other").stdout.strip() == expected
        assert _git(remote, "for-each-ref", "--format=%(refname)").stdout.splitlines() == [
            "refs/heads/other", target.head_ref,
        ]
    [(command, environment)] = pr.pushes
    url = f"https://github.com/{target.head_repo.slug}.git"
    assert command[-3:] == [
        f"--force-with-lease={target.head_ref}:{expected}", url, f"{candidate}^{{commit}}:{target.head_ref}",
    ]
    assert "core.hooksPath=/dev/null" in command
    assert "credential.helper=" in command
    assert "http.followRedirects=false" in command
    assert "protocol.allow=never" in command and "protocol.https.allow=always" in command
    assert pr.credential.token not in " ".join(command)
    assert environment["GIT_CONFIG_COUNT"] == "1"
    assert environment["GIT_CONFIG_KEY_0"] == f"http.{url}.extraheader"
    assert environment["GIT_CONFIG_VALUE_0"] == (
        "Authorization: Basic " + base64.b64encode(b"x-access-token:test-token").decode("ascii")
    )
    assert "GIT_CONFIG_KEY_1" not in environment


def test_pr_remediation_pins_the_candidate_despite_a_colliding_local_ref(pr_transport: _PRTransport) -> None:
    pr = pr_transport
    candidate = pr.commit()
    decoy = pr.commit("tip of the colliding local branch")
    pr.publication.run("update-ref", f"refs/heads/{candidate}", decoy, check=True)

    try:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=candidate)
    finally:
        # Check the actual effect even if Git's acknowledgement was refused.
        pr.assert_refs(base=pr.target.expected_oid, fork=candidate)
        assert _git(pr.fork, "for-each-ref", "--format=%(refname) %(objectname)").stdout.splitlines() == [
            f"refs/heads/other {pr.target.expected_oid}",
            f"{pr.target.head_ref} {candidate}",
        ]


@pytest.mark.parametrize("fault", [
    "no-maintainer-edit", "no-base-push", "foreign-principal", "foreign-base-principal",
    "wrong-repo-id", "wrong-repo-slug", "wrong-base", "unsafe-slug",
    "fetch-ref", "short-ref", "invalid-ref",
])
def test_pr_remediation_refuses_unauthorized_destinations(pr_transport: _PRTransport, fault: str) -> None:
    pr = pr_transport
    target = pr.target
    assert target.base_access is not None
    if fault == "no-maintainer-edit":
        target = replace(target, maintainer_edit_eligible=False)
    elif fault == "no-base-push":
        target = replace(target, base_access=replace(target.base_access, can_push=False))
    elif fault == "foreign-principal":
        target = replace(target, head_access=replace(target.head_access, principal_id=99, can_push=True))
    elif fault == "foreign-base-principal":
        target = replace(target, base_access=replace(target.base_access, principal_id=99))
    elif fault == "wrong-repo-id":
        target = replace(target, head_repo=replace(target.head_repo, repository_id=99))
    elif fault == "wrong-repo-slug":
        target = replace(target, head_repo=replace(target.head_repo, slug=target.base_repo.slug))
    elif fault == "wrong-base":
        target = replace(target, base_access=replace(target.base_access, repository=target.head_repo))
    elif fault == "unsafe-slug":
        head_repo = replace(target.head_repo, slug="contributor/..")
        target = replace(target, head_repo=head_repo, head_access=replace(target.head_access, repository=head_repo))
    else:
        ref = {
            "fetch-ref": "refs/pull/4/head", "short-ref": "review/patch", "invalid-ref": "refs/heads/a:other",
        }[fault]
        target = replace(target, head_ref=ref)

    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(target, credential=pr.credential, candidate_oid=pr.commit())

    assert refusal.value.code == ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED
    assert not pr.pushes
    pr.assert_refs(base=target.expected_oid, fork=target.expected_oid)


def test_pr_remediation_honors_remote_denial(pr_transport: _PRTransport) -> None:
    pr = pr_transport
    _write_git_hook(pr.fork, "pre-receive", "exit 1")

    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=pr.commit())

    assert refusal.value.code == ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED
    assert len(pr.pushes) == 1
    pr.assert_refs(base=pr.target.expected_oid, fork=pr.target.expected_oid)


@pytest.mark.parametrize(("diagnostic", "code"), [
    pytest.param(
        "remote: Repository not found.\nfatal: repository '{url}/' not found",
        ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, id="hidden-private-repo",
    ),
    pytest.param(
        "fatal: Authentication failed for '{url}'",
        ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, id="auth-failed",
    ),
    pytest.param(
        "fatal: unable to access '{url}/': The requested URL returned error: 403",
        ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, id="http-forbidden",
    ),
    pytest.param(
        "error: RPC failed; HTTP 403 curl 22 The requested URL returned error: 403",
        ExistingPRPushCode.DESTINATION_NOT_AUTHORIZED, id="rpc-forbidden",
    ),
    pytest.param(
        "remote: Repository not found.\nfatal: unable to access '{url}/': Recv failure: Connection reset by peer",
        ExistingPRPushCode.PUSH_FAILED, id="connection-reset",
    ),
    pytest.param(
        "fatal: unable to access '{url}/': The requested URL returned error: 404",
        ExistingPRPushCode.PUSH_FAILED, id="generic-http-not-found",
    ),
    pytest.param(
        "fatal: repository 'https://github.com/other/project.git/' not found",
        ExistingPRPushCode.PUSH_FAILED, id="different-url",
    ),
])
def test_pr_remediation_classifies_https_failure_without_fallback(
    pr_transport: _PRTransport, monkeypatch: pytest.MonkeyPatch, diagnostic: str, code: ExistingPRPushCode,
) -> None:
    pr = pr_transport
    candidate = pr.commit()
    url = f"https://github.com/{pr.target.head_repo.slug}.git"
    run_local = subprocess.run

    def run(command: list[str], **kwargs):
        if "push" in command or any(arg.startswith("https://") for arg in command):
            pr.pushes.append((command, kwargs["env"]))
            return subprocess.CompletedProcess(
                command, 128, stdout="",
                stderr=f"{diagnostic.format(url=url)}\nremote: private trace {pr.credential.token}\n",
            )
        return run_local(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=candidate)

    assert refusal.value.code == code
    assert refusal.value.__cause__ is None
    assert all(value not in str(refusal.value) for value in (url, "private trace", pr.credential.token))
    [(command, environment)] = pr.pushes
    assert command[-2] == url
    assert "credential.helper=" in command
    assert environment["GIT_CONFIG_COUNT"] == "1"
    assert environment["GIT_CONFIG_KEY_0"] == f"http.{url}.extraheader"
    pr.assert_refs(base=pr.target.expected_oid, fork=pr.target.expected_oid)


def test_pr_remediation_refuses_a_candidate_missing_the_expected_head(pr_transport: _PRTransport) -> None:
    pr = pr_transport
    initial = pr.target.expected_oid
    moved = pr.commit("intervening work")
    pr.publication.run("push", str(pr.fork), f"{moved}:{pr.target.head_ref}", check=True)
    pr.publication.run("update-ref", pr.publication.branch_ref, initial, moved, check=True)
    candidate = pr.commit("candidate built from stale head")

    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(
            replace(pr.target, expected_oid=moved), credential=pr.credential, candidate_oid=candidate,
        )

    assert refusal.value.code == ExistingPRPushCode.NOT_FAST_FORWARD
    assert not pr.pushes
    pr.assert_refs(base=initial, fork=moved)


@pytest.mark.parametrize("oid", ["HEAD", "missing", "short", "0" * 40])
def test_pr_remediation_requires_an_exact_known_commit_oid(pr_transport: _PRTransport, oid: str) -> None:
    pr = pr_transport
    if oid == "short":
        oid = pr.commit()[:12]
    elif oid == "missing":
        oid = "f" * 40

    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=oid)

    assert refusal.value.code == ExistingPRPushCode.UNVERIFIABLE_LINEAGE
    assert not pr.pushes
    pr.assert_refs(base=pr.target.expected_oid, fork=pr.target.expected_oid)


@pytest.mark.parametrize("already_at_candidate", [False, True], ids=["advanced", "at-candidate"])
def test_pr_remediation_lease_refuses_an_intervening_fast_forward(
    pr_transport: _PRTransport, monkeypatch: pytest.MonkeyPatch, already_at_candidate: bool,
) -> None:
    pr = pr_transport
    intervening = pr.commit()
    candidate = pr.commit()
    if already_at_candidate:
        intervening = candidate
    pr.publication.run("push", str(pr.fork), f"{intervening}:refs/heads/other", check=True)
    run_transport = subprocess.run

    def run(command: list[str], **kwargs):
        if "--porcelain" in command and "push" in command:
            _git(pr.fork, "update-ref", pr.target.head_ref, intervening, pr.target.expected_oid)
        return run_transport(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=candidate)

    assert refusal.value.code == ExistingPRPushCode.CONCURRENT_UPDATE
    assert _git(pr.fork, "rev-parse", pr.target.head_ref).stdout.strip() == intervening


def test_pr_remediation_lease_refuses_a_race_during_receive(pr_transport: _PRTransport) -> None:
    pr = pr_transport
    intervening = pr.commit()
    candidate = pr.commit()
    expected = pr.target.expected_oid
    pr.publication.run("push", str(pr.fork), f"{intervening}:refs/heads/other", check=True)
    _write_git_hook(pr.fork, "update", f'git update-ref "$1" {intervening} {expected}')

    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=candidate)

    assert refusal.value.code == ExistingPRPushCode.CONCURRENT_UPDATE
    pr.assert_refs(base=expected, fork=intervening)


# Each Git version reports a failed receive-side ref update with one of these.
# Git 2.47 says "failed to update ref"; newer Git names the ref transaction's
# reason, so the real-Git race above only covers the runner's own version.
_RECEIVE_REF_UPDATE_FAILURES = (
    "failed to update ref",
    "refname conflict",
    "reference already exists",
    "reference does not exist",
    "incorrect old value provided",
    "invalid new value provided",
    "expected symref but found regular ref",
    "reference conflict due to case-insensitive filesystem",
    "unknown failure",
)


@pytest.mark.parametrize("reason", _RECEIVE_REF_UPDATE_FAILURES)
@pytest.mark.parametrize("lease", ["expected", "other", None], ids=["lost-lease", "other-lease", "undiagnosed"])
def test_pr_remediation_receive_ref_update_failure_is_not_an_authorization_refusal(
    pr_transport: _PRTransport, monkeypatch: pytest.MonkeyPatch, reason: str, lease: str | None,
) -> None:
    pr = pr_transport
    candidate = pr.commit()
    ref = pr.target.head_ref
    moved = "e" * 40
    diagnostic = {
        "expected": f"remote: error: cannot lock ref '{ref}': is at {moved} but expected {pr.target.expected_oid}",
        "other": f"remote: error: cannot lock ref '{ref}': is at {moved} but expected {'d' * 40}",
        None: "remote: error: ref update failed",
    }[lease]
    run_local = subprocess.run

    def run(command: list[str], **kwargs):
        if "--porcelain" in command and "push" in command:
            pr.pushes.append((command, kwargs["env"]))
            return subprocess.CompletedProcess(
                command, 1, stdout=f"To {command[-2]}\n!\t{command[-1]}\t[remote rejected] ({reason})\nDone\n",
                stderr=f"{diagnostic}\nerror: failed to push some refs to '{command[-2]}'\n",
            )
        return run_local(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ExistingPRPushRefusal) as refusal:
        pr.publication.push_existing_pr(pr.target, credential=pr.credential, candidate_oid=candidate)

    # Only the exact lost lease is a concurrent update; any other receive-side
    # ref failure is unconfirmed and re-observed, never a permanent refusal.
    expected_code = ExistingPRPushCode.CONCURRENT_UPDATE if lease == "expected" else ExistingPRPushCode.PUSH_FAILED
    assert refusal.value.code == expected_code
    assert len(pr.pushes) == 1
