"""Exact CI evidence receipts, retention and isolated boundary mutations."""
from __future__ import annotations

from dataclasses import replace
import inspect
import os
from types import SimpleNamespace

import pytest

from mimir import access_control as ac, ci_job_logs as logs


def scope(**kwargs):
    return SimpleNamespace(
        **({"canonical_repo": "owner/repo", "pr_number": 17,
            "observed_head_sha": "a" * 40, "owner": "cultivate"} | kwargs),
    )


def test_ci_job_log_lifecycle(tmp_path, monkeypatch):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    first = tmp_path / logs.publish_ci_job_log(tmp_path, scope(), b"first").lstrip("/")
    other = tmp_path / logs.publish_ci_job_log(tmp_path, scope(pr_number=18), b"other").lstrip("/")
    logs.observe_ci_job_log_head("owner/repo", 17, "b" * 40)
    assert not first.exists() and other.exists()
    os.utime(other, (1, 1))
    logs.sweep_ci_job_logs(tmp_path)
    assert not other.exists()
    fresh = tmp_path / logs.publish_ci_job_log(tmp_path, scope(), b"fresh").lstrip("/")
    logs.sweep_ci_job_logs(tmp_path, startup=True)
    assert not fresh.exists()
    assert fresh not in logs._receipts


def test_ci_job_log_total_oldest_eviction(tmp_path, monkeypatch):
    monkeypatch.setattr(logs, "MAX_TOTAL_BYTES", 10)
    first = tmp_path / logs.publish_ci_job_log(tmp_path, scope(), b"123456").lstrip("/")
    old = logs.time.time() - 10
    os.utime(first, (old, old))
    second = tmp_path / logs.publish_ci_job_log(tmp_path, scope(), b"abcdef").lstrip("/")
    assert not first.exists() and second.exists()
    assert sum(path.stat().st_size for path in second.parent.iterdir()) <= 10
    assert first not in logs._receipts


def test_ci_job_log_publication_bound(tmp_path, monkeypatch):
    monkeypatch.setattr(logs, "MAX_LOG_BYTES", 16)
    assert logs.publish_ci_job_log(tmp_path, scope(), b"x" * 17) is None
    assert not (tmp_path / logs.LOG_ROOT).exists()


def test_ci_job_log_private_modes(tmp_path):
    virtual = logs.publish_ci_job_log(tmp_path, scope(), b"private evidence")
    assert virtual is not None
    path = tmp_path / virtual.lstrip("/")
    assert path.stat().st_mode & 0o777 == 0o600
    assert path.parent.stat().st_mode & 0o777 == 0o700


def test_ci_job_log_collision_preserves_previous_publication(tmp_path, monkeypatch):
    monkeypatch.setattr(logs.uuid, "uuid4", lambda: SimpleNamespace(hex="a" * 32))
    virtual = logs.publish_ci_job_log(tmp_path, scope(), b"original")
    assert virtual is not None
    path = tmp_path / virtual.lstrip("/")
    receipt = logs._receipts[path]
    assert logs.publish_ci_job_log(tmp_path, scope(pr_number=18), b"collision") is None
    assert path.exists()
    assert path.read_bytes() == b"original"
    assert logs._receipts[path] is receipt


@pytest.mark.asyncio
async def test_ci_job_log_startup_and_periodic_sweep(tmp_path, monkeypatch):
    import asyncio

    first = tmp_path / logs.publish_ci_job_log(tmp_path, scope(), b"orphan").lstrip("/")
    sleeps = 0
    class StopSweep(Exception):
        pass
    async def sleep(seconds):
        nonlocal sleeps
        assert seconds == 60
        assert not first.exists()  # Startup precedes the first wait.
        sleeps += 1
        if sleeps == 1:
            virtual = logs.publish_ci_job_log(tmp_path, scope(), b"aged")
            os.utime(tmp_path / virtual.lstrip("/"), (1, 1))
        else:
            assert not list((tmp_path / logs.LOG_ROOT).iterdir())
            raise StopSweep
    monkeypatch.setattr(asyncio, "sleep", sleep)
    with pytest.raises(StopSweep):
        await logs.maintain_ci_job_logs(tmp_path)
    assert sleeps == 2


@pytest.mark.parametrize("component", ["state", "ci-job-logs"])
def test_ci_job_log_linked_directory_refused(tmp_path, component):
    outside = tmp_path / "outside"
    outside.mkdir()
    original = outside / logs.publish_ci_job_log(outside, scope(), b"private").lstrip("/")
    home = tmp_path / "home"
    index = logs.LOG_ROOT.parts.index(component)
    parent = home.joinpath(*logs.LOG_ROOT.parts[:index])
    parent.mkdir(parents=True)
    (parent / component).symlink_to(outside.joinpath(*logs.LOG_ROOT.parts[:index + 1]), target_is_directory=True)
    logs.sweep_ci_job_logs(home, startup=True)
    assert original.exists()
    assert original.read_bytes() == b"private"
    assert logs.publish_ci_job_log(home, scope(), b"new") is None
    assert original.read_bytes() == b"private"


@pytest.mark.parametrize("case", [
    "valid", "other_pr", "other_repo", "other_head", "modified", "replaced",
    "symlink", "unpublished", "expired", "lease_head", "grant", "lease",
    "attestation", "protocol", "missing_state", "missing_lease", "case_distinct",
])
def test_ci_job_log_read_boundaries(tmp_path, monkeypatch, case):
    from mimir.plugins import core

    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    bound = scope()
    lease = SimpleNamespace(path=tmp_path / "checkout", head_sha=bound.observed_head_sha)
    state = SimpleNamespace(action_scope=bound, checkout_lease=lease)
    auth = SimpleNamespace(
        is_service=True, service_authority=SimpleNamespace(authority_profile="github"),
        repo_pr_scope_registry=SimpleNamespace(review_states=(state,)),
    )
    protocol = SimpleNamespace(action_type=lambda value: value)
    monkeypatch.setattr(core, "selected_policy_registry", lambda: SimpleNamespace(scoped_actions={"cultivate": protocol}))
    monkeypatch.setattr(ac, "_target_within_active_pr_checkout_lease", lambda *a: case != "lease")
    monkeypatch.setattr(ac, "_valid_scoped_pr_grant", lambda *a, **kw: case != "grant")
    monkeypatch.setattr(ac, "pr_checkout_lease_attestation", lambda *a: SimpleNamespace(ok=case != "attestation"))
    virtual = logs.publish_ci_job_log(tmp_path, bound, b"full failure evidence")
    path = tmp_path / virtual.lstrip("/")
    if case in {"other_pr", "other_repo", "other_head"}:
        # The other turn has its OWN valid grant, lease and attestation. Only the
        # publication's PR/repository/head binding can reject this file.
        changes = {"other_pr": {"pr_number": 18}, "other_repo": {"canonical_repo": "other/repo"},
                   "other_head": {"observed_head_sha": "b" * 40}}[case]
        state.action_scope = scope(**changes)
        # Keep the independent lease-head guard positive to isolate each
        # receipt-binding comparison, including its observed-head component.
    elif case == "modified":
        path.write_bytes(b"modified evidence")
    elif case in {"replaced", "symlink"}:
        replacement = tmp_path / "replacement"
        replacement.write_bytes(path.read_bytes())
        if case == "replaced":
            replacement.replace(path)
        else:
            path.unlink()
            path.symlink_to(replacement)
    elif case == "unpublished":
        logs._receipts.pop(path)
    elif case == "expired":
        logs._receipts[path] = replace(logs._receipts[path], created=logs.time.time() - logs.TTL_SECONDS)
    elif case == "lease_head":
        lease.head_sha = "c" * 40
    elif case == "protocol":
        protocol = None
    elif case == "missing_state":
        state.action_scope = None
    elif case == "missing_lease":
        state.checkout_lease = None
    elif case == "case_distinct":
        assert logs.ci_job_log_lease(path, auth) is lease
        distinct = path.with_name(path.name.upper())
        if distinct.exists():
            pytest.skip("test requires case-distinct filenames")
        distinct.write_bytes(path.read_bytes())
        path = distinct
    result = logs.ci_job_log_lease(path, auth)
    assert result is lease if case == "valid" else result is None
    if case == "other_head":
        assert not path.exists()


@pytest.mark.parametrize("guard,case,before,after", [
    ("binding_pr", "other_pr", "!= receipt.binding:", "!= receipt.binding and False:"),
    ("binding_repo", "other_repo", "!= receipt.binding:", "!= receipt.binding and False:"),
    ("binding_head", "other_head", "!= receipt.binding:", "!= receipt.binding and False:"),
    ("identity", "modified", "!= receipt.identity:", "!= receipt.identity and False:"),
    ("replacement", "replaced", "!= receipt.identity:", "!= receipt.identity and False:"),
    ("expiry", "expired", ">= TTL_SECONDS:", ">= TTL_SECONDS and False:"),
    ("lease_head", "lease_head", "!= receipt.binding[2]:", "!= receipt.binding[2] and False:"),
    ("grant", "grant", "and _valid_scoped_pr_grant(", "and (True or _valid_scoped_pr_grant("),
    ("lease", "lease", "and _target_within_active_pr_checkout_lease(str(lease.path), state)", "and True"),
    ("attestation", "attestation", "and pr_checkout_lease_attestation(auth, scope, lease).ok", "and True"),
    ("missing_receipt", "unpublished", "if receipt is None:\n        return None", "if receipt is None:\n        return object()"),
    ("invalid_identity", "symlink", "except (OSError, ValueError, RuntimeError):\n        return None",
     "except (OSError, ValueError, RuntimeError):\n        return object()"),
])
def test_ci_job_log_guard_mutations_fail(tmp_path, monkeypatch, guard, case, before, after):
    source = inspect.getsource(logs.ci_job_log_lease)
    assert before in source
    source = source.replace(before, after)
    if guard == "grant":
        source = source.replace('tool_name="read_file",\n                )', 'tool_name="read_file",\n                ))')
    namespace = dict(vars(logs))
    exec(source, namespace)
    monkeypatch.setattr(logs, "ci_job_log_lease", namespace["ci_job_log_lease"])
    with pytest.raises(AssertionError):
        test_ci_job_log_read_boundaries(tmp_path, monkeypatch, case)


@pytest.mark.parametrize("case", ["nonservice", "profile", "directory", "unknown", "alias"])
def test_ci_job_log_service_boundaries(tmp_path, monkeypatch, case):
    monkeypatch.setenv("MIMIR_HOME", str(tmp_path))
    virtual = logs.publish_ci_job_log(tmp_path, scope(), b"evidence")
    path = tmp_path / virtual.lstrip("/")
    # Keep the PR grant positive so the service-profile guard is discriminating.
    monkeypatch.setattr(logs, "ci_job_log_lease", lambda p, a: object() if p == path else None)
    auth = SimpleNamespace(is_service=case != "nonservice", service_authority=SimpleNamespace(
        authority_profile="other" if case == "profile" else "github",
    ))
    target = path.parent if case == "directory" else path.with_name("unknown.log") if case == "unknown" else path
    if case == "alias":
        target = tmp_path / "alias"
        target.symlink_to(path)
    assert logs.service_ci_job_log_access(target, auth) is False


@pytest.mark.parametrize("case", ["nonservice", "profile"])
def test_ci_job_log_service_guard_mutations_fail(tmp_path, monkeypatch, case):
    source = inspect.getsource(logs.service_ci_job_log_access)
    before = (
        'if not getattr(auth, "is_service", False) or getattr(service, "authority_profile", None) != "github":\n'
        "        return False"
    )
    assert before in source
    namespace = dict(vars(logs))
    exec(source.replace(before, before.replace("return False", "return True")), namespace)
    monkeypatch.setattr(logs, "service_ci_job_log_access", namespace["service_ci_job_log_access"])
    with pytest.raises(AssertionError):
        test_ci_job_log_service_boundaries(tmp_path, monkeypatch, case)


@pytest.mark.parametrize("guard", [
    "bound", "linked_root", "filename", "file_mode", "directory_mode", "collision_cleanup",
])
def test_ci_job_log_storage_guard_mutations_fail(tmp_path, monkeypatch, guard):
    function, before, after = {
        "bound": ("publish_ci_job_log", "if not data or len(data) > MAX_LOG_BYTES:", "if not data:"),
        "linked_root": ("_directory", " | os.O_NOFOLLOW", ""),
        "filename": ("sweep_ci_job_logs", "if not _NAME.fullmatch(name):", "if False:"),
        "file_mode": ("publish_ci_job_log", "0o600, dir_fd=fd", "0o644, dir_fd=fd"),
        "directory_mode": ("_directory", "mode=0o700", "mode=0o755"),
        "collision_cleanup": ("publish_ci_job_log", "if created:", "if True:"),
    }[guard]
    source = inspect.getsource(getattr(logs, function))
    assert before in source
    namespace = dict(vars(logs))
    exec(source.replace(before, after), namespace)
    monkeypatch.setattr(logs, function, namespace[function])
    with pytest.raises(AssertionError):
        if guard == "bound":
            test_ci_job_log_publication_bound(tmp_path, monkeypatch)
        elif guard == "linked_root":
            test_ci_job_log_linked_directory_refused(tmp_path, "ci-job-logs")
        elif guard in {"file_mode", "directory_mode"}:
            test_ci_job_log_private_modes(tmp_path)
        elif guard == "collision_cleanup":
            test_ci_job_log_collision_preserves_previous_publication(tmp_path, monkeypatch)
        else:
            root = tmp_path / logs.LOG_ROOT
            root.mkdir(parents=True)
            unrelated = root / "not-a-ci-log"
            unrelated.write_text("unrelated")
            logs.sweep_ci_job_logs(tmp_path, startup=True)
            assert unrelated.exists()
