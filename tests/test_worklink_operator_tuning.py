"""Operator-owned tuning must not widen setup or leaf retry authority."""
from __future__ import annotations

import argparse
import base64
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess

import pytest
import yaml

pytest.importorskip("mimir_cultivate")

from mimir.cli import main
from mimir_cultivate import commands
from mimir_cultivate.worklink.backends.base import LaunchHandle
from mimir_cultivate.worklink.backends.registry import BackendRegistry, WorklinkConfig
from mimir_cultivate.worklink.claims import (
    ATTEMPT_GRANT_PREFIX, WORKLINK_EPIC_LABEL, ChainlinkClaims, ClaimRecord,
)
from mimir_cultivate.worklink.dispatch_failures import (
    clear_operator_incident, current_failure_record, dispatch_failure_state_dir, record_failure,
)
from mimir_cultivate.worklink.factory_state import (
    FactoryRunRecord, factory_issue_resource_lock, factory_record_archive_dir, save_factory_record,
)


def write_config(tmp_path, overlay, base=None):
    path = tmp_path / "worklink.yaml"
    path.write_text(yaml.safe_dump(base or {}))
    (tmp_path / "worklink.local.yaml").write_text(yaml.safe_dump(overlay))
    return path


@pytest.mark.parametrize("key,value", [
    ("timeout_s", 3000), ("reaper_ttl_s", 7200), ("max_claim_attempts", 7),
    ("ci_wait_timeout_s", 7200), ("max_concurrent", 4),
])
def test_overlay_allowed_defaults(tmp_path, key, value):
    path = write_config(tmp_path, {"defaults": {key: value}})
    config = WorklinkConfig.load(path)
    assert getattr(config.defaults, key) == value
    assert config.operator_overrides == {f"defaults.{key}": value}
    assert yaml.safe_load(path.read_text()) == {}


@pytest.mark.parametrize("overlay,key", [
    ({"repository": "evil/repo"}, "repository"),
    ({"routes": []}, "routes"),
    ({"arbitrary": {}}, "arbitrary"),
    ({"defaults": {"allow_autonomous_local_subprocess": True}}, "defaults.allow_autonomous_local_subprocess"),
    ({"defaults": {"allow_autonomous_local_subprocess": 1}}, "defaults.allow_autonomous_local_subprocess"),
    ({"defaults": {"max_ci_repair_rounds": 9}}, "defaults.max_ci_repair_rounds"),
    ({"defaults": {"backend": "claude_code"}}, "defaults.backend"),
    ({"defaults": {"test_command": "curl x"}}, "defaults.test_command"),
    ({"backends": {"opencode": {"bash_allowlist": ["*"]}}}, "backends.opencode.bash_allowlist"),
    ({"backends": {"opencode": {"args": ["--dangerous"]}}}, "backends.opencode.args"),
    ({"backends": {"unknown": {"bash_allowlist_extra": []}}}, "backends.unknown"),
    ({"backends": {"feature_factory": {"bash_allowlist_extra": []}}}, "backends.feature_factory"),
])
def test_overlay_unknown_key(tmp_path, overlay, key):
    path = write_config(tmp_path, overlay)
    with pytest.raises(ValueError) as exc:
        WorklinkConfig.load(path)
    assert "worklink.local.yaml" in str(exc.value)
    assert "unknown overlay key" in str(exc.value)
    assert key in str(exc.value)


@pytest.mark.parametrize("overlay,base", [
    ({"timeout_s": 5000}, {"defaults": {"reaper_ttl_s": 7200}}),
    ({"reaper_ttl_s": 3500}, {}),
    ({"reaper_ttl_s": 90000}, {"defaults": {"factory_resumable_retention_s": 86400}}),
])
def test_overlay_post_merge_invariants(tmp_path, overlay, base):
    path = write_config(tmp_path, {"defaults": overlay}, base)
    with pytest.raises(ValueError, match="worklink.local.yaml.*reaper_ttl_s"):
        WorklinkConfig.load(path)


@pytest.mark.parametrize("value", [0, -1, True, "3000", 1.5, None])
def test_overlay_rejects_invalid_default(tmp_path, value):
    path = write_config(tmp_path, {"defaults": {"max_claim_attempts": value}})
    with pytest.raises(ValueError, match="worklink.local.yaml.*positive integer"):
        WorklinkConfig.load(path)


@pytest.mark.parametrize("name", ["opencode", "claude_code"])
@pytest.mark.parametrize("explicit", [False, True])
def test_overlay_allowlist_appends(tmp_path, name, explicit):
    base = {"backends": {name: {"bash_allowlist": ["uv *", "git *", "npm *"]}}} if explicit else {}
    path = write_config(tmp_path, {"backends": {name: {"bash_allowlist_extra": ["cargo *"]}}}, base)
    config = WorklinkConfig.load(path)
    expected = (["uv *", "git *", "npm *"] if explicit else
                ["git *", "uv *"] if name == "opencode" else ["Bash(git:*)", "Bash(uv:*)"])
    assert config.backend_settings[name]["bash_allowlist"] == [*expected, "cargo *"]
    backend = BackendRegistry(config).get(name)
    assert list(backend.bash_allowlist) == [*expected, "cargo *"]
    assert config.operator_overrides[f"backends.{name}.bash_allowlist_extra"] == [*expected, "cargo *"]


@pytest.mark.parametrize("name,extra", [
    ("opencode", ["*"]), ("opencode", [""]), ("opencode", [False]),
    ("opencode", "npm *"), ("opencode", "npm"), ("opencode", None),
    ("claude_code", ["curl *"]), ("claude_code", ["Bash(*:*)"]),
])
def test_overlay_allowlist_validated(tmp_path, name, extra):
    path = write_config(tmp_path, {"backends": {name: {"bash_allowlist_extra": extra}}})
    with pytest.raises(ValueError, match="worklink.local.yaml"):
        WorklinkConfig.load(path)


@pytest.mark.parametrize("overlay", [[], False, {"defaults": []}, {"backends": []},
                                         {"backends": {"opencode": []}}])
def test_overlay_requires_mappings(tmp_path, overlay):
    path = write_config(tmp_path, overlay)
    with pytest.raises(ValueError, match="worklink.local.yaml.*mapping"):
        WorklinkConfig.load(path)


def test_overlay_yaml_error_named(tmp_path):
    path = write_config(tmp_path, {})
    (tmp_path / "worklink.local.yaml").write_text("defaults: [")
    with pytest.raises(ValueError, match="worklink.local.yaml"):
        WorklinkConfig.load(path)


def test_overlay_without_generated_file(tmp_path):
    path = write_config(tmp_path, {"defaults": {"max_concurrent": 5}})
    path.unlink()
    assert WorklinkConfig.load(path).defaults.max_concurrent == 5


def test_overlay_absent_preserves_config(tmp_path):
    path = tmp_path / "worklink.yaml"
    assert WorklinkConfig.load(path) == WorklinkConfig()
    path.write_text("defaults:\n  timeout_s: 6000\n  reaper_ttl_s: 3600\n")
    assert WorklinkConfig.load(path).defaults.reaper_ttl_s == 12000  # legacy compatibility


def test_overlay_empty_backend_section_is_noop(tmp_path):
    path = write_config(tmp_path, {"backends": {"opencode": {}}})
    assert WorklinkConfig.load(path) == WorklinkConfig()


def test_overlay_config_describe_cli(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    write_config(tmp_path, {
        "defaults": {"max_concurrent": 7},
        "backends": {"opencode": {"bash_allowlist_extra": ["npm *"]}},
    })
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "config-describe", "--home", str(tmp_path)])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    assert "defaults.max_concurrent = 7 (from worklink.local.yaml)" in out
    assert 'backends.opencode.bash_allowlist_extra = ["git *", "uv *", "npm *"] (from worklink.local.yaml)' in out


@pytest.fixture
def project_tools_drift(tmp_path, monkeypatch):
    deployment = tmp_path / "deployment"
    deployment.mkdir(mode=0o700)
    content = b"version = 1\n"
    blob = hashlib.sha1(b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest()
    commit, tree = "c" * 40, "d" * 40
    responses = {
        "/git/ref/heads/release%2Ftools": {
            "ref": "refs/heads/release/tools", "object": {"type": "commit", "sha": commit}},
        "/git/commits/" + commit: {"sha": commit, "tree": {"sha": tree}},
        "/git/trees/" + tree + "?recursive=1": {
            "sha": tree, "truncated": False, "tree": [
                {"path": ".mimir", "mode": "040000", "type": "tree", "sha": "e" * 40},
                {"path": ".mimir/tools.toml", "mode": "100644", "type": "blob",
                 "sha": blob, "size": len(content)},
            ]},
        "/git/blobs/" + blob: {"sha": blob, "size": len(content), "encoding": "base64",
                               "content": base64.b64encode(content).decode()},
    }
    record = {
        "slug": "owner/repo", "branch": "release/tools",
        "project_tools": {
            "version": 1, "path": ".mimir/tools.toml", "repository": "owner/repo",
            "branch": "release/tools", "commit": "a" * 40,
            "sha256": hashlib.sha256(content).hexdigest(), "tools": [],
        },
    }
    calls = []

    def request(url, token):
        prefix = "https://api.github.com/repos/owner/repo"
        assert url.startswith(prefix)
        route = url[len(prefix):]
        calls.append((route, token))
        response = responses[route]
        return response if isinstance(response, tuple) else (200, deepcopy(response))

    def save():
        path = deployment / "manifest.json"
        path.write_text(json.dumps(record))
        path.chmod(0o600)

    def invoke(*flags):
        parser = argparse.ArgumentParser()
        commands.add_argparse(parser.add_subparsers(dest="command"))
        args = parser.parse_args([
            "worklink", "config-describe", "--home", str(tmp_path / "no-home"), *flags,
        ])
        return commands.dispatch(args, parser)

    save()
    transport = commands._project_tools_request
    monkeypatch.setattr(commands, "_project_tools_request", request)
    monkeypatch.delenv("MIMIR_CULTIVATE_GITHUB_TOKEN", raising=False)
    monkeypatch.setenv("MIMIR_CULTIVATE_BRANCH", "must-not-override-recorded-branch")
    return deployment, record, responses, calls, save, invoke, transport


@pytest.mark.parametrize("case", [
    "valid", "relative", "missing-directory", "missing-record", "directory-link",
    "ancestor-link", "directory-writable", "directory-owner", "record-link",
    "record-writable", "record-owner", "record-fifo", "record-directory",
    "oversize", "malformed", "duplicate-key", "token-file", "token-env", "anonymous",
    "token-link", "token-mode", "token-owner", "token-fifo", "token-oversize",
    "token-missing", "token-invalid", "token-without-deployment", "no-flags",
    "http-anonymous", "http-token", "http-error", "http-network",
    "record-growing", "token-growing",
])
def test_project_tools_deployment_input(tmp_path, monkeypatch, capsys, project_tools_drift, case):
    from mimir_cultivate import project_tools

    deployment, record, responses, calls, save, invoke, transport = project_tools_drift
    if case.startswith("http-"):
        import urllib.error
        import urllib.request

        seen = []

        class Response(io.BytesIO):
            status = 200

        class Opener:
            def open(self, request, timeout):
                seen.append(request)
                assert timeout == 15
                if case == "http-error":
                    raise urllib.error.HTTPError(
                        request.full_url, 401, "secret-token", {}, io.BytesIO(b"secret-token"),
                    )
                if case == "http-network":
                    raise OSError("secret-token")
                return Response(b'{"sha":"fixture"}')

        def build_opener(proxy, redirects):
            assert proxy.proxies == {}
            assert redirects.redirect_request(None, None, 302, "", {}, "https://bad/") is None
            return Opener()

        monkeypatch.setattr(urllib.request, "build_opener", build_opener)
        token = "private-fixture-token" if case == "http-token" else None
        if case == "http-network":
            with pytest.raises(ValueError, match="^GitHub connection failed\\.$") as exc:
                transport("https://api.github.com/repos/owner/repo", token)
            assert "secret-token" not in str(exc.value)
        else:
            assert transport(
                "https://api.github.com/repos/owner/repo", token,
            ) == ((401, {}) if case == "http-error" else (200, {"sha": "fixture"}))
        assert seen[0].get_header("Authorization") == (
            "Bearer private-fixture-token" if token else None
        )
        return

    manifest = deployment / "manifest.json"
    token_file = tmp_path / "token"
    token_file.write_text("private-fixture-token\n")
    token_file.chmod(0o600)
    flags = ["--deployment", str(deployment)]
    expected = 0
    if case in {"relative", "missing-directory"}:
        flags[1] = "relative-deployment" if case == "relative" else str(tmp_path / "missing")
    elif case in {"directory-link", "ancestor-link"}:
        link = tmp_path / "link"
        link.symlink_to(deployment if case == "directory-link" else tmp_path, target_is_directory=True)
        flags[1] = str(link if case == "directory-link" else link / "deployment")
    elif case == "directory-writable":
        deployment.chmod(0o720)
    elif case == "record-writable":
        manifest.chmod(0o620)
    elif case in {"directory-owner", "record-owner", "token-owner"}:
        original = os.fstat
        target = (deployment if case == "directory-owner" else
                  manifest if case == "record-owner" else token_file).stat().st_ino

        def fstat(fd):
            info = original(fd)
            if info.st_ino != target:
                return info
            from types import SimpleNamespace
            return SimpleNamespace(st_uid=info.st_uid + 1, st_mode=info.st_mode,
                                   st_size=info.st_size)

        monkeypatch.setattr(project_tools.os, "fstat", fstat)
    elif case in {"missing-record", "record-link", "record-fifo", "record-directory"}:
        manifest.unlink()
        if case == "record-link":
            manifest.symlink_to(token_file)
        elif case == "record-fifo":
            os.mkfifo(manifest, 0o600)
        elif case == "record-directory":
            manifest.mkdir()
    elif case in {"oversize", "malformed", "duplicate-key"}:
        manifest.write_bytes({
            "oversize": b" " * (1024 * 1024 + 1),
            "malformed": b'{"secret":"private-fixture-token",',
            "duplicate-key": b'{"slug":"owner/repo","slug":"evil/repo","branch":"main"}',
        }[case])
    elif case in {"record-growing", "token-growing"}:
        from types import SimpleNamespace

        target_path = manifest if case == "record-growing" else token_file
        target_path.write_bytes(b"x" * (1024 * 1024 + 1 if case == "record-growing" else 4097))
        target = target_path.stat().st_ino
        original = os.fstat

        def fstat(fd):
            info = original(fd)
            if info.st_ino != target:
                return info
            return SimpleNamespace(st_uid=info.st_uid, st_mode=info.st_mode, st_size=0)

        monkeypatch.setattr(project_tools.os, "fstat", fstat)
    elif case == "token-env":
        monkeypatch.setenv("MIMIR_CULTIVATE_GITHUB_TOKEN", "environment-fixture-token")
    elif case == "token-link":
        link = tmp_path / "token-link"
        link.symlink_to(token_file)
        token_file = link
    elif case == "token-mode":
        token_file.chmod(0o640)
    elif case in {"token-fifo", "token-missing"}:
        token_file.unlink()
        if case == "token-fifo":
            os.mkfifo(token_file, 0o600)
    elif case in {"token-oversize", "token-invalid"}:
        token_file.write_bytes(b"x" * 4097 if case == "token-oversize" else b"secret\ninjected")
    elif case in {"no-flags", "token-without-deployment"}:
        flags = []
    if case.startswith("token-") and case != "token-env":
        flags.extend(["--github-token-file", str(token_file)])
        monkeypatch.setenv("MIMIR_CULTIVATE_GITHUB_TOKEN", "must-not-fallback")
    if case not in {"valid", "token-file", "token-env", "anonymous", "no-flags"}:
        expected = 1
    assert invoke(*flags) == expected
    output = capsys.readouterr()
    assert "private-fixture-token" not in output.out + output.err
    assert "environment-fixture-token" not in output.out + output.err
    assert "must-not-fallback" not in output.out + output.err
    assert not (tmp_path / "no-home").exists()
    if case in {"valid", "token-file", "token-env", "anonymous"}:
        assert "Project tools: unchanged" in output.out
        expected_token = {"token-file": "private-fixture-token",
                          "token-env": "environment-fixture-token"}.get(case)
        assert calls and all(token == expected_token for _, token in calls)
    else:
        assert not calls
    if case == "no-flags":
        assert output.out == "No worklink.local.yaml overrides.\n"


@pytest.mark.parametrize("case,state", [
    ("equal", "unchanged"), ("both-absent", "unchanged"), ("added", "added"),
    ("changed", "changed"), ("removed", "removed"), ("legacy", "unrecorded"),
    ("legacy-absent", "unrecorded"), ("legacy-unavailable", "unavailable"),
    ("ref-failure", "unavailable"), ("commit-failure", "unavailable"),
    ("tree-failure", "unavailable"), ("blob-failure", "unavailable"),
    ("blob-identity", "unavailable"), ("tree-type", "unavailable"),
    ("network", "unavailable"), ("conflict", "invalid-record"),
    ("bad-repository", "invalid-record"), ("bad-branch", "invalid-record"),
    ("null-record", "invalid-record"),
])
def test_project_tools_drift_states_and_no_build(
    tmp_path, monkeypatch, capsys, project_tools_drift, case, state,
):
    from mimir_cultivate import setup

    deployment, record, responses, calls, save, invoke, transport = project_tools_drift
    old = record["project_tools"]
    if case in {"legacy", "legacy-absent", "legacy-unavailable"}:
        del record["project_tools"]
    if case in {"both-absent", "added"}:
        old["sha256"] = None
    if case == "changed":
        old["sha256"] = "b" * 64
    if case in {"both-absent", "removed", "legacy-absent"}:
        responses["/git/trees/" + "d" * 40 + "?recursive=1"]["tree"] = []
    for prefix in ("ref", "commit", "tree", "blob"):
        if case == prefix + "-failure" or (case == "legacy-unavailable" and prefix == "ref"):
            route = next(key for key in responses if key.startswith("/git/" + {
                "ref": "ref/", "commit": "commits/", "tree": "trees/", "blob": "blobs/",
            }[prefix]))
            responses[route] = (403, {"message": "secret-credential https://bad/?secret"})
    if case == "blob-identity":
        responses[next(key for key in responses if "/blobs/" in key)]["sha"] = "f" * 40
    if case == "tree-type":
        responses["/git/trees/" + "d" * 40 + "?recursive=1"]["tree"][1]["mode"] = "120000"
    if case == "conflict":
        old["repository"] = "other/repo"
    if case == "bad-repository":
        record["slug"] = "https://secret-credential@bad/?secret"
    if case == "bad-branch":
        record["branch"] = "refs/pull/1/head"
    if case == "null-record":
        record["project_tools"] = None
    if case == "network":
        def failed(url, token):
            raise OSError("secret-credential https://bad/?secret")
        monkeypatch.setattr(commands, "_project_tools_request", failed)
    save()
    before = (deployment / "manifest.json").read_bytes()

    def forbidden(*args, **kwargs):
        pytest.fail("config-describe attempted a build, process launch, or file write")

    for name in ("setup", "_setup", "_run"):
        monkeypatch.setattr(setup, name, forbidden)
    monkeypatch.setattr(subprocess, "run", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    original_open = os.open

    def read_only_open(path, flags, *args, **kwargs):
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        return original_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as reads:
        reads.setattr(os, "open", read_only_open)
        reads.setattr(Path, "write_text", forbidden)
        reads.setattr(Path, "write_bytes", forbidden)
        assert invoke("--deployment", str(deployment)) == (
            1 if state in {"unavailable", "invalid-record"} else 0
        )
    output = capsys.readouterr()
    assert f"Project tools: {state}" in output.out
    assert "secret-credential" not in output.out + output.err
    assert "https://bad/" not in output.out + output.err
    assert (deployment / "manifest.json").read_bytes() == before
    assert sorted(path.name for path in deployment.iterdir()) == ["manifest.json"]
    assert not (tmp_path / "no-home").exists()
    if state == "invalid-record":
        assert not calls
    else:
        assert "repository: owner/repo" in output.out
        assert "branch: release/tools" in output.out
    if state not in {"invalid-record", "unavailable"}:
        old_commit = "unrecorded" if case.startswith("legacy") else "a" * 40
        assert f"commits: {old_commit} -> {'c' * 40}" in output.out
        old_hash = "unrecorded" if case.startswith("legacy") else old["sha256"] or "absent"
        new_hash = "absent" if case in {"both-absent", "removed", "legacy-absent"} else (
            hashlib.sha256(b"version = 1\n").hexdigest()
        )
        assert f"sha256: {old_hash} -> {new_hash}" in output.out


@pytest.fixture
def grant_env(tmp_path, monkeypatch):
    now = datetime(2026, 11, 26, tzinfo=UTC)
    comments = {1: [
        ClaimRecord(1, i, "worker", now - timedelta(days=1)).to_comment() for i in range(1, 4)
    ], 2: [
        ClaimRecord(2, i, "worker", now - timedelta(days=1)).to_comment() for i in range(1, 4)
    ]}
    labels = {1: [], 2: []}
    locks, calls = {}, []

    def runner(args):
        calls.append(args)
        stdout = ""
        if args[1:3] == ["locks", "list"]:
            stdout = json.dumps({"locks": locks})
        elif args[1:3] == ["issue", "list"]:
            label = args[args.index("--label") + 1]
            stdout = json.dumps([{"id": issue_id} for issue_id, names in labels.items() if label in names])
        elif args[1:3] == ["issue", "show"]:
            issue_id = int(args[3])
            stdout = json.dumps({"labels": labels[issue_id], "comments": comments[issue_id]})
        elif args[1:3] == ["issue", "comment"]:
            comments[int(args[3])].append(args[4])
        return subprocess.CompletedProcess(args, 0, stdout, "")

    from mimir_cultivate.worklink import control
    monkeypatch.setattr(control, "_runner", lambda home: runner)
    monkeypatch.setenv("MIMIR_PLUGINS", "cultivate")
    claims = ChainlinkClaims(agent_id="operator", home_path=tmp_path, runner=runner, clock=lambda: now)
    return claims, comments, labels, locks, calls


def grant_cli(home, issue=1, reason="Infrastructure fault"):
    return commands._grant_attempt(argparse.Namespace(home=home, issue_id=issue, reason=reason))


@pytest.fixture
def stopped_factory(tmp_path):
    return FactoryRunRecord(
        run_id="chainlink-1", issue_id=1, attempt=3, repository="owner/repo",
        base_ref="main", branch="feature/epic", launcher="/fixture/factory.js",
        sandbox=str(tmp_path / ".factory-sandboxes/chainlink-1"), session=None,
        handle=None, children_reaped=True, status=None, observed_at=None, controller_phase="parked",
    )


@pytest.mark.parametrize("archived", [False, True], ids=["dead", "archived"])
def test_grant_attempt_admits_next_epic_claim(tmp_path, grant_env, stopped_factory, archived):
    claims, comments, labels, _, calls = grant_env
    labels[1] = [WORKLINK_EPIC_LABEL, "worklink:blocked"]
    path = save_factory_record(tmp_path, stopped_factory)
    if archived:
        archive = factory_record_archive_dir(tmp_path)
        archive.mkdir(mode=0o700)
        path = path.rename(archive / "chainlink-1-attempt-3.json")
    record_before_grant = path.read_bytes()
    state_dir = dispatch_failure_state_dir(tmp_path)
    incident = record_failure(
        state_dir, issue_id=1, attempt=3, exit_status=1, error="Infrastructure fault", log_path=None,
    )

    assert grant_cli(tmp_path) == 0

    comment = comments[1][-1]
    assert comment.startswith(ATTEMPT_GRANT_PREFIX)
    grant = json.loads(comment[len(ATTEMPT_GRANT_PREFIX):])
    assert grant["attempt"] == 4
    assert grant["attempts"] == [4]
    assert grant["reason"] == "Infrastructure fault"
    saved = json.loads((tmp_path / "state/worklink/attempt-grants/1.json").read_text())
    assert saved == grant
    events = [json.loads(line) for line in (tmp_path / "logs/events.jsonl").read_text().splitlines()]
    granted, = [event for event in events if event["type"] == "worklink_attempt_granted"]
    assert all(granted[key] == value for key, value in grant.items())
    assert {tuple(argv[1:3]) for argv in calls} == {
        ("locks", "list"), ("issue", "show"), ("issue", "comment"),
    }
    assert labels[1] == [WORKLINK_EPIC_LABEL, "worklink:blocked"]
    assert current_failure_record(state_dir, 1) == incident
    assert path.read_bytes() == record_before_grant
    assert grant_cli(tmp_path) == 1  # The next attempt is already covered.

    # Re-arm explicitly, then exercise the same claim admission used by epic dispatch.
    clear_operator_incident(state_dir, 1, reason="Infrastructure fault resolved")
    labels[1] = [WORKLINK_EPIC_LABEL, "worklink:ready"]
    result = claims.claim_issue(1, comments[1], max_active_locks=1, active_label=WORKLINK_EPIC_LABEL)
    assert result.claimed and result.record.attempt == 4
    claims.release_issue(1)
    assert claims.claim_issue(1, comments[1], active_label=WORKLINK_EPIC_LABEL).attempts_exhausted


@pytest.mark.parametrize(("condition", "message"), [
    ("in-progress", "non-running leaf"),
    ("configured-lock", "active claim"),
    ("live-controller", "live controller"),
    ("unverifiable-daemon", "run liveness is unknown"),
    ("unverifiable-pid", "run liveness is unknown"),
])
def test_grant_attempt_refuses_active_or_unverifiable_epic(
    tmp_path, grant_env, stopped_factory, monkeypatch, capsys, condition, message,
):
    _, comments, labels, locks, _ = grant_env
    labels[1].append(WORKLINK_EPIC_LABEL)
    record = stopped_factory
    if condition == "in-progress":
        labels[1].append("worklink:in-progress")
    elif condition == "configured-lock":
        monkeypatch.setenv("MIMIR_WORKLINK_AGENT_ID", "cultivate-worklink")
        locks["1"] = {"issue_id": 1, "agent_id": "cultivate-worklink"}
    elif condition == "unverifiable-daemon":
        record = replace(
            record, children_reaped=False, session="ses_epic", opencode_session_id="ses_epic",
            handle=LaunchHandle(
                "opencode_daemon", "ses_epic", opencode_session_id="ses_epic",
                launch_generation="fixture-generation",
            ),
        )
    elif condition == "unverifiable-pid":
        # Missing PID alone is only accepted for the legacy leaf cleanup path.
        record = replace(record, handle=LaunchHandle("local_subprocess", str(2**30)))
    save_factory_record(tmp_path, record)
    lease = factory_issue_resource_lock(tmp_path, 1) if condition == "live-controller" else nullcontext(True)
    with lease as acquired:
        assert acquired
        assert grant_cli(tmp_path) == 1
    assert message in capsys.readouterr().err
    assert not any(comment.startswith(ATTEMPT_GRANT_PREFIX) for comment in comments[1])
    assert not (tmp_path / "state/worklink/attempt-grants/1.json").exists()


def test_grant_attempt_exhausted_once_accumulates_scoped_and_audited(tmp_path, grant_env):
    claims, comments, _, _, _ = grant_env
    assert grant_cli(tmp_path) == 0
    grant = json.loads(next(c for c in comments[1] if c.startswith(ATTEMPT_GRANT_PREFIX))[len(ATTEMPT_GRANT_PREFIX):])
    events = [json.loads(line) for line in (tmp_path / "logs/events.jsonl").read_text().splitlines()]
    assert any(e["type"] == "worklink_attempt_granted" and all(e[k] == v for k, v in grant.items()) for e in events)
    assert grant["reason"] == "Infrastructure fault"
    assert grant_cli(tmp_path) == 1  # Cannot stockpile while the granted attempt remains.
    # A new reader sees the durable credit, but another leaf remains exhausted.
    assert claims.max_attempts == 3
    assert claims.claim_issue(2, comments[2]).attempts_exhausted
    stale_comments = list(comments[1])
    result = claims.claim_issue(1, comments[1])
    assert result.claimed and result.record.attempt == 4
    assert result.record.budget_attempt == 4
    assert claims.claim_issue(1, stale_comments).attempts_exhausted
    assert claims.claim_issue(1, comments[1]).attempts_exhausted
    assert grant_cli(tmp_path, reason="Another infrastructure fault") == 0
    assert claims.claim_issue(1, comments[1]).claimed
    assert claims.claim_issue(1, comments[1]).attempts_exhausted
    saved = json.loads((tmp_path / "state/worklink/attempt-grants/1.json").read_text())
    assert saved["attempts"] == [4, 5]
    assert WorklinkConfig.load(tmp_path / "worklink.yaml").defaults.max_claim_attempts == 3


def test_grant_attempt_refuses_with_attempts_left(tmp_path, grant_env, capsys):
    _, comments, _, _, _ = grant_env
    comments[1].pop()
    assert grant_cli(tmp_path) == 1
    assert "attempts left" in capsys.readouterr().err
    assert not (tmp_path / "state/worklink/attempt-grants/1.json").exists()
    assert not any(c.startswith(ATTEMPT_GRANT_PREFIX) for c in comments[1])


def test_grant_attempt_history_already_over_limit(tmp_path, grant_env):
    claims, comments, _, _, _ = grant_env
    comments[1].append(ClaimRecord(1, 4, "worker", claims.clock()).to_comment())
    assert grant_cli(tmp_path) == 0
    assert claims.claim_issue(1, comments[1]).claimed
    assert claims.claim_issue(1, comments[1]).attempts_exhausted


def test_grant_attempt_cli_dispatch(tmp_path, grant_env, capsys):
    with pytest.raises(SystemExit) as exc:
        main(["worklink", "grant-attempt", "1", "--reason", "Infrastructure fault", "--home", str(tmp_path)])
    assert exc.value.code == 0
    assert "one extra attempt granted" in capsys.readouterr().out


def test_grant_attempt_requires_operator_storage_and_audit(tmp_path, grant_env):
    claims, _, _, _, _ = grant_env
    with pytest.raises(ValueError, match="durable event logger"):
        claims.grant_attempt(1, reason="fault")
    claims.event_logger = lambda *args, **kwargs: None
    claims.home_path = None
    with pytest.raises(ValueError, match="operator home"):
        claims.grant_attempt(1, reason="fault")


def test_grant_attempt_invalid_issue_id(tmp_path, grant_env):
    assert grant_cli(tmp_path, issue=0) == 1


@pytest.mark.parametrize("reason", ["", " \n "])
def test_grant_attempt_requires_reason(tmp_path, grant_env, reason):
    assert grant_cli(tmp_path, reason=reason) == 1
    assert not (tmp_path / "state/worklink/attempt-grants/1.json").exists()


def test_grant_attempt_refuses_running_leaf(tmp_path, grant_env):
    _, _, labels, _, _ = grant_env
    labels[1].append("worklink:in-progress")
    assert grant_cli(tmp_path) == 1


def test_grant_attempt_allows_legacy_dead_factory_record_for_plain_leaf(tmp_path, grant_env, stopped_factory):
    save_factory_record(
        tmp_path, replace(stopped_factory, handle=LaunchHandle("local_subprocess", str(2**30))),
    )
    assert grant_cli(tmp_path) == 0


def test_grant_attempt_refuses_active_claim(tmp_path, grant_env):
    _, _, _, locks, _ = grant_env
    locks["1"] = {"issue_id": 1, "agent_id": "worker"}
    assert grant_cli(tmp_path) == 1


def test_grant_attempt_refuses_live_controller(tmp_path, grant_env):
    with factory_issue_resource_lock(tmp_path, 1) as acquired:
        assert acquired
        assert grant_cli(tmp_path) == 1


def test_grant_attempt_uses_effective_overlay_limit(tmp_path, grant_env):
    write_config(tmp_path, {"defaults": {"max_claim_attempts": 4}})
    assert grant_cli(tmp_path) == 1


@pytest.mark.parametrize("target", ["comments", "labels", "locks", "comment", "event"])
def test_grant_attempt_audit_and_reads_fail_closed(tmp_path, grant_env, monkeypatch, target):
    claims, comments, _, _, _ = grant_env
    from mimir_cultivate.worklink import control
    original = claims.runner
    shows = 0

    def runner(args):
        nonlocal shows
        fail = False
        if args[1:3] == ["issue", "show"]:
            shows += 1
            fail = (target == "comments" and shows == 1) or (target == "labels" and shows == 2)
        fail |= target == "locks" and args[1:3] == ["locks", "list"]
        fail |= target == "comment" and args[1:3] == ["issue", "comment"]
        return subprocess.CompletedProcess(args, 1, "", "unavailable") if fail else original(args)

    def event_failed(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(control, "_runner", lambda home: runner)
    if target == "event":
        monkeypatch.setattr(commands, "log_durable_event_sync", event_failed)
    assert grant_cli(tmp_path) == 1
    assert not (tmp_path / "state/worklink/attempt-grants/1.json").exists()
    assert claims.attempts_used(comments[1]) == 3


def test_grant_attempt_comment_alone_has_no_authority(tmp_path, grant_env):
    claims, comments, _, _, _ = grant_env
    comments[1].append(ATTEMPT_GRANT_PREFIX + json.dumps({"issue_id": 1, "count": 100}))
    assert claims.claim_issue(1, comments[1]).attempts_exhausted


def test_grant_attempt_no_home_has_no_credit(grant_env):
    claims, comments, _, _, _ = grant_env
    claims.home_path = None
    assert claims.claim_issue(1, comments[1]).attempts_exhausted


def test_grant_attempt_claim_refresh_fails_closed(tmp_path, grant_env):
    claims, comments, _, _, calls = grant_env
    assert grant_cli(tmp_path) == 0
    original = claims.runner

    def runner(args):
        if args[1:3] == ["issue", "show"]:
            return subprocess.CompletedProcess(args, 1, "", "history unavailable")
        return original(args)

    claims.runner = runner
    with pytest.raises(RuntimeError, match="reading comments"):
        claims.claim_issue(1, list(comments[1]))
    assert ["chainlink", "locks", "release", "1"] in calls


def test_grant_attempt_reset_does_not_reuse_old_credit(tmp_path, grant_env):
    claims, comments, _, _, _ = grant_env
    assert grant_cli(tmp_path) == 0
    comments[1].append('WORKLINK_CLAIM_RESET {"reason":"new generation"}')
    for _ in range(3):
        assert claims.claim_issue(1, comments[1]).claimed
    assert claims.claim_issue(1, comments[1]).attempts_exhausted


@pytest.mark.parametrize("change", [
    {"issue_id": 2}, {"issue_id": True}, {"generation": -1}, {"generation": True},
    {"attempts": -1}, {"attempts": [True]}, {"attempts": [0]},
])
def test_grant_attempt_invalid_record_fails_closed(tmp_path, grant_env, change):
    claims, comments, _, _, _ = grant_env
    path = tmp_path / "state/worklink/attempt-grants/1.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"issue_id": 1, "generation": 0, "attempts": [4], **change}))
    with pytest.raises(ValueError, match="attempt grant record"):
        claims.claim_issue(1, comments[1])


def test_grant_attempt_parser_requires_reason(tmp_path):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    commands.add_argparse(sub)
    with pytest.raises(SystemExit):
        parser.parse_args(["worklink", "grant-attempt", "1"])
