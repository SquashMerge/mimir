"""Offline contract tests for the Cultivate operator installer."""

from __future__ import annotations

import argparse
import base64
import contextlib
from contextlib import redirect_stdout
import functools
import io
import hashlib
import json
import logging
import os
import re
import shutil
import shlex
import signal
import socket
import tomllib
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

import pytest
import yaml

from mimir_cultivate import setup as installer
from tests.timing import HANG_GUARD_SECONDS, SUBPROCESS_HANG_GUARD_SECONDS


SHA = "a" * 40
VERSION = "1.0.0rc2"
REAL_SECRET = installer._secret
REAL_FIELD = installer._field
REAL_PROVISION_SAGA = installer._provision_saga


OLD_WORKSPACE_INIT = (
    "&& chown -R 1001:1001 /workspace /home/mimir/agent /home/mimir/.cache "
)
SAFE_WORKSPACE_INIT = (
    "&& find /workspace -path /workspace/.worklink -prune -o -exec chown -h 1001:1001 {} + "
    "&& chown -h 1001:1001 /workspace/.worklink "
    "&& chown -R 1001:1001 /home/mimir/agent /home/mimir/.cache "
    "&& chmod 0755 /workspace /workspace/pr-leases /workspace/worklink "
)


def _previous_workspace_init(command):
    """Authorize only the reviewed init change in historical byte oracles."""
    assert command.count(SAFE_WORKSPACE_INIT) == 1
    return command.replace(SAFE_WORKSPACE_INIT, OLD_WORKSPACE_INIT)


def snapshot_response(url, files=None, *, sha=SHA, modes=None):
    """Serve a complete immutable Git inventory for setup's offline boundary."""
    files = files or {}
    modes = modes or {}
    tree_sha = "b" * 40
    if re.fullmatch(r"/repos/[^/]+/[^/]+", urlsplit(url).path):
        return 200, {"permissions": {"push": True}, "default_branch": "main"}
    if "/git/ref/heads/" in url:
        branch = unquote(url.split("/git/ref/heads/", 1)[1])
        return 200, {"ref": "refs/heads/" + branch,
                     "object": {"sha": sha, "type": "commit"}}
    if "/git/commits/" in url:
        assert url.endswith("/git/commits/" + sha)
        return 200, {"sha": sha, "tree": {"sha": tree_sha}}
    blobs = {}
    entries = {}
    for path, text in files.items():
        content = text.encode()
        digest = hashlib.sha1(b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest()
        blobs[digest] = content
        entries[path] = {"path": path, "type": "blob", "mode": modes.get(path, "100644"),
                         "size": len(content), "sha": digest}
        for parent in Path(path).parents:
            if parent.as_posix() != ".":
                name = parent.as_posix()
                entries[name] = {"path": name, "type": "tree", "mode": "040000", "sha": "c" * 40}
    if "/git/trees/" in url:
        assert url.endswith("/git/trees/" + tree_sha + "?recursive=1")
        return 200, {"sha": tree_sha, "truncated": False, "tree": list(entries.values())}
    if "/git/blobs/" in url:
        digest = url.rsplit("/", 1)[1]
        content = blobs[digest]
        return 200, {"sha": digest, "size": len(content), "encoding": "base64",
                     "content": base64.b64encode(content).decode()}
    return None


@pytest.mark.parametrize("provider", ["codex-plus", "openai", "anthropic"])
def test_legacy_setup_renderer_bytes_and_modes(setup_environment, monkeypatch, provider):
    """The oracle was captured before the subscription-route renderer changes."""
    from mimir.scaffold_docker import render_dockerfile
    from mimir.plugin_dockerfile import select_plugins

    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = provider + ":model"
    args.saga_model_spec = provider + ":model"
    args.no_start = True
    args.platform = "linux/amd64"
    monkeypatch.setattr(installer.sys, "executable", "/usr/bin/python3")
    secret = "-".join(("runtime", "legacy", "credential"))
    monkeypatch.setattr(installer, "_secret", lambda *a, **kw: secret)
    monkeypatch.setattr(installer.secrets, "token_urlsafe", lambda size: secret)
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert "worklink_toolchain" not in manifest
    actual = {}
    for path in sorted(deploy.rglob("*")):
        if path.is_file():
            actual[path.relative_to(deploy).as_posix()] = {
                "text": path.read_text().replace(secret, "<runtime-secret>"),
                "mode": path.stat().st_mode & 0o777,
            }
    actual["scaffold-workspace"] = {
        "text": render_dockerfile([], plugins=select_plugins(enable="cultivate")), "mode": 0o644,
    }
    actual["scaffold-pypi"] = {"text": render_dockerfile([], mode="pypi"), "mode": 0o644}
    fixture = Path(__file__).resolve().parents[3] / "tests/fixtures/cultivate_setup_legacy" / provider / "files.json"
    expected = json.loads(fixture.read_text())
    # Main #2152 persists the optional lock timeout even when sharing is off.
    # Keep the historical oracle intact and authorize only that exact addition;
    # every other generated byte and mode remains checked against the capture.
    anchor = '  "heavy_lock_dir": null,\n'
    assert expected["manifest.json"]["text"].count(anchor) == 1
    expected["manifest.json"]["text"] = expected["manifest.json"]["text"].replace(
        anchor, anchor + '  "heavy_lock_timeout": null,\n')
    # #2181 moves the factory pin; authorize exactly that one rendered line.
    from mimir_cultivate.worklink.backends.feature_factory import FACTORY_VERSION
    pinned = "\nARG FACTORY_VERSION=0.14.1\n"
    assert expected["scaffold-workspace"]["text"].count(pinned) == 1
    expected["scaffold-workspace"]["text"] = expected["scaffold-workspace"]["text"].replace(
        pinned, f"\nARG FACTORY_VERSION={FACTORY_VERSION}\n")
    # Authorize only the browser-cache addition to the legacy Compose oracle.
    compose = yaml.safe_load(expected["compose.yml"]["text"])
    agent_env = compose["services"]["agent"]["environment"]
    agent_env["MIMIR_SHELL_PASS_ENV"] = "PLAYWRIGHT_BROWSERS_PATH"
    for service in ("agent", "init"):
        mounts = compose["services"][service]["volumes"]
        mounts.insert(mounts.index("worklink-daemon:/var/lib/mimir-worklink/daemon") + 1,
                      "playwright:/var/cache/mimir-playwright")
    compose["services"]["init"]["command"][0] = compose["services"]["init"]["command"][0].replace(
        "&& chmod 0755 /workspace/.worklink",
        "&& chmod 0755 /workspace/.worklink"
        " && install -d -o worklink -g worklink -m 0700 /var/cache/mimir-playwright")
    assert compose["services"]["init"]["command"][0].count(OLD_WORKSPACE_INIT) == 1
    compose["services"]["init"]["command"][0] = compose["services"]["init"]["command"][0].replace(
        OLD_WORKSPACE_INIT, SAFE_WORKSPACE_INIT)
    compose["volumes"]["playwright"] = None
    old_digest = hashlib.sha256(expected["compose.yml"]["text"].encode()).hexdigest()
    header = expected["compose.yml"]["text"].split("services:\n", 1)[0]
    expected["compose.yml"]["text"] = header + yaml.safe_dump(compose, sort_keys=False)
    new_digest = hashlib.sha256(expected["compose.yml"]["text"].encode()).hexdigest()
    expected["manifest.json"]["text"] = expected["manifest.json"]["text"].replace(old_digest, new_digest)
    # #2247 adds only Rust suite provisioning; preserve the historical oracle.
    provision = expected["provision.py"]["text"]
    provision = provision.replace(
        "from mimir_cultivate.setup import _provision_saga, _provision_worklink\n",
        "from mimir_cultivate.setup import _provision_saga, _provision_worklink, _saga_settings, "
        "rust_focused_test_suites\n").replace("import subprocess\n", "import subprocess\nimport tomllib\n")
    anchor = "old = next((r for r in rows if r.get('slug') == m['slug']), None)\n"
    assert provision.count(anchor) == 1
    provision = provision.replace(anchor, anchor + (
        "if m.get('toolchain') == 'rust' and (old is None or 'test_suites' not in old):\n"
        "    entry['test_suites'] = rust_focused_test_suites(\n"
        "        sccache=m.get('sccache', True), sccache_cache_size=m.get('sccache_cache_size', '20G'))\n"))
    # A failed provisioning leaves saga.toml as the restarted agent needs it.
    # Every refusal now comes before the first change to saga.toml, skills or identities.
    def cut(start, end):
        nonlocal provision
        part = provision[provision.index(start):provision.index(end)]
        provision = provision.replace(part, "")
        return part
    cut("changed = _provision_saga(", "repo = Path('/workspace')")
    owner = cut("identities = home / 'state'", "if person is None:\n    add_identity_alias(")
    symlink = cut("key_file = home", "if key_file.exists() and not m['rotate']:")
    kept = cut("if key_file.exists() and not m['rotate']:", "    from mimir.identities_populator import _default_web_key")
    provision = provision.replace("    from mimir.identities_populator import _default_web_key",
                                  "if new_key:\n    from mimir.identities_populator import _default_web_key")
    refusals = owner + symlink + "new_key = m['rotate'] or not key_file.exists()\n" + kept.replace(
        "if key_file.exists() and not m['rotate']:", "if not new_key:").removesuffix("else:\n")
    saga = installer._PROVISION[installer._PROVISION.index("# Up to here the previous agent"):]
    saga = saga[:saga.index("for skill, state in skills:")]
    anchor = "for skill, state in skills:\n    if state == 'not installed':"
    assert provision.count(anchor) == 1
    provision = provision.replace(anchor, refusals + saga + anchor)
    provision = provision.replace(
        "optional = {'worklink_base', 'review_tests', 'auto_review', 'worklink_gate', 'quick_gate_command'}",
        "optional = {'worklink_base', 'review_tests', 'auto_review', 'worklink_gate', 'quick_gate_command', 'test_suites'}")
    expected["provision.py"]["text"] = provision
    expected["manifest.json"]["text"] = expected["manifest.json"]["text"].replace(
        '"previous_saga_model_spec": null', '"saga_model_history": []')
    manifest = json.loads(expected["manifest.json"]["text"])
    # Match the new field's insertion position without relaxing the byte oracle.
    pairs = list(manifest.items())
    pairs.insert(next(i for i, (key, _) in enumerate(pairs) if key == "auto_review"),
                 ("project_tools", {"version": 1, "path": ".mimir/tools.toml",
                                    "repository": "org/repo", "branch": "main",
                                    "commit": SHA, "sha256": None, "tools": []}))
    manifest = dict(pairs)
    # Factory epics now default on; authorize only the env and manifest additions.
    anchor = "MIMIR_MODEL_SPEC=" + provider + ":model\n"
    assert expected["compose.env"]["text"].count(anchor) == 1
    expected["compose.env"]["text"] = expected["compose.env"]["text"].replace(
        anchor, anchor + "MIMIR_FACTORY_EPICS_ENABLED=1\n")
    auto_review_index = list(manifest).index("auto_review") + 1
    items = list(manifest.items())
    items.insert(auto_review_index, ("factory_epics", True))
    manifest = dict(items)
    manifest["generated_sha256"]["provision.py"] = hashlib.sha256(provision.encode()).hexdigest()
    # Only the one-shot provisioning service receives the cache export.
    expected["compose.provision.yml"]["text"] += (
        "    environment:\n      PLAYWRIGHT_BROWSERS_PATH: /var/cache/mimir-playwright\n"
    )
    manifest["generated_sha256"]["compose.provision.yml"] = hashlib.sha256(
        expected["compose.provision.yml"]["text"].encode()).hexdigest()
    expected["manifest.json"]["text"] = json.dumps(manifest, indent=2) + "\n"
    # Factory publication now defaults to the bot login; no other env changes.
    anchor = "MIMIR_GITHUB_SELF_LOGIN=bot\n"
    assert expected["compose.env"]["text"].count(anchor) == 1
    expected["compose.env"]["text"] = expected["compose.env"]["text"].replace(
        anchor, anchor + "MIMIR_FACTORY_PUBLISHING_IDENTITY=bot\n")
    import difflib
    differences = []
    for name in sorted(actual.keys() | expected.keys()):
        if actual.get(name) == expected.get(name):
            continue
        if name not in actual or name not in expected:
            differences.append(f"{name}: missing from actual or expected")
            continue
        if actual[name]["mode"] != expected[name]["mode"]:
            differences.append(f"{name}: mode {actual[name]['mode']} != {expected[name]['mode']}")
        differences.extend(list(difflib.unified_diff(
            expected[name]["text"].splitlines(), actual[name]["text"].splitlines(),
            fromfile=f"expected/{name}", tofile=f"actual/{name}", n=2))[:80])
    if actual != expected:
        pytest.fail("\n".join(differences), pytrace=False)


@pytest.mark.parametrize("source", ["file", "stdin", "prompt"])
def test_claude_oauth_inputs_are_private_and_explicit(tmp_path, monkeypatch, capsys, source):
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    secret = "-".join(("subscription", "runtime", "credential"))
    argv = ["cultivate", "setup"]
    if source == "file":
        path = tmp_path / "oauth"
        path.write_text(secret)
        path.chmod(0o600)
        argv += ["--claude-token-file", str(path)]
    elif source == "stdin":
        argv += ["--claude-token-stdin"]
        monkeypatch.setattr(installer.sys, "stdin", io.StringIO(secret + "\n"))
    else:
        monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
        monkeypatch.setattr(installer.getpass, "getpass", lambda prompt: secret)
    args = parser.parse_args(argv)
    assert installer._claude_token(args) == secret
    assert secret not in capsys.readouterr().out
    with pytest.raises(SystemExit):
        parser.parse_args(["cultivate", "setup", "--claude-token-file", "unused", "--claude-token-stdin"])


def test_claude_oauth_never_falls_back_to_api_keys_or_login(monkeypatch):
    monkeypatch.setattr(installer.sys, "stdin", io.StringIO(""))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "-".join(("runtime", "paid", "key")))
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "-".join(("runtime", "ambient", "token")))
    monkeypatch.setenv("MIMIR_CULTIVATE_CLAUDE_TOKEN", "-".join(("runtime", "installer", "token")))
    with pytest.raises(installer.SetupError, match="claude setup-token.*--claude-token-file"):
        installer._claude_token(argparse.Namespace())


def test_claude_token_private_file_required(tmp_path):
    path = tmp_path / "oauth"
    path.write_text("-".join(("runtime", "credential")))
    path.chmod(0o644)
    with pytest.raises(installer.SetupError, match="mode 600"):
        installer._claude_token(argparse.Namespace(claude_token_file=str(path)))


@pytest.mark.parametrize("requested", ["openai:model", "codex-plus:model"])
@pytest.mark.parametrize("source", ["flag", "env"])
def test_claude_builders_refuse_another_provider_before_secrets_license_or_effects(
        tmp_path, monkeypatch, requested, source):
    deploy = tmp_path / "deployment"
    deploy.mkdir()
    manifest = {"mimir_install_mode": "pypi", "worklink_toolchain": installer._worklink_toolchain()}
    (deploy / "manifest.json").write_text(json.dumps(manifest))
    before = (deploy / "manifest.json").read_bytes()
    for name in ("_license_gate", "_secret", "resolve_release", "_env"):
        monkeypatch.setattr(installer, name, lambda *a, **kw: pytest.fail("effect before route refusal"))
    monkeypatch.delenv("MIMIR_CULTIVATE_DEPLOY", raising=False)
    args = argparse.Namespace(model_spec=requested, force=True)
    if source == "flag":
        args.deploy = str(deploy)
    else:
        monkeypatch.setenv("MIMIR_CULTIVATE_DEPLOY", str(deploy))
    with pytest.raises(installer.SetupError, match="fresh --deploy"):
        installer.setup(args, request=lambda *a: pytest.fail("network"),
                        run=lambda *a, **kw: pytest.fail("command"))
    assert list(deploy.iterdir()) == [deploy / "manifest.json"]
    assert (deploy / "manifest.json").read_bytes() == before


@pytest.mark.parametrize("requested", ["openai:model", "codex-plus:model"])
def test_interactive_claude_builders_refuse_another_provider_before_license_receipt(tmp_path, monkeypatch, requested):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MIMIR_CULTIVATE_DEPLOY", raising=False)
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    deploy = tmp_path / "selected"
    deploy.mkdir()
    manifest = {"mimir_install_mode": "pypi", "worklink_toolchain": installer._worklink_toolchain()}
    (deploy / "manifest.json").write_text(json.dumps(manifest))
    prompts = []

    def prompt(text):
        prompts.append(text)
        assert text.startswith("Deploy ")
        return str(deploy / ".." / "selected")

    monkeypatch.setattr("builtins.input", prompt)
    monkeypatch.setattr(installer, "_installed_license", lambda: (b"offline license", "1.2.3"))
    for name in ("_write", "_secret", "resolve_release", "_env"):
        monkeypatch.setattr(installer, name, lambda *a, **kw: pytest.fail("effect before route refusal"))
    before = {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    with pytest.raises(installer.SetupError, match="fresh --deploy"):
        installer.setup(argparse.Namespace(model_spec=requested, accept_license=True),
                        request=lambda *a: pytest.fail("network"),
                        run=lambda *a, **kw: pytest.fail("command"))
    assert len(prompts) == 1
    assert before == {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}


def test_interactive_fresh_target_ignores_unselected_default_manifest(setup_environment, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    args.otlp_endpoint = "none"
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MIMIR_CULTIVATE_DEPLOY", raising=False)
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    default = tmp_path / "cultivate-agent"
    default.mkdir()
    manifest = default / "manifest.json"
    manifest.write_text(json.dumps({"worklink_toolchain": installer._worklink_toolchain()}))
    before = manifest.read_bytes()
    fixture_field = installer._field
    monkeypatch.setattr(installer, "_field", lambda args, name, *a, **kw:
                        (REAL_FIELD if name == "deploy" else fixture_field)(args, name, *a, **kw))
    prompts = []

    def prompt(text):
        prompts.append(text)
        assert text.startswith("Deploy ")
        return str(tmp_path / "unused" / ".." / deploy.name)

    monkeypatch.setattr("builtins.input", prompt)
    invoke()
    assert len(prompts) == 1
    assert (deploy / "manifest.json").is_file()
    assert "worklink_toolchain" not in json.loads((deploy / "manifest.json").read_text())
    assert manifest.read_bytes() == before
    assert list(default.iterdir()) == [manifest]


def test_claude_setup_selects_subscription_toolchain_and_no_daemon(
        setup_environment, tmp_path, monkeypatch, capsys, caplog):
    deploy, args, state, calls, invoke = setup_environment
    args.deploy = str(deploy)
    args.model_spec = "claude-code:sonnet"
    args.saga_model_spec = "claude-code:sonnet:low"
    args.embedding = "local"
    args.platform = "linux/amd64"
    secret = "-".join(("runtime", "subscription", "oauth"))
    path = tmp_path / "oauth"
    path.write_text(secret)
    path.chmod(0o600)
    args.claude_token_file = str(path)
    monkeypatch.setattr(installer, "_secret", lambda a, name, *rest, **kw:
                        REAL_SECRET(a, name, *rest, **kw) if name == "claude_token" else "secret")
    monkeypatch.setattr(installer, "_require_codex_login", lambda *a: pytest.fail("Codex gate"))
    monkeypatch.setattr(installer, "_verify_opencode_daemon", lambda *a, **kw: pytest.fail("daemon gate"))
    invoke()
    env = (deploy / "compose.env").read_text()
    assert "CLAUDE_CODE_OAUTH_TOKEN=" + secret + "\n" in env
    assert "ANTHROPIC_API_KEY" not in env
    assert (deploy / "compose.env").stat().st_mode & 0o777 == 0o600
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["worklink_toolchain"] == installer._worklink_toolchain()
    compose = yaml.safe_load((deploy / "compose.yml").read_text())
    environment = compose["services"]["agent"]["environment"]
    assert environment["MIMIR_ENABLE_CLAUDE_CODE"] == "1"
    assert environment["MIMIR_WORKLINK_HOST"] == "claude_code"
    assert "/claude-code-feature-factory/vendor/" in environment["MIMIR_FACTORY_ENTRYPOINT"]
    build = (deploy / "build.sh").read_text()
    for flag in ("MIMIR_WORKLINK_HOST=claude_code", "MIMIR_ENABLE_CLAUDE_CODE=1", "MIMIR_ENABLE_OPENCODE=0"):
        assert flag in build
    assert "MIMIR_ENABLE_OPENCODE=1" not in build
    assert "MIMIR_EXTRAS=claude-code,local-embeddings,mcp" in build
    assert (deploy / "build_context.py").read_text() == installer._build_context_helper("claude_code")
    assert "model_spec=os.environ['MIMIR_MODEL_SPEC']" in (deploy / "provision.py").read_text()
    # A same-route model update also strips duplicated, obsolete paid credentials.
    with (deploy / "compose.env").open("a") as out:
        out.write("ANTHROPIC_API_KEY=obsolete\nANTHROPIC_API_KEY=duplicate\n")
    args.model_spec = "claude-code:opus"
    invoke()
    assert "MIMIR_MODEL_SPEC=claude-code:opus" in (deploy / "compose.env").read_text()
    assert "ANTHROPIC_API_KEY" not in (deploy / "compose.env").read_text()
    for file in deploy.rglob("*"):
        if file.is_file() and file.name != "compose.env":
            assert secret not in file.read_text(errors="replace")
    output = capsys.readouterr()
    assert secret not in output.out + output.err + caplog.text + repr(calls)


@pytest.fixture
def codex_deployment(setup_environment, tmp_path, monkeypatch):
    """A running deployment with OpenCode builders on the agent's Codex login."""
    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = "codex-plus:gpt-builders"
    args.saga_model_spec = "codex-plus:gpt-5.6-luna:low"
    args.embedding = "local"
    args.no_start = True
    invoke()
    _fixture_codex_login(deploy)
    args.no_start = False
    invoke()
    path = tmp_path / "oauth"
    path.write_text("-".join(("runtime", "subscription", "oauth")))
    path.chmod(0o600)
    monkeypatch.setattr(installer, "_secret", lambda a, name, *rest, **kw:
                        REAL_SECRET(a, name, *rest, **kw) if name == "claude_token" else "secret")

    def context(destination, **kwargs):
        # Only builders on Claude Code change the image's service files.
        assert "worklink_host" not in kwargs
        script = destination / "plugins/cultivate/mimir_cultivate/docker/base.sh"
        script.parent.mkdir(parents=True)
        script.write_text(state.get("base_script") or
                          (Path(installer.__file__).parent / "docker/base.sh").read_text())
    monkeypatch.setattr("mimir.plugin_dockerfile.build_pypi_context", context)
    calls.clear()

    def switch(model, *, token=None, saga="codex-plus:gpt-5.6-luna:low", version=None):
        args.model_spec, args.saga_model_spec, args.claude_token_file = model, saga, token
        args.mimir_version = version
        invoke()

    return deploy, path, calls, switch


def _generated(deploy):
    return {p.relative_to(deploy).as_posix(): p.read_text() for p in deploy.rglob("*") if p.is_file()}


def _env_file(deploy):
    return dict(line.split("=", 1) for line in (deploy / "compose.env").read_text().splitlines())


def _runtime_env(deploy):
    """What the container sees: compose.env, overridden by the Compose environment."""
    agent = yaml.safe_load((deploy / "compose.yml").read_text())["services"]["agent"]
    return {**_env_file(deploy), **agent["environment"]}


@pytest.mark.parametrize("saga", ["codex-plus:gpt-5.6-luna:low", "claude-code:sonnet:low"])
def test_opencode_deployment_switches_its_agent_to_claude_and_back(codex_deployment, capsys, saga):
    from mimir_cultivate.opencode import resolve_daemon_model

    deploy, token, calls, switch = codex_deployment
    before = _generated(deploy)
    builders = {"providerID": "openai", "id": "gpt-builders"}
    assert resolve_daemon_model(_runtime_env(deploy)) == builders
    capsys.readouterr()

    switch("claude-code:sonnet", token=str(token), saga=saga)
    claude = _generated(deploy)
    output = capsys.readouterr().out
    assert "Worklink builders keep the model codex-plus:gpt-builders\n" in output
    # The builders keep their host, daemon, login, model and files.
    for name in ("provision.py", "build_context.py", "compose.provision.yml", "codex/auth.json", "owner-web-key"):
        assert claude[name] == before[name], name
    compose, old_compose = (yaml.safe_load(files["compose.yml"]) for files in (claude, before))
    assert compose["volumes"] == old_compose["volumes"]
    assert compose["services"]["agent"]["volumes"] == old_compose["services"]["agent"]["volumes"]
    environment = compose["services"]["agent"]["environment"]
    assert environment == {**old_compose["services"]["agent"]["environment"], "MIMIR_ENABLE_CLAUDE_CODE": "1",
                           "MIMIR_WORKLINK_MODEL_SPEC": "codex-plus:gpt-builders"}
    assert resolve_daemon_model(_runtime_env(deploy)) == builders
    probes = [argv[-1] for argv in calls]
    assert installer._CODEX_LOGIN_PROBE in probes and installer._OPENCODE_DAEMON_PROBE in probes
    # The agent gets its token, its CLI and its adapter.
    assert _env_file(deploy) == {**dict(line.split("=", 1) for line in before["compose.env"].splitlines()),
                                 "MIMIR_MODEL_SPEC": "claude-code:sonnet",
                                 "CLAUDE_CODE_OAUTH_TOKEN": token.read_text()}
    build = claude["build.sh"]
    assert "MIMIR_ENABLE_OPENCODE=1" in build and "MIMIR_ENABLE_CLAUDE_CODE=1" in build
    assert "MIMIR_WORKLINK_HOST" not in build
    assert "MIMIR_EXTRAS=claude-code,codex-plus,local-embeddings,mcp" in build
    # Neither variant can pick up the other one's image.
    old_manifest, manifest = json.loads(before["manifest.json"]), json.loads(claude["manifest.json"])
    assert "worklink_toolchain" not in manifest
    assert manifest["agent_toolchain"] == installer._agent_toolchain()
    assert manifest["layer_tag"] != old_manifest["layer_tag"]
    assert compose["services"]["agent"]["image"] == manifest["layer_tag"]
    root_tags = [argv[argv.index("-t") + 1] for argv in calls if argv[:2] == ["docker", "build"]]
    assert not any(tag in before["build.sh"] for tag in root_tags)
    assert "Previous agent image retained: " + old_manifest["layer_tag"] in output
    assert "rerun setup with the previous --model-spec" in output
    assert "Rollback (from" not in output and "Upgrading" not in output

    # Later runs need no token and keep the builders' model.
    switch("claude-code:opus", saga=saga)
    assert _env_file(deploy)["CLAUDE_CODE_OAUTH_TOKEN"] == token.read_text()
    assert _env_file(deploy)["MIMIR_MODEL_SPEC"] == "claude-code:opus"
    assert resolve_daemon_model(_runtime_env(deploy)) == builders

    capsys.readouterr()
    switch("codex-plus:gpt-builders")
    output = capsys.readouterr().out
    assert "rerun setup with the previous --model-spec" in output and "Rollback (from" not in output
    after = _generated(deploy)
    manifests = [json.loads(files.pop("manifest.json")) for files in (before, after)]
    for manifest in manifests:
        manifest.pop("saga_model_history")
    assert manifests[0] == manifests[1]
    assert after == before
    # The builders follow the agent's model again.
    switch("codex-plus:gpt-newer")
    assert resolve_daemon_model(_runtime_env(deploy)) == {"providerID": "openai", "id": "gpt-newer"}


def test_claude_agent_upgrade_keeps_the_image_rollback(codex_deployment, monkeypatch, capsys):
    deploy, token, calls, switch = codex_deployment
    switch("claude-code:sonnet", token=str(token))
    old = json.loads((deploy / "manifest.json").read_text())
    capsys.readouterr()
    # A newer setup pins another CLI; the old image is known by its own pin.
    monkeypatch.setattr(installer, "_CLAUDE_CLI", {"@anthropic-ai/claude-code": "9.9.9"})
    switch("claude-code:sonnet", version="1.0.1")
    output = capsys.readouterr().out
    assert f"Upgrading {VERSION} -> 1.0.1" in output
    assert "Rollback (from" in output and "image: " + old["layer_tag"] in output
    assert "previous --model-spec" not in output
    assert json.loads((deploy / "manifest.json").read_text())["agent_toolchain"] == installer._agent_toolchain()


@pytest.mark.parametrize("line", ["codex-plus:gpt-pinned", " 'codex-plus:gpt-pinned' ", '"codex-plus:gpt-pinned#high"',
                                  "codex-plus:gpt-pinned#high  # note", "'codex-plus:gpt-pinned' # it's \"quoted\""])
def test_operator_builder_model_survives_the_switch_and_the_return(codex_deployment, line, capsys):
    deploy, token, calls, switch = codex_deployment
    with (deploy / "compose.env").open("a") as output:
        output.write("MIMIR_WORKLINK_MODEL_SPEC=" + line + "\n")
    switch("claude-code:sonnet", token=str(token))
    assert _env_file(deploy)["MIMIR_WORKLINK_MODEL_SPEC"] == line
    assert "Worklink builders keep the model codex-plus:gpt-pinned" in capsys.readouterr().out
    # One place to edit it: Compose must not override the operator's line.
    assert "MIMIR_WORKLINK_MODEL_SPEC" not in (deploy / "compose.yml").read_text()
    switch("codex-plus:gpt-newer")
    assert _env_file(deploy)["MIMIR_WORKLINK_MODEL_SPEC"] == line


@pytest.mark.parametrize("agent", ["'codex-plus:gpt-builders'", ' "codex-plus:gpt-builders"'])
@pytest.mark.parametrize("pin", [None, "", '""', "  "])
def test_builders_follow_a_quoted_agent_model_and_ignore_an_empty_pin(codex_deployment, agent, pin):
    deploy, token, calls, switch = codex_deployment
    path = deploy / "compose.env"
    path.write_text(path.read_text().replace("MIMIR_MODEL_SPEC=codex-plus:gpt-builders", "MIMIR_MODEL_SPEC=" + agent)
                    + ("" if pin is None else f"MIMIR_WORKLINK_MODEL_SPEC={pin}\n"))
    switch("claude-code:sonnet", token=str(token))
    assert _runtime_env(deploy)["MIMIR_WORKLINK_MODEL_SPEC"] == "codex-plus:gpt-builders"


def test_a_pinned_builder_model_answers_for_a_missing_agent_model(codex_deployment):
    deploy, token, calls, switch = codex_deployment
    path = deploy / "compose.env"
    path.write_text(path.read_text().replace("MIMIR_MODEL_SPEC=codex-plus:gpt-builders\n",
                                             "MIMIR_WORKLINK_MODEL_SPEC=codex-plus:gpt-pinned\n"))
    switch("claude-code:sonnet", token=str(token))
    assert _env_file(deploy)["MIMIR_MODEL_SPEC"] == "claude-code:sonnet"


_UNSUPPORTED_BUILDERS = ["openai:gpt-x", "anthropic:claude-x", "claude-code:opus", "gpt-5.6-sol", "codex-plus:",
                         '" codex-plus:gpt-x"', "codex-plus:gpt-x/y", '"codex-plus:gpt-x # y"', '"   "', '"',
                         "'codex-plus:gpt-x\""]


@pytest.mark.parametrize("source,value", [
    *(("pin", value) for value in _UNSUPPORTED_BUILDERS),
    *(("manifest", value) for value in ("openai:gpt-x", "claude-code:opus", "gpt-5.6-sol", 5)),
    *(("agent", value) for value in [*_UNSUPPORTED_BUILDERS, "", '""', None]),
    # The builders could stay on Codex, but the agent's API key would be lost.
    ("api agent", "openai:gpt-x"), ("api agent", '"anthropic:claude-x"'),
])
@pytest.mark.parametrize("force", [False, True])
def test_switch_refuses_builders_without_a_codex_model_before_any_change(
        codex_deployment, setup_environment, monkeypatch, source, value, force):
    deploy, token, calls, switch = codex_deployment
    setup_environment[1].force = force
    path = deploy / "compose.env"
    settings = path.read_text() + "OPENAI_API_KEY=provider-key\n"
    if source in {"agent", "api agent"}:
        agent = "" if value is None else f"MIMIR_MODEL_SPEC={value}\n"
        settings = settings.replace("MIMIR_MODEL_SPEC=codex-plus:gpt-builders\n", agent)
    if source == "pin":
        settings += f"MIMIR_WORKLINK_MODEL_SPEC={value}\n"
    if source == "api agent":
        settings += "MIMIR_WORKLINK_MODEL_SPEC=codex-plus:gpt-pinned\n"
    path.write_text(settings)
    if source == "manifest":
        manifest = json.loads((deploy / "manifest.json").read_text())
        (deploy / "manifest.json").write_text(json.dumps({**manifest, "worklink_model_spec": value}))
    before = _generated(deploy)
    # The license step keeps a receipt, so it must come later.
    monkeypatch.setattr(installer, "_license_gate", lambda args: pytest.fail("too late"))
    with pytest.raises(installer.SetupError, match="^Nothing was changed.*codex-plus") as refusal:
        switch("claude-code:sonnet", token=str(token))
    assert _generated(deploy) == before and not calls
    # A builder model of its own does not help an agent that has an API key.
    if source != "agent":
        assert ("set MIMIR_WORKLINK_MODEL_SPEC=" in str(refusal.value)) is (source != "api agent")


def test_a_later_builder_pin_is_checked_before_the_saved_model(codex_deployment):
    deploy, token, calls, switch = codex_deployment
    switch("claude-code:sonnet", token=str(token))
    with (deploy / "compose.env").open("a") as output:
        output.write("MIMIR_WORKLINK_MODEL_SPEC=openai:gpt-x\n")
    with pytest.raises(installer.SetupError, match="^Nothing was changed.*builders' model is 'openai:gpt-x'"):
        switch("claude-code:sonnet", token=str(token))


def test_switch_refuses_a_release_that_cannot_build_it_before_any_change(codex_deployment, setup_environment):
    deploy, token, calls, switch = codex_deployment
    state = setup_environment[2]
    script = (Path(installer.__file__).parent / "docker/base.sh").read_text()
    state["base_script"] = script.replace("opencode:1:1|", "")
    before = _generated(deploy)
    with pytest.raises(installer.SetupError, match="^The deployment was not changed.*pass --mimir-version"):
        switch("claude-code:sonnet", token=str(token))
    assert _generated(deploy) == before and state["running"]
    assert not any(argv[:2] == ["docker", "build"] for argv in calls)
    # The same release still serves the deployment as it is.
    switch("codex-plus:gpt-builders")


def test_switch_without_a_codex_login_leaves_the_old_agent_running(codex_deployment, setup_environment):
    deploy, token, calls, switch = codex_deployment
    (deploy / "codex/auth.json").unlink()
    with pytest.raises(installer.SetupError, match="Codex subscription login missing"):
        switch("claude-code:sonnet", token=str(token))
    env = _runtime_env(deploy)
    assert env["MIMIR_MODEL_SPEC"] == "claude-code:sonnet"
    assert env["MIMIR_WORKLINK_MODEL_SPEC"] == "codex-plus:gpt-builders"
    assert setup_environment[2]["running"]
    assert not any(argv[-2:] == ["stop", "agent"] or "compose.provision.yml" in argv for argv in calls)


def test_switch_refuses_an_effort_that_claude_does_not_know(codex_deployment):
    deploy, token, calls, switch = codex_deployment
    path = deploy / "compose.env"
    settings = path.read_text()
    path.write_text(settings + "MIMIR_MODEL_REASONING_EFFORT=xhigh\n")
    before = _generated(deploy)
    with pytest.raises(installer.SetupError, match="'xhigh' is not valid.*MIMIR_WORKLINK_REASONING_EFFORT"):
        switch("claude-code:sonnet", token=str(token))
    assert _generated(deploy) == before and not calls
    # A Codex agent may have it.
    switch("codex-plus:gpt-builders")
    # "none" means no level to the agent, whatever its provider.
    path.write_text(settings + "MIMIR_MODEL_REASONING_EFFORT=none\nMIMIR_WORKLINK_REASONING_EFFORT=xhigh\n")
    switch("claude-code:sonnet", token=str(token))
    assert _runtime_env(deploy)["MIMIR_WORKLINK_REASONING_EFFORT"] == "xhigh"


@pytest.mark.parametrize("value,accepted", [('"high"', True), (" 'none' ", True), ("high # c", True), ("high#c", False), ('"high"#c', True), ('"high # c"', False), ('"xhigh"', False), ('"highs', False)])
def test_switch_reads_a_quoted_effort_as_compose_does(codex_deployment, value, accepted):
    deploy, token, calls, switch = codex_deployment
    with (deploy / "compose.env").open("a") as output:
        output.write(f"MIMIR_MODEL_REASONING_EFFORT={value}\n")
    with contextlib.nullcontext() if accepted else pytest.raises(installer.SetupError, match="is not valid"):
        switch("claude-code:sonnet", token=str(token))


def test_claude_builders_are_not_asked_about_the_shared_effort(setup_environment, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    monkeypatch.setattr(installer, "_claude_token", lambda *a, **kw: "token")
    args.model_spec, args.saga_model_spec, args.embedding = "claude-code:sonnet", "claude-code:sonnet:low", "local"
    invoke()
    with (deploy / "compose.env").open("a") as output:
        output.write("MIMIR_MODEL_REASONING_EFFORT=xhigh\n")
    invoke()


def test_codex_agent_keeps_an_operator_claude_token(codex_deployment):
    deploy, token, calls, switch = codex_deployment
    with (deploy / "compose.env").open("a") as output:
        output.write("CLAUDE_CODE_OAUTH_TOKEN=operator-value\n")
    before = _generated(deploy)
    switch("codex-plus:gpt-builders")
    after = _generated(deploy)
    assert after == before
    # Once a Claude agent has used it, moving back removes it like one that setup asked for.
    switch("claude-code:sonnet")
    assert _env_file(deploy)["CLAUDE_CODE_OAUTH_TOKEN"] == "operator-value"
    switch("codex-plus:gpt-builders")
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in _env_file(deploy)


def test_claude_saga_still_needs_a_claude_agent(codex_deployment):
    deploy, token, calls, switch = codex_deployment
    with pytest.raises(installer.SetupError, match="Claude Saga requires a claude-code"):
        switch("codex-plus:gpt-builders", saga="claude-code:sonnet:low")


def test_image_identity_tells_the_claude_variants_apart():
    wheels = {name: {"filename": name.replace("-", "_") + "-1.0.0-py3-none-any.whl", "sha256": "a" * 64}
              for name in ("mimir-agent", "mimir-cultivate")}
    identities = [installer._image_identity("1.0.0", wheels, claude_toolchain=toolchain)
                  for toolchain in (None, installer._agent_toolchain(), installer._worklink_toolchain())]
    assert identities[0] == "1-0-0-" + "a" * 16 + "-" + "a" * 16
    assert len(set(identities)) == 3


def test_claude_saga_default_uses_official_adapter():
    spec = "claude-code:" + installer.DEFAULT_SAGA_MODELS["claude-code"] + ":" + installer.DEFAULT_SAGA_EFFORT
    llm = installer._saga_settings(spec, "local")["llm"]
    assert llm == {"provider": "claude_code", "model": "sonnet",
                   "sampling": "default", "reasoning_effort": "low"}


@pytest.mark.parametrize("model", ["", "-sonnet", "sonnet\n", "sonnet\0", "x" * 257])
def test_claude_setup_rejects_invalid_models(model):
    with pytest.raises(installer.SetupError, match="Invalid"):
        installer.validate("model_spec", "claude-code:" + model)


def test_claude_toolchain_probe_matches_declared_leaf_environment_without_credentials(monkeypatch):
    monkeypatch.setenv("RUSTUP_HOME", "/opt/rustup")
    monkeypatch.setenv("CARGO_HOME", "/var/cache/mimir-cargo")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "-".join(("runtime", "private", "oauth")))
    config = SimpleNamespace(backend_settings={'claude_code': {
        'pass_env': ['RUSTUP_HOME', 'CARGO_HOME', 'CLAUDE_CODE_OAUTH_TOKEN'],
    }})
    env = installer.toolchain_probe_environment(config)
    assert env['RUSTUP_HOME'] == '/opt/rustup'
    assert env['CARGO_HOME'] == '/var/cache/mimir-cargo'
    assert 'CLAUDE_CODE_OAUTH_TOKEN' not in env
    assert not any(key.startswith('OPENCODE_') for key in env)


@pytest.mark.parametrize("endpoint", ["ftp://collector.example", "https://user:pass@collector.example",
                                          "https://collector.example/v1/traces", "https://collector.example/v1/traces/"])
def test_tracing_rejects_unsafe_or_trace_path_endpoint(endpoint):
    args = argparse.Namespace(otlp_endpoint=endpoint)
    with pytest.raises(installer.SetupError, match="OTLP endpoint|/v1/traces"):
        installer._tracing_settings(args, {}, {}, "org/repo")


def test_tracing_secret_sources_and_interactive_prompt(tmp_path, monkeypatch):
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    secret = "Authorization=" + "Bearer " + os.environ.get("USER", "operator") + "-" + "collector-key"
    path = tmp_path / "headers"
    path.write_text(secret)
    path.chmod(0o600)
    args = parser.parse_args(["cultivate", "setup", "--otlp-endpoint", "https://collector.example",
                              "--otlp-headers-file", str(path)])
    env, manifest = installer._tracing_settings(args, {}, {}, "org/repo")
    assert env["OTEL_EXPORTER_OTLP_HEADERS"] == secret
    assert env["MIMIR_OTEL_SERVICE_NAME"] == "cultivate-org-repo"
    assert env["MIMIR_TRACING_CAPTURE_CONTENT"] == "0"
    assert manifest == {"tracing_enabled": True, "otlp_headers_present": True}
    assert secret not in json.dumps(manifest)
    monkeypatch.setenv("MIMIR_CULTIVATE_OTLP_HEADERS", secret)
    monkeypatch.setenv("MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT", "true")
    args.otlp_headers_file = None
    env, _ = installer._tracing_settings(args, {}, {}, "org/repo")
    assert env["OTEL_EXPORTER_OTLP_HEADERS"] == secret
    assert env["MIMIR_TRACING_CAPTURE_CONTENT"] == "1"
    monkeypatch.delenv("MIMIR_CULTIVATE_OTLP_HEADERS")
    monkeypatch.delenv("MIMIR_CULTIVATE_TRACING_CAPTURE_CONTENT")
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda prompt: "custom-service" if "service" in prompt else "no")
    monkeypatch.setattr(installer.getpass, "getpass", lambda prompt: secret)
    env, _ = installer._tracing_settings(args, {}, {}, "org/repo")
    assert env["MIMIR_OTEL_SERVICE_NAME"] == "custom-service"
    assert env["OTEL_EXPORTER_OTLP_HEADERS"] == secret


def test_tracing_env_and_stdin_clear(monkeypatch):
    monkeypatch.setenv("MIMIR_CULTIVATE_OTLP_ENDPOINT", "https://collector.example")
    monkeypatch.setenv("MIMIR_CULTIVATE_OTEL_SERVICE_NAME", "my-agent")
    args = argparse.Namespace(otlp_headers_stdin=True)
    monkeypatch.setattr(installer.sys, "stdin", io.StringIO("x-api-key=" + "stdin" + "-key\n"))
    env, manifest = installer._tracing_settings(args, {}, {}, "org/repo")
    assert env["MIMIR_OTLP_ENDPOINT"] == "https://collector.example"
    assert env["MIMIR_OTEL_SERVICE_NAME"] == "my-agent"
    assert manifest["otlp_headers_present"] is True
    monkeypatch.setattr(installer.sys, "stdin", io.StringIO("\n"))
    env, manifest = installer._tracing_settings(args, {}, {"OTEL_EXPORTER_OTLP_HEADERS": "old"}, "org/repo")
    assert "OTEL_EXPORTER_OTLP_HEADERS" not in env
    assert manifest["otlp_headers_present"] is False
    monkeypatch.setenv("MIMIR_CULTIVATE_OTLP_ENDPOINT", "https://user:password@collector.example")
    with pytest.raises(installer.SetupError, match="OTLP endpoint"):
        installer._tracing_settings(argparse.Namespace(), {}, {}, "org/repo")


def test_tracing_setup_reconciles_endpoint_and_headers_without_secret_leaks(
        setup_environment, tmp_path, monkeypatch, capsys, caplog):
    deploy, args, state, calls, invoke = setup_environment
    secret = "Authorization=" + "Bearer " + os.environ.get("USER", "operator") + "-" + "collector-key"
    other = "x-api-key=" + "replacement" + "-collector-key"
    path = tmp_path / "headers"
    path.write_text(secret)
    path.chmod(0o600)
    monkeypatch.setattr(installer, "_secret", lambda a, name, *rest, **kw:
                        REAL_SECRET(a, name, *rest, **kw) if name == "otlp_headers" else "secret")
    invoke()
    invoke()
    original = {name: (deploy / name).read_bytes() for name in ("compose.env", "manifest.json", "build.sh")}
    assert not any(key in original["compose.env"] for key in (b"MIMIR_TRACING_", b"OTEL_EXPORTER_OTLP_HEADERS"))
    args.otlp_endpoint = "https://collector.example/base"
    args.otlp_headers_file = str(path)
    args.tracing_capture_content = True
    invoke()
    env = (deploy / "compose.env").read_text()
    assert "MIMIR_TRACING_ENABLED=1\n" in env
    assert "MIMIR_OTLP_ENDPOINT=https://collector.example/base\n" in env
    assert "MIMIR_OTEL_SERVICE_NAME=cultivate-org-repo\n" in env
    assert "MIMIR_TRACING_CAPTURE_CONTENT=1\n" in env
    assert "OTEL_EXPORTER_OTLP_HEADERS=" + secret + "\n" in env
    assert (deploy / "compose.env").stat().st_mode & 0o777 == 0o600
    assert "otel" in (deploy / "build.sh").read_text()
    assert any("otel" in str(argv) for argv in calls if argv[:2] == ["docker", "build"])
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["tracing_enabled"] is True and manifest["otlp_headers_present"] is True
    args.otlp_headers_file = None
    invoke()  # Omitted secrets and endpoint persist.
    assert (deploy / "compose.env").read_text() == env
    path.write_text(other)
    args.otlp_headers_file = str(path)
    args.otlp_endpoint = "https://new-collector.example"
    invoke()
    assert other in (deploy / "compose.env").read_text()
    assert secret not in (deploy / "compose.env").read_text()
    path.write_text("")
    invoke()  # Empty private file clears just the headers.
    assert "OTEL_EXPORTER_OTLP_HEADERS" not in (deploy / "compose.env").read_text()
    assert json.loads((deploy / "manifest.json").read_text())["otlp_headers_present"] is False
    args.otlp_endpoint = "none"
    args.otlp_headers_file = None
    args.tracing_capture_content = None
    invoke()
    assert (deploy / "compose.env").read_bytes() == original["compose.env"]
    assert (deploy / "manifest.json").read_bytes() == original["manifest.json"]
    assert (deploy / "build.sh").read_bytes() == original["build.sh"]
    assert not any(key in (deploy / "compose.env").read_text() for key in installer._TRACING_ENV_KEYS)
    output = capsys.readouterr()
    for value in (secret, other):
        assert value not in output.out + output.err + caplog.text
        assert value not in "".join(str(argv) for argv in calls)
        for file in deploy.iterdir():
            if file.is_file() and file.name != "compose.env":
                assert value not in file.read_text(errors="replace")


@pytest.fixture(autouse=True)
def isolated_license_record(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    monkeypatch.setenv("GH_USER_NAME", "trellisbot-squashmerge")
    monkeypatch.setenv("GH_USER_EMAIL", "trellisbot@example.com")
    from mimir_cultivate.release_resolver import ReleasePair, Wheel
    from mimir import plugin_dockerfile

    def release(version=None, *, architecture="x86_64"):
        selected = version or VERSION
        wheels = [Wheel(name, name.replace('-', '_') + f'-{selected}-py3-none-any.whl',
                        'https://files.pythonhosted.org/' + name, hashlib.sha256((name + selected).encode()).hexdigest(),
                        (name + selected).encode()) for name in ('mimir-agent', 'mimir-cultivate')]
        return ReleasePair(selected, *wheels)

    monkeypatch.setattr(installer, 'resolve_release', release)
    monkeypatch.setattr(plugin_dockerfile, 'build_pypi_context', lambda destination, **kwargs: destination.mkdir(parents=True))


@pytest.mark.parametrize("answer", ["no", "y", "", None])
def test_license_decline_or_eof_writes_nothing_before_other_work(tmp_path, monkeypatch, capsys, answer):
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    license_text = "Business Source License 1.1\nFULL SHIPPED TERMS\n"
    monkeypatch.setattr(installer, "_installed_license", lambda: (license_text.encode(), "1.2.3"))
    def prompt(text):
        assert "FULL SHIPPED TERMS" in capsys.readouterr().out
        if answer is None:
            raise EOFError
        return answer
    monkeypatch.setattr("builtins.input", prompt)
    def field(args, name, *a, **kw):
        assert name == "deploy", "only target selection may precede the license"
        return str(tmp_path / "deploy")
    monkeypatch.setattr(installer, "_field", field)
    assert installer.dispatch(argparse.Namespace(cultivate_action="setup")) == 1
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("answer", ["yes", "accept"])
def test_license_acceptance_hash_version_timestamp_and_reprompt(tmp_path, monkeypatch, capsys, answer):
    import hashlib
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    text = [b"Full BSL 1.1 shipped terms\n"]
    monkeypatch.setattr(installer, "_installed_license", lambda: (text[0], "1.2.3"))
    prompts = []
    monkeypatch.setattr("builtins.input", lambda prompt: prompts.append(prompt) or answer)
    args = argparse.Namespace(accept_license=False)
    installer._license_gate(args)
    record_path = tmp_path / "config/mimir/cultivate-license-accepted.json"
    record = json.loads(record_path.read_text())
    assert record["sha256"] == hashlib.sha256(text[0]).hexdigest()
    assert record["version"] == "1.2.3" and record["accepted_at"]
    original = record_path.read_bytes()
    assert text[0].decode() in capsys.readouterr().out
    installer._license_gate(args)
    assert capsys.readouterr().out == ""
    assert record_path.read_bytes() == original and len(prompts) == 1
    text[0] += b"Changed terms\n"
    installer._license_gate(args)
    assert "Changed terms" in capsys.readouterr().out and len(prompts) == 2
    assert json.loads(record_path.read_text())["sha256"] != record["sha256"]


def test_noninteractive_license_needs_explicit_flag(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: False)
    monkeypatch.setattr(installer, "_installed_license", lambda: (b"FULL LICENSE\n", "1.2.3"))
    with pytest.raises(installer.SetupError, match="--accept-license"):
        installer._license_gate(argparse.Namespace(accept_license=False))
    assert not list(tmp_path.iterdir())
    installer._license_gate(argparse.Namespace(accept_license=True))
    assert "FULL LICENSE" in capsys.readouterr().out
    installer._license_gate(argparse.Namespace(accept_license=False))
    assert capsys.readouterr().out == ""


def test_license_uses_installed_resource_not_cwd(tmp_path, monkeypatch):
    from importlib import resources, metadata
    text, version = installer._installed_license()
    resource = resources.files("mimir_cultivate").joinpath("LICENSE")
    expected = resource.read_bytes() if resource.is_file() else Path(installer.__file__).resolve().parent.parent.joinpath("LICENSE").read_bytes()
    assert text == expected and b"Business Source License" in text
    assert version == metadata.version("mimir-cultivate")
    monkeypatch.chdir(tmp_path)
    (tmp_path / "LICENSE").write_text("wrong terms")
    assert installer._installed_license() == (text, version)


def test_validation_and_github_permissions():
    for name, value in (("repo", "../escape"), ("repo", "o/."),
                        ("branch", "../main"), ("bot_email", "bad\nname@example.com"),
                        ("model_spec", "voyage:model"), ("saga_model_spec", "voyage:m"),
                        ("embedding", "local;bad"), ("port", "65536")):
        with pytest.raises(installer.SetupError):
            installer.validate(name, value)

    def request(url, token):
        if url.endswith("/user"):
            return 200, {"login": "bot"}
        if url.endswith("/repos/org/repo"):
            return 200, {"permissions": {"push": True}}
        return 200, {}

    installer.validate_token("secret", "bot", "org/repo", request)
    with pytest.raises(installer.SetupError, match="different login"):
        installer.validate_token("secret", "someone-else", "org/repo", request)

    def no_push(url, token):
        status, body = request(url, token)
        if url.endswith("/repos/org/repo"):
            body = {"permissions": {"push": False}}
        return status, body

    with pytest.raises(installer.SetupError, match="invite the bot as a Write collaborator"):
        installer.validate_token("secret", "bot", "org/repo", no_push)

    def no_actions(url, token):
        if "actions/runs" in url:
            return 403, {}
        return request(url, token)

    with pytest.raises(installer.SetupError, match="Actions"):
        installer.validate_token("secret", "bot", "org/repo", no_actions)


def test_codex_spec_interactive_and_flag(monkeypatch, capsys):
    assert installer.validate("model_spec", "codex-plus:gpt-5.6-luna") == "codex-plus:gpt-5.6-luna"
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["cultivate", "setup", "--model-spec", "codex-plus:gpt-5.6-luna"])
    assert installer._field(args, "model_spec", "subscription option") == "codex-plus:gpt-5.6-luna"
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _: "codex-plus:gpt-5.6-luna")
    assert installer._field(argparse.Namespace(), "model_spec", "subscription option") == "codex-plus:gpt-5.6-luna"
    assert "subscription option" in capsys.readouterr().out


def test_worklink_gate_flags_validate_before_license_or_deployment(tmp_path, monkeypatch):
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest='command'))
    monkeypatch.setattr(installer, '_license_gate', lambda args: pytest.fail('invalid flags reached license gate'))
    for flags, message in [
        (['--worklink-gate', 'remote'], 'Invalid worklink gate'),
        (['--auto-review', 'sometimes'], 'Invalid auto review'),
        (['--quick-gate-command', '  '], 'Invalid quick gate command'),
        (['--quick-gate-command', 'npm test\nother'], 'Invalid quick gate command'),
        (['--worklink-gate', 'local', '--quick-gate-command', 'npm test'], 'only valid'),
    ]:
        args = parser.parse_args(['cultivate', 'setup', '--deploy', str(tmp_path / 'deploy'), *flags])
        with pytest.raises(installer.SetupError, match=message):
            installer.setup(args)
    assert not list(tmp_path.iterdir())
    assert installer.validate('worklink_gate', 'ci') == 'ci'
    assert installer.validate('auto_review', 'requested-only') == 'requested-only'
    assert installer.validate('quick_gate_command', ' npm test ') == 'npm test'


def test_pat_help_describes_owner_permissions_and_approval():
    help_text = installer.PAT_HELP
    assert "resource owner = the owner of the target repository" in help_text
    assert "organization for an org repo" in help_text
    assert "Settings, Personal access tokens" in help_text
    assert "repository access = only the target repository" in help_text
    assert "Contents, Pull requests, Issues: Read and write" in help_text
    assert "Actions, Commit statuses, Metadata: Read-only" in help_text
    assert "optional Workflows: Read and write" in help_text
    assert ".github/workflows/" in help_text
    assert "Checks" not in help_text


@pytest.mark.parametrize("adapter,channel,credentials", [
    ("web", None, {}), ("none", None, {}),
    ("discord", "123456789012345678", {"DISCORD_TOKEN": "discord.bot-token"}),
    ("slack", "C12345678", {"SLACK_BOT_TOKEN": "xoxb-bot-token", "SLACK_APP_TOKEN": "xapp-app-token"}),
])
def test_alert_interactive_instructions_precede_hidden_credentials(monkeypatch, capsys, adapter, channel, credentials):
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    for name in credentials:
        monkeypatch.delenv("MIMIR_CULTIVATE_" + name, raising=False)
    prompts = []
    def prompt(text):
        prompts.append(text)
        return adapter if "Where should" in text else channel
    monkeypatch.setattr("builtins.input", prompt)
    displayed = []
    def hidden(text):
        output = capsys.readouterr().out
        displayed.append(output)
        assert (installer.DISCORD_BOT_SETUP if adapter == "discord" else installer.SLACK_BOT_SETUP) in "".join(displayed)
        prompts.append("hidden:" + text)
        return credentials[text.split(":", 1)[0].replace(" ", "_").upper()]
    monkeypatch.setattr(installer.getpass, "getpass", hidden)
    selected, selected_channel, env = installer._alert_settings(argparse.Namespace(), "Owner", {}, {})
    assert selected == adapter and selected_channel == channel
    assert all(env[key] == value for key, value in credentials.items())
    assert sum(text.startswith("hidden:") for text in prompts) == len(credentials)
    assert all(secret not in "".join(displayed) + capsys.readouterr().out for secret in credentials.values())


def test_shipped_bot_instructions_cover_bridge_permissions_and_ids():
    discord = installer.DISCORD_BOT_SETUP
    for step in ("Developer Portal", "discord.com/developers/applications", "Message Content Intent",
                 "bot scope", "scope=bot&permissions=101440", "Developer Mode", "channel ID"):
        assert step in discord
    permissions = (1 << 10) | (1 << 11) | (1 << 16) | (1 << 6) | (1 << 15)
    assert permissions == 101440
    slack = installer.SLACK_BOT_SETUP
    for step in ("Socket Mode", "connections:write", "xapp-", "xoxb-", "install", "channel ID",
                 "chat:write", "channels:history", "groups:history", "im:history", "mpim:history",
                 "im:write", "reactions:write", "users:read", "users:read.email", "files:write",
                 "app_mention", "reaction_added"):
        assert step.lower() in slack.lower()


@pytest.mark.parametrize("adapter,channel,creds,reason", [
    ("discord", None, {}, "--operator-alert-channel-id"),
    ("discord", "abc", {}, "channel ID"),
    ("slack", "C12345678", {}, "--slack-bot-token-file"),
    ("discord", "123456789012345678", {"DISCORD_TOKEN": "bad token"}, "DISCORD_TOKEN"),
    ("slack", "C12345678", {"SLACK_BOT_TOKEN": "wrong", "SLACK_APP_TOKEN": "xapp-valid"}, "SLACK_BOT_TOKEN"),
    ("slack", "C12345678", {"SLACK_BOT_TOKEN": "xoxb-valid", "SLACK_APP_TOKEN": "wrong"}, "SLACK_APP_TOKEN"),
])
def test_alert_noninteractive_errors_before_deployment_write(tmp_path, monkeypatch, adapter, channel, creds, reason):
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: False)
    args = argparse.Namespace(operator_alert_adapter=adapter, operator_alert_channel_id=channel)
    with pytest.raises(installer.SetupError, match=reason):
        installer._alert_settings(args, "owner", {}, creds)
    assert not list(tmp_path.iterdir())


def test_alert_flags_manifest_round_trip_and_none(monkeypatch, capsys):
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: False)
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["cultivate", "setup", "--operator-alert-adapter", "web"])
    adapter, channel, env = installer._alert_settings(args, "Alice.Name", {}, {})
    assert env == {"MIMIR_OPERATOR_ALERT_CHANNEL": "web-Alice.Name"}
    args.operator_alert_adapter = None
    assert installer._alert_settings(args, "Alice.Name", json.loads(json.dumps({
        "operator_alert_adapter": adapter, "operator_alert_channel_id": channel,
    })), {}) == (adapter, channel, env)
    args.operator_alert_adapter = "none"
    assert installer._alert_settings(args, "Alice.Name", {}, {}) == ("none", None, {})
    assert "rerun setup" in capsys.readouterr().out


def test_alert_adapter_change_removes_old_bot_credentials(tmp_path):
    deploy = tmp_path / "deploy"
    deploy.mkdir()
    assert installer._env(deploy, {"MIMIR_API_KEY": "master",
        "DISCORD_TOKEN": "discord-secret", "MIMIR_OPERATOR_ALERT_CHANNEL": "discord-123456789012345678",
        "MIMIR_DISCORD_ALLOWED_CHANNELS": "123456789012345678",
        "MIMIR_DISCORD_REQUIRE_MENTION": "true"}, manage_alerts=True) == "master"
    installer._env(deploy, {"MIMIR_API_KEY": "rotated-but-preserved",
        "MIMIR_OPERATOR_ALERT_CHANNEL": "web-owner"}, manage_alerts=True)
    text = (deploy / "compose.env").read_text()
    assert "MIMIR_API_KEY=master" in text and "web-owner" in text
    assert "DISCORD_TOKEN" not in text and "MIMIR_DISCORD_" not in text and "discord-secret" not in text
    installer._env(deploy, {"MIMIR_API_KEY": "other"}, manage_alerts=True)
    assert "MIMIR_OPERATOR_ALERT_CHANNEL" not in (deploy / "compose.env").read_text()
    assert (deploy / "compose.env").stat().st_mode & 0o777 == 0o600


def test_alert_verification_checks_owner_history_and_stable_failures(monkeypatch):
    calls = []
    messages = []
    def http(url, *, key, data=None):
        calls.append((url, key, data))
        if url.endswith("history"):
            return {"data": {"messages": list(messages)}}
        assert url.endswith("operator-alert-check") and data == {} and key == "owner-key"
        messages.append({"role": "assistant", "text": "Cultivate setup: operator alerts enabled"})
        return {"ok": True, "data": {"sent": True}}
    monkeypatch.setattr(installer, "_http", http)
    installer._verify_alert("http://127.0.0.1:8123", "owner-key", "web")
    assert [c[0].split("/")[-1] for c in calls] == ["history", "operator-alert-check", "history"]
    calls.clear()
    installer._verify_alert("http://127.0.0.1:8123", "owner-key", "slack")
    assert len(calls) == 1
    def failure(url, *, key, data=None):
        raise installer.urllib.error.HTTPError(url, 409, "token-must-not-leak", {}, None)
    monkeypatch.setattr(installer, "_http", failure)
    with pytest.raises(installer.SetupError, match="alert_bridge_unconnected") as exc:
        installer._verify_alert("http://127.0.0.1:8123", "owner-key", "slack")
    assert "token-must-not-leak" not in str(exc.value)
    monkeypatch.setattr(installer, "_http", lambda *args, **kwargs: (_ for _ in ()).throw(OSError("private token")))
    with pytest.raises(installer.SetupError, match="alert_send_failed") as exc:
        installer._verify_alert("http://127.0.0.1:8123", "owner-key", "discord")
    assert "private token" not in str(exc.value)


@pytest.mark.parametrize(("files", "expected"), [
    ({"rust-toolchain.toml": '[toolchain]\nchannel = "1.99.1"', "Cargo.toml": "[package]"},
     ("rust", "1.99.1", "cargo nextest run")),
    ({"package.json": json.dumps({"engines": {"node": "22.16.0"}, "scripts": {"verify": "npm test"}})},
     ("node", "22.16.0", "npm run verify")),
    ({"pyproject.toml": "[project]", "uv.lock": "", ".python-version": "3.11.11\n"},
     ("python", "3.11.11", "uv run pytest -q")),
])
def test_detects_repo_pins_and_pinned_path(files, expected):
    assert installer.detect_toolchain(files) == expected
    layer = installer.render_layer(expected[0], expected[1], "pinned-image:sha")
    assert "FROM pinned-image:sha" in layer
    assert expected[1] in layer
    if expected[0] == "rust":
        assert "RUSTUP_HOME=/opt/rustup" in layer
        assert "-C /usr/local/bin cargo-nextest" in layer
    if expected[0] == "node":
        assert "/usr/local/bin/node" in layer
    if expected[0] == "python":
        assert '"/tmp/uv-install/$archive/uv" "/tmp/uv-install/$archive/uvx" /usr/local/bin/' in layer


@pytest.mark.parametrize('kind, version', [('rust', '1.99.1'), ('node', '22.16.0'), ('python', '3.11.11')])
def test_every_generated_run_fails_closed(kind, version):
    layer = installer.render_layer(kind, version, 'root:sha')
    scripts = [line.removeprefix('RUN ') for line in layer.splitlines() if line.startswith('RUN ')]
    assert scripts and all(script.startswith('set -eu; ') for script in scripts)


@pytest.mark.parametrize('kind, packages', [
    ('rust', 'gcc libc6-dev binutils pkg-config'),
    ('node', 'g++ make python3'),
    ('python', 'gcc libc6-dev'),
])
def test_native_build_tools_are_installed_fail_closed(kind, packages):
    layer = installer.render_layer(kind, '1.99.1', 'root:sha')
    install = next(line for line in layer.splitlines() if 'apt-get install' in line)
    assert install.startswith('RUN set -eu; ')
    assert f'apt-get update && apt-get install -y --no-install-recommends {packages} && ' in install
    assert re.search(r'rm -rf /var/lib/apt/lists/\*(?: && |$)', install)


@pytest.mark.parametrize('kind', ['rust', 'node', 'python'])
def test_extra_system_packages_run_in_fail_closed_layer(kind):
    layer = installer.render_layer(kind, '1.99.1', 'root:sha',
                                   system_packages=['lsof', 'libfoo-dev=1:2.3-4~deb12'])
    assert ('RUN set -eu; apt-get update && apt-get install -y --no-install-recommends '
            'lsof libfoo-dev=1:2.3-4~deb12 && rm -rf /var/lib/apt/lists/*\n') in layer
    assert layer.index('USER root\nRUN set -eu; apt-get update') < layer.index('libfoo-dev=')


@pytest.mark.parametrize('bad', ['lsof; rm -rf /', '$(id)', 'LSOF', '', 'lsof,',
                                 'lsof=1;id', 'a', 'a,,b', 'lsof;id', 'lsof,  '])
def test_invalid_system_packages_rejected_before_any_file_written(tmp_path, monkeypatch, bad):
    monkeypatch.setattr(installer, '_license_gate', lambda args: pytest.fail('license file written before validation'))
    deploy = tmp_path / 'deploy'
    with pytest.raises(installer.SetupError, match='Invalid system package'):
        installer.setup(argparse.Namespace(system_packages=bad, deploy=str(deploy)))
    assert not list(tmp_path.iterdir())
    with pytest.raises(installer.SetupError, match='Invalid system package'):
        installer.render_layer('node', '22.16.0', 'root:sha', system_packages=[bad])


def test_system_package_whitespace_and_diagnostics():
    assert installer.validate_system_packages('lsof, file'.split(',')) == ['lsof', 'file']
    with pytest.raises(installer.SetupError, match="Invalid system package 'lsof;id'"):
        installer.validate_system_packages(['file', 'lsof;id'])


def test_base_image_installs_common_tools():
    base = Path(installer.__file__).parent / 'docker/base.sh'
    text = base.read_text()
    install = text.split('apt-get install -y --no-install-recommends \\', 1)[1].split('curl -fsSL', 1)[0]
    packages = set(install.replace('\\', ' ').split())
    assert {'lsof', 'file', 'unzip', 'less', 'make', 'netcat-openbsd', 'iproute2', 'psmisc'} <= packages


def test_system_packages_are_checked_as_worklink_in_gate_context(tmp_path, monkeypatch):
    calls = []
    statuses = {'lsof': 'install ok installed', 'file': 'install ok installed'}

    def run(argv, *, cwd):
        assert cwd == tmp_path
        calls.append(argv)
        return statuses[argv[-1]]

    monkeypatch.setattr(installer, '_run', run)
    installer._verify_system_packages(tmp_path, ['lsof', 'file=1:2.3-4'])
    assert calls == [['docker', 'compose', 'exec', '-T', '-u', 'worklink', '-w', '/tmp',
                      'agent', 'dpkg-query', '-W', '-f=${Status}', name] for name in ('lsof', 'file')]
    statuses['file'] = 'deinstall ok config-files'
    with pytest.raises(installer.SetupError, match='system_package_missing: file'):
        installer._verify_system_packages(tmp_path, ['lsof', 'file'])

    def missing(argv, *, cwd):
        raise installer.SetupError('dpkg-query operation failed')

    monkeypatch.setattr(installer, '_run', missing)
    with pytest.raises(installer.SetupError, match='system_package_missing: lsof'):
        installer._verify_system_packages(tmp_path, ['lsof'])


def test_real_image_proof_rejects_layer_without_its_own_compiler():
    import runpy

    script = Path(__file__).resolve().parents[3] / 'scripts/worklink_image_identity.py'
    require = runpy.run_path(str(script))['require_rust_native_toolchain']
    layer = installer.render_layer('rust', '1.90.0', 'root:sha')
    require(layer)
    mutated = layer.replace('apt-get install -y --no-install-recommends gcc libc6-dev binutils pkg-config && ', '')
    assert mutated != layer
    with pytest.raises(RuntimeError, match='omitted its native toolchain'):
        require(mutated)


def test_rust_layer_stops_before_rustup_if_apt_install_fails(tmp_path):
    layer = installer.render_layer('rust', '1.99.1', 'root:sha')
    script = next(line.removeprefix('RUN ') for line in layer.splitlines() if 'rustup-init' in line)
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    marker = tmp_path / 'curl-ran'
    for name, body in [('dpkg', 'printf "amd64\\n"\n'),
                       ('apt-get', 'exit 23\n'), ('curl', f'touch {marker}\n')]:
        binary = bin_dir / name
        binary.write_text('#!/bin/sh\n' + body)
        binary.chmod(0o755)
    result = subprocess.run(['/bin/sh', '-c', script],
                            env=dict(os.environ, PATH=str(bin_dir) + ':/usr/bin:/bin'),
                            capture_output=True, text=True)
    assert result.returncode != 0 and not marker.exists()


@pytest.mark.parametrize('architecture', ['amd64', 'unsupported'])
def test_rust_layer_failed_install_cannot_be_masked_by_nextest(tmp_path, architecture):
    layer = installer.render_layer('rust', '1.99.1', 'root:sha')
    script = next(line.removeprefix('RUN ') for line in layer.splitlines() if 'rustup-init' in line)
    for original, replacement in (('/opt/rustup', str(tmp_path / 'rustup')),
                                  ('/opt/cargo', str(tmp_path / 'cargo')),
                                  ('/usr/local/bin', str(tmp_path / 'installed')),
                                  ('/tmp/rustup-init', str(tmp_path / 'rustup-init')),
                                  ('/tmp/nextest.tar.gz', str(tmp_path / 'nextest.tar.gz'))):
        script = script.replace(original, replacement)
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    marker = tmp_path / 'nextest-ran'
    (bin_dir / 'dpkg').write_text(f'#!/bin/sh\nprintf "%s\\n" {architecture}\n')
    (bin_dir / 'curl').write_text(
        '#!/bin/sh\n'
        f'case "$*" in *get.nexte.st*) touch {marker}; touch {tmp_path / "nextest.tar.gz"}; exit 0;; esac\n'
        f'printf "#!/bin/sh\\nexit 23\\n" > {tmp_path / "rustup-init"}\n'
    )
    (bin_dir / 'tar').write_text('#!/bin/sh\nexit 0\n')
    for name in ('dpkg', 'curl', 'tar'):
        (bin_dir / name).chmod(0o755)
    result = subprocess.run(['/bin/sh', '-c', script],
                            env=dict(os.environ, PATH=str(bin_dir) + ':/usr/bin:/bin'),
                            capture_output=True, text=True)
    assert result.returncode != 0
    assert not marker.exists(), 'nextest must not run after a failed rustup install or unsupported arch'


def test_rust_layer_links_all_installed_proxies_fail_closed(tmp_path):
    layer = installer.render_layer('rust', '1.99.1', 'root:sha')
    script = next(line.removeprefix('RUN ') for line in layer.splitlines() if 'rustup-init' in line)
    loop = script[script.index('for proxy in /opt/cargo/bin/*;'):].split(' done && ', 1)[0] + ' done'
    cargo_bin = tmp_path / 'cargo/bin'
    cargo_bin.mkdir(parents=True)
    installed = tmp_path / 'installed'
    installed.mkdir()
    names = ('rustup', 'cargo', 'rustc', 'rustfmt', 'cargo-fmt', 'cargo-clippy',
             'rustdoc', 'cargo-miri', 'new-rustup-proxy')
    for name in names:
        (cargo_bin / name).write_text('proxy')
    loop = loop.replace('/opt/cargo/bin', str(cargo_bin)).replace('/usr/local/bin', str(installed))
    result = subprocess.run(['/bin/sh', '-ceu', loop], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert {link.name for link in installed.iterdir()} == set(names)
    assert all((installed / name).is_symlink() and (installed / name).resolve() == cargo_bin / name
               for name in names)
    # A failed link must stop the build, even if another proxy could still link.
    result = subprocess.run(['/bin/sh', '-ceu', loop], capture_output=True, text=True)
    assert result.returncode != 0
    for proxy in cargo_bin.iterdir():
        proxy.unlink()
    result = subprocess.run(['/bin/sh', '-ceu', loop], capture_output=True, text=True)
    assert result.returncode != 0, 'an empty proxy directory must not produce a successful layer'


def test_node_layer_rejects_unsupported_architecture(tmp_path):
    script = next(line.removeprefix('RUN ') for line in installer.render_layer('node', '22.16.0', 'root:sha').splitlines()
                  if 'dpkg --print-architecture' in line)
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    marker = tmp_path / 'downloaded'
    for name, body in [('dpkg', 'printf "unsupported\\n"\n'), ('curl', f'touch {marker}\n')]:
        binary = bin_dir / name
        binary.write_text('#!/bin/sh\n' + body)
        binary.chmod(0o755)
    result = subprocess.run(['/bin/sh', '-c', script],
                            env=dict(os.environ, PATH=str(bin_dir) + ':/usr/bin:/bin'), capture_output=True)
    assert result.returncode != 0 and not marker.exists()


@pytest.mark.parametrize("embedding,saga_spec", [
    ("local", None), ("openai:text-embedding-3-small", None),
    ("voyage:voyage-4-lite", "anthropic:claude-haiku-5-5"),
])
@pytest.mark.parametrize("alert_adapter", ["none", "web", "discord", "slack"])
def test_setup_is_idempotent_and_keeps_secrets_out_of_output(tmp_path, monkeypatch, capsys, caplog, embedding, saga_spec, alert_adapter):
    compile(installer._PROVISION, "provision.py", "exec")
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _: "")
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    deploy = tmp_path / "deploy"
    token_file = tmp_path / "token"
    model_file = tmp_path / "model"
    github_secret = "github-secret-test-2008"
    model_secret = "model-secret-test-2008"
    token_file.write_text(github_secret)
    model_file.write_text(model_secret)
    token_file.chmod(0o600)
    model_file.chmod(0o600)
    other_file = tmp_path / "other"
    other_file.write_text("other-secret-test-2008")
    other_file.chmod(0o600)
    extra = ["--embedding", embedding, "--system-packages", "lsof,libfoo-dev=1:2.3-4~deb12"]
    if embedding.startswith("voyage:"):
        extra += ["--embedding-key-file", str(other_file)]
    if saga_spec:
        extra += ["--saga-model-spec", saga_spec, "--saga-model-key-file", str(other_file)]
    alert_secrets = {}
    if alert_adapter in {"discord", "slack"}:
        extra += ["--operator-alert-channel-id", "123456789012345678" if alert_adapter == "discord" else "C12345678"]
        names = ("discord-token",) if alert_adapter == "discord" else ("slack-bot-token", "slack-app-token")
        for name in names:
            value = {"discord-token": "discord.secret.test", "slack-bot-token": "xoxb-bot-secret",
                     "slack-app-token": "xapp-app-secret"}[name]
            path = tmp_path / name
            path.write_text(value)
            path.chmod(0o600)
            extra += ["--" + name + "-file", str(path)]
            alert_secrets[name.upper().replace("-", "_")] = value
    extra += ["--operator-alert-adapter", alert_adapter]
    args = parser.parse_args([
        "cultivate", "setup", "--accept-license",
        "--repo", "org/repo", "--branch", "main", "--bot-login", "bot",
        "--bot-email", "bot@example.com", "--owner", "owner", "--display-name", "Owner Name",
        "--owner-email", "owner@example.com", "--model-spec", "openai:gpt-test",
        "--github-token-file", str(token_file), "--model-key-file", str(model_file),
        "--deploy", str(deploy), "--port", "8123",
    ] + extra)

    def request(url, token):
        assert token == github_secret
        response = snapshot_response(url, {"tools/verify": ""}, modes={"tools/verify": "100755"})
        if response is not None:
            return response
        if url.endswith("/user"):
            return 200, {"login": "bot"}
        if url.endswith("/repos/org/repo"):
            return 200, {"permissions": {"push": True}}
        if "/git/trees/" in url:
            return 200, {"tree": [{"path": "tools/verify", "mode": "100755", "type": "blob"}]}
        if "/contents/" in url:
            if "package.json" in url:
                return 200, {"encoding": "base64", "content": base64.b64encode(
                    b'{"engines":{"node":"22.16.0"},"scripts":{"verify":"npm run build"}}'
                ).decode()}
            return 404, {}
        return 200, {}

    calls = []

    def run(argv, *, cwd):
        calls.append(argv)
        if argv[-1] == installer._OPENCODE_DAEMON_PROBE:
            return json.dumps({'ok': True, 'daemon_enabled': True})
        if argv[-3:] == ["ps", "-q", "agent"]:
            return "b" * 64
        if argv[-4:] == ["mimir", "worklink", "status", "--json"]:
            raise installer._CommandFailed("old agent", "mimir: error: unrecognized arguments: --json")
        if argv[-3:] == ["mimir", "worklink", "status"]:
            return "No Worklink leaf runs or labeled issues."
        if argv[-1] == installer._PR_LEASE_PROBE:
            return "[]"
        if "compose.provision.yml" in argv:
            return "SETUP_CHANGED=1" if sum("compose.provision.yml" in c for c in calls) == 1 else "SETUP_CHANGED=0"
        return ""

    def docker_exec(argv, **kwargs):
        assert argv[:2] == ["docker", "exec"]
        kwargs["stdout"].write(b"owner-key-test-2008\n")
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(installer.subprocess, "run", docker_exec)
    verified = []
    caplog.set_level(logging.DEBUG)
    for index in range(2):
        if index:
            args.system_packages = None  # Re-run without the flag keeps the manifest's list.
            args.operator_alert_adapter = None
            args.operator_alert_channel_id = None
            args.discord_token_file = None
            args.slack_bot_token_file = None
            args.slack_app_token_file = None
        installer.setup(args, request=request, run=run,
                        verify=lambda *a: verified.append(a))
    stdout, stderr = capsys.readouterr()
    if saga_spec is None:
        assert "faster, cheaper" in stdout and "openai:gpt-test" in stdout
        assert "openai:gpt-6-luna:low" in stdout
    assert len(verified) == 2
    assert all(call[4:] == ('node', '22.16.0', ['lsof', 'libfoo-dev=1:2.3-4~deb12'], alert_adapter) for call in verified)
    assert 'System packages: lsof, libfoo-dev=1:2.3-4~deb12' in stdout
    for secret in (github_secret, model_secret, "other-secret-test-2008", "owner-key-test-2008", *alert_secrets.values()):
        assert secret not in stdout + stderr + caplog.text
        for argv in calls:
            assert secret not in " ".join(argv)
    assert (deploy / "compose.env").stat().st_mode & 0o777 == 0o600
    assert (deploy / "owner-web-key").stat().st_mode & 0o777 == 0o600
    assert github_secret in (deploy / "compose.env").read_text()
    env_text = (deploy / "compose.env").read_text()
    for key, value in alert_secrets.items():
        assert f"{key}={value}" in env_text
    if alert_adapter == "web":
        assert "MIMIR_OPERATOR_ALERT_CHANNEL=web-owner" in env_text
    elif alert_adapter in {"discord", "slack"}:
        prefix = alert_adapter.upper()
        channel = "123456789012345678" if alert_adapter == "discord" else "C12345678"
        assert f"MIMIR_OPERATOR_ALERT_CHANNEL={alert_adapter}-{channel}" in env_text
        assert f"MIMIR_{prefix}_ALLOWED_CHANNELS={channel}" in env_text
        assert f"MIMIR_{prefix}_REQUIRE_MENTION=true" in env_text
    else:
        assert "MIMIR_OPERATOR_ALERT_CHANNEL=" not in env_text
    assert ("VOYAGE_API_KEY=other-secret-test-2008" in env_text) == embedding.startswith("voyage:")
    assert ("ANTHROPIC_API_KEY=other-secret-test-2008" in env_text) == bool(saga_spec)
    saga = json.loads((deploy / "manifest.json").read_text())
    assert saga["saga_model_spec"] == (saga_spec or "openai:" + installer.DEFAULT_SAGA_MODELS["openai"] + ":low")
    assert saga["embedding"] == embedding
    assert saga["operator_alert_adapter"] == alert_adapter
    assert saga["operator_alert_channel_id"] == ("123456789012345678" if alert_adapter == "discord" else "C12345678" if alert_adapter == "slack" else None)
    assert saga["system_packages"] == ['lsof', 'libfoo-dev=1:2.3-4~deb12']
    assert 'lsof libfoo-dev=1:2.3-4~deb12 && rm -rf /var/lib/apt/lists/*' in (deploy / 'Dockerfile.toolchain').read_text()
    assert saga["saga_model_spec"] != "openai:gpt-test"
    assert (deploy / "build.sh").stat().st_mode & 0o777 == 0o755
    assert 'MIMIR_INSTALL_MODE=pypi' in (deploy / 'build.sh').read_text()
    assert 'github.com/' not in (deploy / 'build.sh').read_text()
    assert set(saga['wheels']) == {'mimir-agent', 'mimir-cultivate'}
    assert saga['mimir_version'] == VERSION
    # Check both providers and mcp independently, in the live and saved builds.
    expected_extras = {"openai", "mcp", "local-embeddings"}
    if alert_adapter in {"discord", "slack"}:
        expected_extras.add(alert_adapter)
    if saga_spec:
        expected_extras.add(saga_spec.split(":", 1)[0])
    extras_arg = "MIMIR_EXTRAS=" + ",".join(sorted(expected_extras))
    root_builds = [argv for argv in calls if argv[:2] == ["docker", "build"]
                   and "MIMIR_PLUGIN_SELECTION=cultivate" in argv]
    assert len(root_builds) == 2
    for argv in root_builds:
        index = argv.index("CHAINLINK_ARTIFACT_STAGE=chainlink-build")
        assert argv[index - 1] == "--build-arg"
        assert argv[argv.index(extras_arg) - 1] == "--build-arg"
    import shlex
    build_lines = (deploy / "build.sh").read_text().splitlines()
    saved_build, = [shlex.split(line) for line in build_lines
                   if "MIMIR_PLUGIN_SELECTION=cultivate" in line]
    index = saved_build.index("CHAINLINK_ARTIFACT_STAGE=chainlink-build")
    assert saved_build[index - 1] == "--build-arg"
    assert saved_build[saved_build.index(extras_arg) - 1] == "--build-arg"
    assert json.loads((deploy / "manifest.json").read_text())["test"] == "./tools/verify"
    assert (deploy / ".dockerignore").read_text() == "*\n!Dockerfile.toolchain\n"
    for name in ("compose.yml", "Dockerfile.toolchain", "manifest.json", "provision.py"):
        text = (deploy / name).read_text()
        assert all(secret not in text for secret in (github_secret, model_secret, "other-secret-test-2008", *alert_secrets.values()))
    compose = yaml.safe_load((deploy / "compose.yml").read_text())
    assert compose["services"]["agent"]["environment"]["MIMIR_PLUGINS"] == "cultivate"
    assert compose["services"]["agent"]["environment"]["MIMIR_ENABLE_CLAUDE_CODE"] == "0"
    assert compose["services"]["agent"]["environment"]["MIMIR_WORKLINK_AGENT_ID"] == "cultivate-worklink"
    assert compose["services"]["agent"]["environment"]["WORKLINK_REPO"] == "/workspace/worklink/base/repo"
    assert compose["services"]["agent"]["environment"]["WORKLINK_REPO"] != "/workspace/repo"
    assert compose["services"]["agent"]["environment"]["MIMIR_ACP_ENABLED"] == "1"
    assert compose["services"]["agent"]["environment"]["MIMIR_PR_CHECKOUT_LEASE_ROOT"] == "/workspace/pr-leases"
    assert compose["services"]["agent"]["environment"]["XDG_CACHE_HOME"] == "/home/mimir/.cache"
    assert "cache:/home/mimir/.cache" in compose["services"]["agent"]["volumes"]
    assert compose["services"]["agent"]["depends_on"]["init"]["condition"] == "service_completed_successfully"
    assert set(compose["volumes"]) == {
        "home", "cache", "workspace", "pr-leases", "worklink", "worklink-daemon", "playwright",
    }
    assert "worklink-daemon:/var/lib/mimir-worklink/daemon" in compose["services"]["agent"]["volumes"]
    assert any('MIMIR_VERSION=' + VERSION in part for argv in calls for part in argv)
    assert sum("docker" == argv[0] and "exec" in argv and argv[-1] != installer._OPENCODE_DAEMON_PROBE
               for argv in calls) == 3  # JSON attempt, legacy status and lease probes on the rerun
    assert sum("-f" in argv and "compose.provision.yml" in argv for argv in calls) == 2
    assert all(argv[argv.index('--user') + 1] == '1001:1001' for argv in calls
               if 'compose.provision.yml' in argv)
    assert sum(argv[-2:] == ["restart", "agent"] for argv in calls) == 0

    before_calls = len(calls)
    monkeypatch.setattr(installer, 'resolve_release', lambda version=None, **kw: (_ for _ in ()).throw(installer.ReleaseError('PyPI unavailable')))
    with pytest.raises(installer.ReleaseError, match="PyPI unavailable"):
        installer.setup(args, request=request, run=run, verify=lambda *a: None)
    assert len(calls) == before_calls
    from mimir_cultivate.release_resolver import ReleasePair, Wheel
    def restored_release(version=None, *, architecture="x86_64"):
        def wheel(name):
            return Wheel(name, name.replace('-', '_') + f'-{VERSION}-py3-none-any.whl',
                         'https://files.pythonhosted.org/' + name, hashlib.sha256((name + VERSION).encode()).hexdigest(),
                         (name + VERSION).encode())
        return ReleasePair(VERSION, wheel('mimir-agent'), wheel('mimir-cultivate'))
    monkeypatch.setattr(installer, 'resolve_release', restored_release)

    # Exercise real setup writes, not just the renderer: set, change, clear,
    # and omit the flag after clearing. Both generated artifacts must agree
    # after every transition, and the verification callback gets that list.
    for requested, expected in [
        ('lsof, file', ['lsof', 'file']),
        ('unzip=6.0-28', ['unzip=6.0-28']),
        ('none', []),
        (None, []),
    ]:
        args.system_packages = requested
        installer.setup(args, request=request, run=run, verify=lambda *a: verified.append(a))
        assert json.loads((deploy / 'manifest.json').read_text())['system_packages'] == expected
        layer = (deploy / 'Dockerfile.toolchain').read_text()
        assert layer == installer.render_layer(
            'node', '22.16.0', 'mimir-cultivate-root:' + installer._image_identity(
                VERSION, saga['wheels'], installer._DOCKER_ARCHITECTURES[saga['docker_platform']]),
            system_packages=expected)
        if not expected:
            assert 'RUN set -eu; apt-get update' not in layer
        assert verified[-1][-2] == expected

    if alert_adapter == "none":
        # Enabling a bot later must regenerate the saved root build as well as
        # the live build. The old generated build.sh has different extras.
        new_token = tmp_path / "new-discord-token"
        new_token.write_text("new.discord.token")
        new_token.chmod(0o600)
        args.operator_alert_adapter = "discord"
        args.operator_alert_channel_id = "123456789012345678"
        args.discord_token_file = str(new_token)
        installer.setup(args, request=request, run=run, verify=lambda *a: verified.append(a))
        assert "MIMIR_EXTRAS=" + ",".join(sorted(expected_extras | {"discord"})) in (deploy / "build.sh").read_text()
        assert "DISCORD_TOKEN=new.discord.token" in (deploy / "compose.env").read_text()
        assert json.loads((deploy / "manifest.json").read_text())["operator_alert_adapter"] == "discord"
        args.operator_alert_adapter = "none"
        args.discord_token_file = None
        installer.setup(args, request=request, run=run, verify=lambda *a: verified.append(a))
        assert "DISCORD_TOKEN=" not in (deploy / "compose.env").read_text()
        assert "MIMIR_EXTRAS=" + ",".join(sorted(expected_extras)) in (deploy / "build.sh").read_text()


@pytest.fixture
def setup_environment(tmp_path, monkeypatch):
    """A fresh deployment path with pinned source and fake Docker/Git boundaries."""
    monkeypatch.setattr(installer, '_license_gate', lambda args: None)
    deploy = tmp_path / 'deploy'
    fields = {'repo': 'org/repo', 'branch': 'main', 'bot_login': 'bot',
              'bot_email': 'bot@example.com', 'owner': 'owner', 'display_name': 'Owner',
              'owner_email': 'owner@example.com', 'deploy': str(deploy),
              'model_spec': 'openai:model', 'saga_model_spec': 'openai:model',
               'embedding': 'openai:model', 'test_command': 'npm test',
              'review_tests': 'targeted', 'auto_review': 'all', 'port': '8123'}
    monkeypatch.setattr(installer, '_field', lambda args, name, *a, **kw: getattr(args, name, None) or fields[name])
    monkeypatch.setattr(installer, '_secret', lambda *a, **kw: 'secret')
    monkeypatch.setattr(installer, 'validate_token', lambda *a: None)
    monkeypatch.setattr(installer, '_alert_settings', lambda *a: ('none', None, {}))
    def docker_exec(argv, **kw):
        kw['stdout'].write(b'owner-key\n')
        return subprocess.CompletedProcess(argv, 0)
    monkeypatch.setattr(installer.subprocess, 'run', docker_exec)
    state = {'sha': SHA, 'running': False, 'status': 'No Worklink leaf runs or labeled issues.', 'leases': '[]',
             'repository_files': {'package.json': '{"engines":{"node":"22.16.0"}}'},
             'requests': [], 'toolchain_builds': []}
    from mimir_cultivate.release_resolver import ReleasePair, Wheel
    def release(version=None, *, architecture="x86_64"):
        selected = version or (VERSION if state['sha'] == SHA else '1.0.1')
        def wheel(name):
            return Wheel(name, name.replace('-', '_') + f'-{selected}-py3-none-any.whl',
                         'https://files.pythonhosted.org/' + name,
                         hashlib.sha256((name + selected).encode()).hexdigest(), (name + selected).encode())
        return ReleasePair(selected, wheel('mimir-agent'), wheel('mimir-cultivate'))
    monkeypatch.setattr(installer, 'resolve_release', release)
    calls = []

    def request(url, token):
        state['requests'].append(url)
        if '/releases/tags/' in url:
            return state['release_request'](url, token)
        response = snapshot_response(url, state['repository_files'], sha=state['sha'],
                                     modes=state.get('repository_modes'))
        if response is not None:
            return response
        if '/contents/' in url:
            path = unquote(urlsplit(url).path.split('/contents/', 1)[1])
            text = state['repository_files'].get(path)
            if text is None:
                return 404, {}
            return 200, {'encoding': 'base64', 'content': base64.b64encode(text.encode()).decode()}
        return 200, {'object': {'sha': state['sha']}}

    def run(argv, *, cwd):
        assert cwd == deploy
        calls.append(argv)
        if 'fail' in state:
            state['fail'](argv)
        if argv[:2] == ['docker', 'run']:
            return json.dumps(state.get('project_tools_probe', {'ok': True}))
        if argv[:2] == ['docker', 'build'] and 'Dockerfile.toolchain' in argv:
            state['toolchain_builds'].append((deploy / 'Dockerfile.toolchain').read_text())
        if argv[-1] == installer._OPENCODE_DAEMON_PROBE:
            return json.dumps(state.get('daemon_health', {'ok': True, 'daemon_enabled': True}))
        if argv[-1] == installer._CODEX_LOGIN_PROBE:
            if 'codex_login_probe' in state:
                return state['codex_login_probe'](argv, cwd=cwd)
            return 'ok' if installer._codex_auth_valid(deploy / 'codex' / 'auth.json') else 'missing'
        if argv[-3:] == ['ps', '-q', 'agent']:
            return 'b' * 64 if state['running'] else ''
        if argv[-4:] == ['mimir', 'worklink', 'status', '--json']:
            if 'status_json' in state:
                return state['status_json']
            raise installer._CommandFailed("old agent", "mimir: error: unrecognized arguments: --json")
        if argv[-3:] == ['mimir', 'worklink', 'status']:
            return state['status']
        if argv[-1] == installer._PR_LEASE_PROBE:
            return state['leases']
        if argv[-3:] == ['up', '-d', 'agent']:
            state['running'] = True
        if argv[-2:] == ['stop', 'agent']:
            state['running'] = False
        if argv[-2:] == ['start', 'agent']:
            if state.get('start_failure'):
                raise installer.SetupError(state['start_failure'])
            state['running'] = True
        if 'compose.provision.yml' in argv:
            if state.get('provision_failure'):
                raise installer.SetupError(state['provision_failure'])
            if 'provision' in state:
                return state['provision']()
            return state.get('provision_output', 'SETUP_CHANGED=0')
        return ''

    args = argparse.Namespace(rotate_web_key=False, reembed=False, force=False, system_packages=None)
    state['verified'] = []
    run_setup = installer.setup

    def invoke():
        verify = state.get('verify', lambda *a, **kw: state['verified'].append(a + ((kw,) if kw else ())))
        run_setup(args, request=request, run=run, verify=verify)

    return deploy, args, state, calls, invoke


def test_setup_env_renders_factory_identity_from_bot_login(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    args.bot_login = "deployment-bot"
    invoke()
    env = (deploy / "compose.env").read_text()
    assert env.count("MIMIR_FACTORY_PUBLISHING_IDENTITY=deployment-bot\n") == 1
    assert "MIMIR_GITHUB_SELF_LOGIN=deployment-bot\n" in env
    compose = yaml.safe_load((deploy / "compose.yml").read_text())
    assert "compose.env" in compose["services"]["agent"]["env_file"]


def test_setup_test_command_preserves_operator_test_timeout(setup_environment, tmp_path):
    deploy, args, state, calls, invoke = setup_environment
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers())
    parsed = parser.parse_args(["cultivate", "setup", "--test-command", "./tools/verify"])
    args.test_command = parsed.test_command
    home = tmp_path / "agent-home"
    home.mkdir()
    repo = tmp_path / "repo"

    def provision_inventory():
        invoke()  # Generate the actual manifest/program; Docker is fixture-mocked.
        manifest = json.loads((deploy / "manifest.json").read_text())
        assert manifest["test"] == args.test_command
        program = (deploy / "provision.py").read_text()
        # Execute the real inventory merge without the unrelated live provisioning.
        merge = program[program.index("inventory = home / 'repositories.yaml'"):
                        program.index("changed = _provision_worklink(home, entry")]
        exec(compile(merge, "provision-inventory.py", "exec"), {
            "home": home, "repo": repo, "m": manifest, "changed": False,
            "origin": "https://github.com/org/repo.git", "Path": Path, "yaml": yaml,
        })

    provision_inventory()
    path = home / "repositories.yaml"
    inventory = yaml.safe_load(path.read_text())
    inventory["repositories"][0]["test_timeout_s"] = 5400
    path.write_text(yaml.safe_dump(inventory, sort_keys=False))
    for _ in range(2):
        provision_inventory()
        assert yaml.safe_load(path.read_text()) == inventory
    # Forced reconciliation may change the setup-owned command, not the timeout.
    args.force = True
    args.test_command = "npm run verify"
    provision_inventory()
    inventory["repositories"][0]["test_command"] = args.test_command
    assert yaml.safe_load(path.read_text()) == inventory
    args.force = False
    provision_inventory()
    assert yaml.safe_load(path.read_text()) == inventory


def test_setup_env_upgrade_adds_factory_identity_without_force(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    plan_env = installer._plan_env

    def previous_plan(deploy, updates, **kwargs):
        return plan_env(deploy, {key: value for key, value in updates.items()
                                if key != "MIMIR_FACTORY_PUBLISHING_IDENTITY"}, **kwargs)

    with monkeypatch.context() as old:
        old.setattr(installer, "_plan_env", previous_plan)
        invoke()
    previous_env = (deploy / "compose.env").read_text()
    assert "MIMIR_FACTORY_PUBLISHING_IDENTITY" not in previous_env
    previous_manifest = json.loads((deploy / "manifest.json").read_text())
    assert previous_manifest["generated_sha256"]
    assert not args.force
    invoke()
    env = (deploy / "compose.env").read_text()
    assert env == previous_env + "MIMIR_FACTORY_PUBLISHING_IDENTITY=bot\n"
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["generated_sha256"] == previous_manifest["generated_sha256"]
    invoke()
    assert (deploy / "compose.env").read_text() == env


@pytest.mark.parametrize("identity", ["operator-bot", "", "not a valid login"])
def test_setup_env_preserves_operator_factory_identity(setup_environment, identity):
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    path = deploy / "compose.env"
    env = path.read_text().replace("MIMIR_FACTORY_PUBLISHING_IDENTITY=bot\n", "")
    env += f"MIMIR_FACTORY_PUBLISHING_IDENTITY={identity}\n"
    path.write_text(env)
    assert not args.force
    invoke()
    assert path.read_text() == env


def test_setup_help_explains_factory_epics_publish_as_bot_login():
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers())
    sub = parser._subparsers._group_actions[0].choices["cultivate"]._subparsers._group_actions[0].choices["setup"]
    text = " ".join(sub.format_help().split())
    assert "factory epics publish as this bot login" in text


def test_setup_native_login_refusal_keeps_daemon_available(setup_environment, capsys):
    deploy, args, state, calls, invoke = setup_environment
    state['daemon_health'] = {'ok': False, 'daemon_enabled': True}
    with pytest.raises(installer.SetupError, match='codex agent login --device-auth'):
        invoke()
    assert state['running'], 'container/daemon must remain available for native login'
    assert not state['verified']
    assert calls.index(['docker', 'compose', 'up', '-d', 'agent']) < next(
        index for index, argv in enumerate(calls) if argv[-1] == installer._OPENCODE_DAEMON_PROBE)
    assert 'worklink-opencode-login' not in capsys.readouterr().out


@pytest.mark.parametrize('enabled', [False, True])
def test_setup_reports_effective_daemon_telemetry_and_login(setup_environment, capsys, enabled):
    deploy, args, state, calls, invoke = setup_environment
    state['daemon_health'] = {'ok': True, 'daemon_enabled': enabled,
                              'refresh_unverified': enabled, 'sensitive_telemetry_disabled': enabled}
    invoke()
    output = capsys.readouterr().out
    assert 'worklink-opencode-login' not in output
    assert ('Native login refresh is unverified' in output) is enabled
    assert ('telemetry is disabled because sensitive OTLP' in output) is enabled


@pytest.fixture
def upgrade_setup(setup_environment):
    """A saved deployment with a pinned source and fake Docker/Git boundaries."""
    deploy, args, state, calls, invoke = setup_environment
    invoke()
    state['running'] = True
    calls.clear()
    return deploy, args, state, calls, invoke


@pytest.mark.parametrize("flag,enabled", [
    (None, True), ("--factory-epics", True), ("--no-factory-epics", False),
])
def test_factory_epics_setup_renders_env_and_manifest(setup_environment, flag, enabled):
    deploy, args, state, calls, invoke = setup_environment
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    parsed = parser.parse_args(["cultivate", "setup", *([flag] if flag else [])])
    args.factory_epics = parsed.factory_epics
    invoke()
    assert f"MIMIR_FACTORY_EPICS_ENABLED={int(enabled)}\n" in (deploy / "compose.env").read_text()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["factory_epics"] is enabled
    for name, digest in manifest["generated_sha256"].items():
        assert hashlib.sha256((deploy / name).read_bytes()).hexdigest() == digest


@pytest.mark.parametrize("stored", [None, False, True])
def test_factory_epics_upgrade_preserves_saved_choice_without_force(upgrade_setup, stored):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest_path = deploy / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    if stored is None:
        manifest.pop("factory_epics")
    else:
        manifest["factory_epics"] = stored
    manifest_path.write_text(json.dumps(manifest))
    # Simulate older envs with no setting, or an explicit opt-out.
    env_path = deploy / "compose.env"
    lines = [line for line in env_path.read_text().splitlines()
             if not line.startswith("MIMIR_FACTORY_EPICS_ENABLED=")]
    if stored is not None:
        lines.append(f"MIMIR_FACTORY_EPICS_ENABLED={int(stored)}")
    env_path.write_text("\n".join(lines) + "\n")
    state["sha"] = "c" * 40
    args.mimir_version = "1.0.1"
    args.factory_epics = None
    assert args.force is False
    invoke()
    enabled = stored is not False
    upgraded = json.loads(manifest_path.read_text())
    assert upgraded["factory_epics"] is enabled
    assert upgraded["mimir_version"] == "1.0.1"
    assert f"MIMIR_FACTORY_EPICS_ENABLED={int(enabled)}\n" in env_path.read_text()
    assert upgraded["generated_sha256"].keys() == manifest["generated_sha256"].keys()
    for name, digest in upgraded["generated_sha256"].items():
        assert hashlib.sha256((deploy / name).read_bytes()).hexdigest() == digest


def test_factory_epics_setup_explicit_override_updates_all_env_lines(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    env_path = deploy / "compose.env"
    env_path.write_text(env_path.read_text() + "MIMIR_FACTORY_EPICS_ENABLED=1\n")
    for enabled in (False, True):
        args.factory_epics = enabled
        invoke()
        lines = [line for line in env_path.read_text().splitlines()
                 if line.startswith("MIMIR_FACTORY_EPICS_ENABLED=")]
        assert lines == [f"MIMIR_FACTORY_EPICS_ENABLED={int(enabled)}"] * 2
        assert json.loads((deploy / "manifest.json").read_text())["factory_epics"] is enabled


def test_factory_epics_setup_help_documents_both_flags(capsys):
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["cultivate", "setup", "--help"])
    assert exc.value.code == 0
    text = capsys.readouterr().out
    assert "--factory-epics" in text and "--no-factory-epics" in text
    assert "saved explicit choice" in " ".join(text.split())


@pytest.mark.parametrize("stored", ["false", 0, None, [], {}])
def test_factory_epics_invalid_manifest_refused_before_writes(upgrade_setup, stored):
    deploy, args, state, calls, invoke = upgrade_setup
    path = deploy / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["factory_epics"] = stored
    path.write_text(json.dumps(manifest))
    before = _deployment_snapshot(deploy)
    with pytest.raises(installer.SetupError, match="Invalid factory epics"):
        invoke()
    assert _deployment_snapshot(deploy) == before


def test_rust_focused_suite_upgrade_uses_generated_hashes(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    state['repository_files'] = {'rust-toolchain.toml': '[toolchain]\nchannel = "1.99.1"'}
    args.test_command = './tools/verify'
    current = installer._PROVISION
    start = current.index("if m.get('toolchain') == 'rust' and (old is None")
    end = current.index("# Back-fill only fields", start)
    previous = (current[:start] + current[end:]).replace(
        ", rust_focused_test_suites\n", "\n").replace(
        "'quick_gate_command', 'test_suites'}", "'quick_gate_command'}")
    with monkeypatch.context() as old:
        old.setattr(installer, '_PROVISION', previous)
        invoke()
    prior = (deploy / 'provision.py').read_bytes()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['generated_sha256']['provision.py'] == hashlib.sha256(prior).hexdigest()
    invoke()  # No --force: the recorded old bytes authorize this upgrade.
    upgraded = (deploy / 'provision.py').read_bytes()
    assert upgraded != prior and b"entry['test_suites'] = rust_focused_test_suites(" in upgraded
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['generated_sha256']['provision.py'] == hashlib.sha256(upgraded).hexdigest()
    (deploy / 'provision.py').write_bytes(upgraded + b'\n# operator edit\n')
    with pytest.raises(installer.SetupError, match='already differs'):
        invoke()


def _deployment_snapshot(deploy):
    return {
        path.relative_to(deploy).as_posix(): (
            hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mode & 0o777,
        )
        for path in deploy.rglob("*") if path.is_file()
    }


@pytest.mark.parametrize("failure", [
    "env", "worklink", "lease", "wheel", "resources", "previous-image", "previous-image-hash", "dockerignore",
])
def test_upgrade_preflight_failure_is_byte_identical_and_retryable(upgrade_setup, monkeypatch, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    (deploy / "operator-marker").write_bytes(b"preserve operator data\n")
    repair = lambda: None
    if failure == "env":
        args.bot_email = "different@example.com"
        repair = lambda: setattr(args, "bot_email", "bot@example.com")
        message = "conflicts on GH_USER_EMAIL"
    elif failure == "worklink":
        state["status"] = "ISSUE  STATE  ATTEMPT\n42 running 1"
        repair = lambda: state.update(status="No Worklink leaf runs or labeled issues.")
        message = "Agent is busy"
    elif failure == "lease":
        state["leases"] = '["org/repo#17"]'
        repair = lambda: state.update(leases="[]")
        message = "Agent is busy"
    elif failure == "wheel":
        # The second wheel must be checked before writing the missing first one.
        release = installer.resolve_release("1.0.1")
        path = deploy / "wheels" / release.cultivate.filename
        path.write_bytes(b"tampered")
        repair = path.unlink
        message = "Deployment wheel differs"
    elif failure == "resources":
        import mimir.plugin_dockerfile as dockerfile
        original = dockerfile.build_pypi_context
        def invalid(*a, **kw):
            raise ValueError("invalid wheel resources")
        monkeypatch.setattr(dockerfile, "build_pypi_context", invalid)
        repair = lambda: monkeypatch.setattr(dockerfile, "build_pypi_context", original)
        message = "Cannot assemble verified wheel"
    elif failure == "dockerignore":
        path = deploy / ".dockerignore"
        original = path.read_bytes()
        path.write_text("operator-edited\n")
        repair = lambda: path.write_bytes(original)
        message = "already differs"
    else:
        path = deploy / "build.sh"
        original = path.read_bytes()
        if failure == "previous-image-hash":
            manifest = json.loads((deploy / "manifest.json").read_text())
            path.write_bytes(original.replace(manifest["wheels"]["mimir-agent"]["sha256"].encode(), b"0" * 64))
        else:
            path.write_text("unrecognized previous image\n")
        repair = lambda: path.write_bytes(original)
        message = "Cannot identify previous agent image"
    before = _deployment_snapshot(deploy)
    writes = []
    original_write = installer._write
    original_bytes = Path.write_bytes
    def write(path, *a, **kw):
        writes.append(path)
        return original_write(path, *a, **kw)
    def write_bytes(path, *a, **kw):
        if path.is_relative_to(deploy):
            writes.append(path)
        return original_bytes(path, *a, **kw)
    with monkeypatch.context() as guarded:
        guarded.setattr(installer, "_write", write)
        guarded.setattr(Path, "write_bytes", write_bytes)
        with pytest.raises(installer.SetupError, match=message):
            invoke()
    assert _deployment_snapshot(deploy) == before
    assert writes == [], "preflight refusal must not write, even temporarily"
    assert not any(argv[:2] == ["docker", "build"] or argv[-2:] == ["stop", "agent"] for argv in calls)
    repair()
    calls.clear()
    invoke()
    assert not args.force
    assert json.loads((deploy / "manifest.json").read_text())["mimir_version"] == "1.0.1"
    assert sum(argv[:2] == ["docker", "build"] for argv in calls) == 2


@pytest.mark.parametrize("stored,requested", [
    ("org/repo", "Org/Repo"), ("Org/Repo", "org/repo"),
    ("org/repo", "other/repo"),
])
def test_upgrade_repo_slug_comparison(upgrade_setup, stored, requested):
    deploy, args, state, calls, invoke = upgrade_setup
    path = deploy / "compose.env"
    path.write_text(path.read_text().replace("GITHUB_REPOS=org/repo", "GITHUB_REPOS=" + stored))
    before = _deployment_snapshot(deploy)
    args.repo = requested
    args.mimir_version = "1.0.1"
    if stored.lower() != requested.lower():
        with pytest.raises(installer.SetupError, match="conflicts on GITHUB_REPOS"):
            invoke()
        assert _deployment_snapshot(deploy) == before
        args.repo = stored
    invoke()
    assert "GITHUB_REPOS=" + stored + "\n" in path.read_text()
    assert json.loads((deploy / "manifest.json").read_text())["slug"] == stored.lower()


@pytest.mark.parametrize("failure", ["build", "init", "provision", "up"])
def test_upgrade_late_failure_restores_files_and_allows_corrected_retry(upgrade_setup, monkeypatch, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    args.rotate_web_key = True
    (deploy / "owner-web-key").write_bytes(b"original-owner-key\n")
    before = _deployment_snapshot(deploy)
    directory_modes = {path: path.stat().st_mode & 0o777 for path in (deploy, deploy / "wheels")}
    original_setup = installer._setup
    def failing_setup(args, **kw):
        run = kw["run"]
        def fail_step(argv, **options):
            matches = {
                "build": argv[:2] == ["docker", "build"],
                "init": argv[-2:] == ["--rm", "init"],
                "provision": "compose.provision.yml" in argv,
                "up": argv[-3:] == ["up", "-d", "agent"],
            }
            if matches[failure]:
                raise installer.SetupError("deliberate failure")
            return run(argv, **options)
        return original_setup(args, **(kw | {"run": fail_step}))
    with monkeypatch.context() as guarded:
        guarded.setattr(installer, "_setup", failing_setup)
        with pytest.raises(installer.SetupError, match="Docker .* failed"):
            invoke()
    assert _deployment_snapshot(deploy) == before
    assert {path: path.stat().st_mode & 0o777 for path in directory_modes} == directory_modes
    assert installer._previous_image(deploy, json.loads((deploy / "manifest.json").read_text()))
    if failure == "provision":
        assert state["running"]
        stop = calls.index(["docker", "compose", "stop", "agent"])
        start = calls.index(["docker", "compose", "start", "agent"])
        assert stop < start
        assert not any(argv[-3:] == ["up", "-d", "agent"] for argv in calls)
    invoke()
    assert json.loads((deploy / "manifest.json").read_text())["mimir_version"] == "1.0.1"


@pytest.mark.parametrize("failure", ["exit", "timeout"])
def test_setup_force_build_failure_rolls_back_all_generated_files(upgrade_setup, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    args.force = True
    args.mimir_version = "1.0.1"
    args.factory_epics = False  # Change compose.env as well as the image settings.
    compose = deploy / "compose.yml"
    compose.write_text(compose.read_text() + "\n# operator edit\n")
    names = ("compose.yml", "compose.env", "manifest.json", "build.sh")
    before = {name: (deploy / name).read_bytes() for name in names}

    def fail(argv):
        if argv[:2] != ["docker", "build"] or "Dockerfile.toolchain" not in argv:
            return
        assert all((deploy / name).read_bytes() != before[name] for name in names)
        if failure == "timeout":
            raise subprocess.TimeoutExpired(argv, 7200)
        raise installer._CommandFailed("build exited", "fixture build error")

    state["fail"] = fail
    expected = ("Docker build failed" if failure == "exit"
                else r"Docker build \(agent toolchain layer\) timed out after 2 hours")
    with pytest.raises(installer.SetupError, match=expected):
        invoke()
    assert {name: (deploy / name).read_bytes() for name in names} == before
    assert sum(argv[:2] == ["docker", "build"] for argv in calls) == 2
    assert not any(argv[-2:] == ["stop", "agent"] or argv[-3:] == ["up", "-d", "agent"] for argv in calls)
    assert state["running"]


def test_first_setup_build_failure_keeps_generated_files(setup_environment):
    deploy, _, state, calls, invoke = setup_environment
    at_failure = {}

    def fail(argv):
        if argv[:2] == ["docker", "build"]:
            at_failure.update(_deployment_snapshot(deploy))
            raise installer._CommandFailed("build exited", "fixture build error")

    state["fail"] = fail
    with pytest.raises(installer.SetupError, match="Docker build failed"):
        invoke()
    assert {"compose.yml", "compose.env", "manifest.json", "build.sh", "Dockerfile.toolchain"} <= at_failure.keys()
    assert _deployment_snapshot(deploy) == at_failure
    assert len(calls) == 1 and calls[0][:2] == ["docker", "build"]


@pytest.mark.parametrize("force", [False, True], ids=["ordinary", "force"])
@pytest.mark.parametrize("step", ["root-build", "toolchain-build", "init", "provision"])
def test_upgrade_interrupt_before_up_restores_files(upgrade_setup, capsys, force, step):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    args.force = force
    before = _deployment_snapshot(deploy)
    interrupt = KeyboardInterrupt()

    def fail(argv):
        build = argv[:2] == ["docker", "build"]
        if {
            "root-build": build and "Dockerfile.toolchain" not in argv,
            "toolchain-build": build and "Dockerfile.toolchain" in argv,
            "init": argv[-2:] == ["--rm", "init"],
            "provision": "compose.provision.yml" in argv,
        }[step]:
            assert json.loads((deploy / "manifest.json").read_text())["mimir_version"] == "1.0.1"
            raise interrupt

    state["fail"] = fail
    with pytest.raises(KeyboardInterrupt) as caught:
        invoke()
    assert caught.value is interrupt
    assert _deployment_snapshot(deploy) == before
    assert state["running"]
    assert ["docker", "compose", "up", "-d", "agent"] not in calls
    stop = ["docker", "compose", "stop", "agent"]
    if step == "provision":
        assert calls.index(stop) < calls.index(["docker", "compose", "start", "agent"])
        output = capsys.readouterr().out
        assert "Setup interrupted; agent restarted on its previous image." in output
        assert "Provisioning failed" not in output
    else:
        assert stop not in calls


@pytest.mark.parametrize("filename", ["build.sh", "manifest.json"])
@pytest.mark.parametrize("initial_error", [KeyboardInterrupt, installer.SetupError])
def test_upgrade_second_interrupt_during_rollback_finishes_restore(
    upgrade_setup, monkeypatch, filename, initial_error
):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    args.force = True
    before = _deployment_snapshot(deploy)
    real_copy = installer.shutil.copy2
    interrupted = False

    def copy(source, destination, *args, **kwargs):
        nonlocal interrupted
        if Path(destination) == deploy / filename and not interrupted:
            interrupted = True
            Path(destination).write_bytes(b"partially restored")
            raise KeyboardInterrupt("interrupted during restore")
        return real_copy(source, destination, *args, **kwargs)

    def fail(argv):
        if argv[-2:] == ["--rm", "init"]:
            raise initial_error("initial failure during init")

    monkeypatch.setattr(installer.shutil, "copy2", copy)
    state["fail"] = fail
    with pytest.raises(KeyboardInterrupt, match="interrupted during restore"):
        invoke()
    assert interrupted
    assert _deployment_snapshot(deploy) == before
    assert state["running"]

    del state["fail"]
    invoke()
    assert json.loads((deploy / "manifest.json").read_text())["mimir_version"] == "1.0.1"


@pytest.mark.parametrize("failure", ["timeout", "exit", "interrupt"])
def test_setup_recovers_previous_agent_after_stop_failure(upgrade_setup, monkeypatch, capsys, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    before = _deployment_snapshot(deploy)
    stop = ["docker", "compose", "stop", "agent"]
    start = ["docker", "compose", "start", "agent"]
    capsys.readouterr()

    def docker_stop(argv, **kwargs):
        assert argv == stop
        assert kwargs["timeout"] == 1200
        if calls.count(stop) == 1:
            # The client is gone, but the daemon has yet to finish stopping.
            if failure == "timeout":
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"], output=b"private-stop-output")
            if failure == "interrupt":
                raise KeyboardInterrupt()
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr="private-stop-output")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    def stop_or_check_start(argv):
        if argv == stop:
            installer._run(argv, cwd=deploy)
        if argv == start:
            assert not state["running"], "the daemon must finish stopping before start"

    monkeypatch.setattr(installer.subprocess, "run", docker_stop)
    state["fail"] = stop_or_check_start
    if failure == "interrupt":
        with pytest.raises(KeyboardInterrupt):
            invoke()
        reason = "Setup interrupted"
    else:
        message = "Docker stop timed out after 20 minutes" if failure == "timeout" else "Docker stop failed"
        with pytest.raises(installer.SetupError, match=message) as caught:
            invoke()
        assert "private-stop-output" not in str(caught.value)
        reason = "Stopping the agent failed"
    assert calls[-3:] == [stop, stop, start]
    assert not any("compose.provision.yml" in argv or argv[2:3] == ["up"] for argv in calls)
    assert state["running"]
    assert _deployment_snapshot(deploy) == before
    output = capsys.readouterr().out
    assert f"{reason}; agent restarted on its previous image." in output
    assert "Provisioning failed" not in output
    assert "private-stop-output" not in output


def test_setup_failed_stop_retry_reports_manual_recovery(upgrade_setup, capsys):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    before = _deployment_snapshot(deploy)
    stop = ["docker", "compose", "stop", "agent"]

    def fail(argv):
        if argv == stop:
            if calls.count(stop) == 1:
                raise subprocess.TimeoutExpired(argv, 1200)
            raise installer.SetupError("deliberate stop error")

    state["fail"] = fail
    with pytest.raises(installer.SetupError, match="Docker stop timed out"):
        invoke()
    assert calls[-2:] == [stop, stop]
    assert ["docker", "compose", "start", "agent"] not in calls
    assert _deployment_snapshot(deploy) == before
    output = capsys.readouterr().out
    assert "the previous agent could not be restarted" in output
    assert "run docker compose start agent" in output


@pytest.mark.parametrize("initial_error", [KeyboardInterrupt, installer.SetupError])
def test_setup_second_interrupt_during_restart_reports_manual_recovery(upgrade_setup, capsys, initial_error):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    before = _deployment_snapshot(deploy)
    start = ["docker", "compose", "start", "agent"]

    def fail(argv):
        if "compose.provision.yml" in argv:
            raise initial_error("initial failure during provision")
        if argv == start:
            raise KeyboardInterrupt("interrupted during start")

    state["fail"] = fail
    with pytest.raises(KeyboardInterrupt, match="interrupted during start"):
        invoke()
    assert calls[-1] == start
    assert not state["running"]
    assert _deployment_snapshot(deploy) == before
    output = capsys.readouterr().out
    assert "Setup interrupted; the previous agent could not be restarted" in output
    assert "run docker compose start agent" in output
    assert "Provisioning failed" not in output


@pytest.mark.parametrize("failure", [
    "up-timeout", "up-interrupt", "daemon", "daemon-timeout", "container", "key", "verification",
])
def test_setup_post_replacement_failure_keeps_new_files(upgrade_setup, monkeypatch, capsys, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    old_manifest = json.loads((deploy / "manifest.json").read_text())
    verified_before = len(state["verified"])
    args.mimir_version = "1.0.1"
    args.force = failure in {"up-timeout", "up-interrupt", "daemon-timeout"}
    args.rotate_web_key = failure in {"container", "key"}
    capsys.readouterr()
    original_setup = installer._setup
    original_copy = installer.shutil.copy2
    restored = []
    at_failure = {}
    def copy(source, destination, *a, **kw):
        if Path(destination).is_relative_to(deploy):
            restored.append(Path(destination))
        return original_copy(source, destination, *a, **kw)
    def refuse(message):
        at_failure.update(_deployment_snapshot(deploy))
        # The hint must precede readiness, key retrieval, and verification.
        assert "image: " + old_manifest["layer_tag"] in capsys.readouterr().out
        raise installer.SetupError(message)
    def failing_setup(args, **kw):
        run = kw["run"]
        def fail_after_up(argv, **options):
            if failure in {"up-timeout", "up-interrupt"} and argv[-3:] == ["up", "-d", "agent"]:
                run(argv, **options)  # Docker already started the new container.
                at_failure.update(_deployment_snapshot(deploy))
                if failure == "up-interrupt":
                    raise KeyboardInterrupt("interrupted at Docker up")
                raise subprocess.TimeoutExpired(argv, 1200)
            if failure == "daemon-timeout" and argv[-1] == installer._OPENCODE_DAEMON_PROBE:
                at_failure.update(_deployment_snapshot(deploy))
                raise subprocess.TimeoutExpired(argv, 1200)
            if failure == "daemon" and argv[-1] == installer._OPENCODE_DAEMON_PROBE:
                refuse("deliberate daemon failure")
            if failure == "container" and argv[-3:] == ["ps", "-q", "agent"] and any(
                    call[-3:] == ["up", "-d", "agent"] for call in calls):
                # Return an invalid id to exercise the production refusal.
                at_failure.update(_deployment_snapshot(deploy))
                assert "image: " + old_manifest["layer_tag"] in capsys.readouterr().out
                return ""
            return run(argv, **options)
        def fail_verify(*a, **options):
            refuse("deliberate verification failure")
        return original_setup(args, **(kw | {"run": fail_after_up,
                                             **({"verify": fail_verify} if failure == "verification" else {})}))
    def fail_key(argv, **kw):
        kw["stdout"].write(b"partial-new-key\n")
        at_failure.update(_deployment_snapshot(deploy))
        assert "image: " + old_manifest["layer_tag"] in capsys.readouterr().out
        return subprocess.CompletedProcess(argv, 1)
    with monkeypatch.context() as guarded:
        guarded.setattr(installer, "_setup", failing_setup)
        guarded.setattr(installer.shutil, "copy2", copy)
        if failure == "key":
            guarded.setattr(installer.subprocess, "run", fail_key)
        expected = KeyboardInterrupt if failure == "up-interrupt" else installer.SetupError
        with pytest.raises(expected, match={
            "up-timeout": "Docker up timed out after 20 minutes",
            "up-interrupt": "interrupted at Docker up",
            "daemon": "deliberate daemon failure", "daemon-timeout": "OpenCode daemon verification timed out after 20 minutes",
            "container": "Cannot locate running agent",
            "key": "Could not retrieve owner web key", "verification": "deliberate verification failure",
        }[failure]):
            invoke()
    assert state["running"]
    assert any(argv[-3:] == ["up", "-d", "agent"] for argv in calls)
    assert restored == []
    after = _deployment_snapshot(deploy)
    # Key IO is buffered until the fake subprocess returns; it is deliberately
    # incomplete here, but must not be restored to the previous key either.
    if failure == "key":
        assert (deploy / "owner-web-key").read_bytes() == b"partial-new-key\n"
        at_failure.pop("owner-web-key")
        after.pop("owner-web-key")
    assert after == at_failure
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["mimir_version"] == "1.0.1"
    assert manifest["layer_tag"] != old_manifest["layer_tag"]
    assert yaml.safe_load((deploy / "compose.yml").read_text())["services"]["agent"]["image"] == manifest["layer_tag"]
    assert len(state["verified"]) == verified_before


@pytest.mark.parametrize("error_type", [subprocess.TimeoutExpired, KeyboardInterrupt])
def test_setup_build_timeout_or_interrupt_terminates_process_group(tmp_path, monkeypatch, error_type):
    processes = []
    # The child signals readiness, then blocks until killed or released by test
    # teardown. EOF on the test's socket proves the child lost its open endpoint,
    # even on systems where a dead orphan's PID can still be a zombie.
    child = "import os, sys; fd = int(sys.argv[1]); os.write(fd, b'R'); os.read(fd, 1)"
    leader = """
import os, subprocess, sys
child, fd = sys.argv[1:]
process = subprocess.Popen([sys.executable, "-c", child, fd], pass_fds=(int(fd),))
os.close(int(fd))
process.wait()
"""
    observer, build_socket = socket.socketpair()
    timeout_error = subprocess.TimeoutExpired(["docker", "build", "private-argument"], 7200,
                                              output=b"private-build-output", stderr=b"private-token")
    failure = timeout_error if error_type is subprocess.TimeoutExpired else KeyboardInterrupt()

    class StandInBuild(subprocess.Popen):
        def __init__(self, argv, **kwargs):
            assert argv[:2] == ["docker", "build"]
            assert kwargs["start_new_session"]
            fd = build_socket.fileno()
            super().__init__([sys.executable, "-c", leader, child, str(fd)], pass_fds=(fd,), **kwargs)
            processes.append(self)
            build_socket.close()

        def communicate(self, *, timeout):
            assert timeout == 7200
            observer.settimeout(SUBPROCESS_HANG_GUARD_SECONDS)
            assert observer.recv(1) == b"R", "build child never became ready"
            raise failure

        def wait(self, timeout=None):
            # Bound Popen.__exit__ even if setup fails to kill the group.
            return super().wait(timeout=HANG_GUARD_SECONDS if timeout is None else timeout)

    monkeypatch.setattr(installer.subprocess, "Popen", StandInBuild)
    try:
        expected = installer.SetupError if error_type is subprocess.TimeoutExpired else KeyboardInterrupt
        with pytest.raises(expected) as caught:
            installer._run_step("Docker build (Mimir root image)", installer._run, ["docker", "build", "."], cwd=tmp_path)
        assert [process.wait() for process in processes] == [-signal.SIGKILL]
        observer.settimeout(HANG_GUARD_SECONDS)
        try:
            assert observer.recv(1) == b"", "setup left the build child running"
        except TimeoutError:
            pytest.fail("setup left the build child running")
        if error_type is subprocess.TimeoutExpired:
            assert str(caught.value) == (
                "Docker build (Mimir root image) timed out after 2 hours. "
                "Finished image layers are cached, so retrying setup will continue from there."
            )
        else:
            assert caught.value is failure
    finally:
        # Releasing the socket also unblocks the child if only its leader died.
        observer.close()
        build_socket.close()
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait()


@pytest.mark.parametrize("kill_error", [ProcessLookupError, PermissionError])
@pytest.mark.parametrize("error_type", [subprocess.TimeoutExpired, KeyboardInterrupt])
def test_setup_build_cleanup_preserves_original_timeout_or_interrupt(monkeypatch, kill_error, error_type):
    argv = ["docker", "build", "."]
    failure = subprocess.TimeoutExpired(argv, 7200) if error_type is subprocess.TimeoutExpired else KeyboardInterrupt()

    def communicate(*, timeout):
        assert timeout == 7200
        # The leader exited, but a child could still be holding the output open.
        raise failure

    leader = SimpleNamespace(pid=101, returncode=0, communicate=communicate)
    signals = []

    def killpg(pid, sig):
        signals.append((pid, sig))
        raise kill_error()

    monkeypatch.setattr(installer.subprocess, "Popen", lambda *a, **kw: contextlib.nullcontext(leader))
    monkeypatch.setattr(installer.os, "killpg", killpg)
    with pytest.raises(error_type) as caught:
        installer._run_image_build(argv, cwd=None, env=None)
    assert caught.value is failure
    assert signals == [(leader.pid, signal.SIGKILL)]


def test_setup_provision_timeout_uses_default_limit_without_output(upgrade_setup, monkeypatch):
    deploy, args, state, calls, invoke = upgrade_setup

    def expire(argv, **kwargs):
        assert kwargs["timeout"] == 1200
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"],
                                        output=b"private-stdout", stderr=b"private-stderr")

    def fail(argv):
        if "compose.provision.yml" in argv:
            installer._run(argv, cwd=deploy)

    state["fail"] = fail
    monkeypatch.setattr(installer.subprocess, "run", expire)
    with pytest.raises(installer.SetupError) as caught:
        invoke()
    assert str(caught.value) == (
        "Docker provision timed out after 20 minutes. "
        "Finished image layers are cached, so retrying setup will continue from there."
    )
    assert state["running"]


@pytest.mark.parametrize("step,marker", [
    ("Codex subscription login check", installer._CODEX_LOGIN_PROBE),
    ("System package verification", "dpkg-query"),
    ("Project tool image verification", "--network"),
    ("Worklink status check", "--json"),
    ("Existing agent status check", "ps"),
], ids=["codex", "system-package", "project-tools", "worklink", "existing-agent"])
def test_setup_step_timeout_reports_step_and_limit_without_output(upgrade_setup, monkeypatch, capsys, step, marker):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    args.cultivate_action = "setup"
    before = _deployment_snapshot(deploy)
    capsys.readouterr()
    if step == "Codex subscription login check":
        args.model_spec = "codex-plus:gpt-5.6-luna"
        args.force = True
    elif step == "System package verification":
        args.system_packages = "jq"

        def verify(deploy, _port, _repo, _key, _kind, _version, packages, _alert):
            installer._verify_system_packages(deploy, packages)

        state["verify"] = verify
    elif step == "Project tool image verification":
        from test_project_tools import NPM, declaration

        state["repository_files"][".mimir/tools.toml"] = declaration(NPM).decode()

    def expire(argv, **kwargs):
        assert marker in argv
        assert kwargs["timeout"] == 1200
        raise subprocess.TimeoutExpired([*argv, "private-argument"], kwargs["timeout"],
                                        output=b"private-stdout", stderr=b"private-stderr")

    def fail(argv):
        if marker in argv:
            installer._run(argv, cwd=deploy)

    state["fail"] = fail
    monkeypatch.setattr(installer.subprocess, "run", expire)
    monkeypatch.setattr(installer, "setup", lambda _: invoke())
    assert installer.dispatch(args) == 1
    output = capsys.readouterr()
    assert output.err == (
        f"setup: {step} timed out after 20 minutes. "
        "Finished image layers are cached, so retrying setup will continue from there.\n"
    )
    assert "private-" not in output.out
    assert state["running"]
    if step != "System package verification":
        assert _deployment_snapshot(deploy) == before
        assert not (deploy / "codex").exists()
        assert ["docker", "compose", "stop", "agent"] not in calls


@pytest.mark.parametrize("failure,expected", [
    (subprocess.TimeoutExpired(["docker", "compose", "private-argument"], 90,
                               output=b"private-stdout", stderr=b"private-stderr"),
     "Setup command timed out after 90 seconds. Finished image layers are cached, so retrying setup will continue from there."),
    (PermissionError("private-path"), "I/O timed out or failed; check deployment permissions and retry."),
], ids=["unwrapped-timeout", "io-error"])
def test_setup_dispatch_timeout_fallback_and_io_error(setup_environment, monkeypatch, capsys, failure, expected):
    _, args, *_ = setup_environment
    args.cultivate_action = "setup"

    def fail(args):
        raise failure

    monkeypatch.setattr(installer, "_license_gate", fail)
    assert installer.dispatch(args) == 1
    assert capsys.readouterr().err == f"setup: {expected}\n"


@pytest.mark.parametrize("failure", ["copy", "unlink", "chmod", "rmdir"])
def test_deployment_restore_is_best_effort_and_preserves_original(tmp_path, monkeypatch, failure):
    deploy = tmp_path / "deploy"
    deploy.mkdir(mode=0o700)
    first = deploy / "first"
    last = deploy / "last"
    first.write_bytes(b"old-first")
    last.write_bytes(b"old-last")
    first.chmod(0o640)
    last.chmod(0o600)
    missing = deploy / "created"
    directory = deploy / "created-directory"
    paths = [first, missing, last]
    directories = [deploy, directory]
    error = installer.SetupError("original setup failure")
    original_copy = installer.shutil.copy2
    original_unlink = Path.unlink
    original_chmod = Path.chmod
    def copy(source, destination, *a, **kw):
        if failure == "copy" and Path(destination) == first:
            raise OSError("restore copy failed")
        return original_copy(source, destination, *a, **kw)
    def unlink(path, *a, **kw):
        if failure == "unlink" and path == missing:
            raise OSError("restore unlink failed")
        return original_unlink(path, *a, **kw)
    def chmod(path, *a, **kw):
        if failure == "chmod" and path == directory:
            raise OSError("restore chmod failed")
        return original_chmod(path, *a, **kw)
    if failure == "chmod":
        directory.mkdir(mode=0o700)
    with pytest.raises(installer.SetupError, match="original setup failure.*File rollback incomplete") as caught:
        with installer._deployment_update(deploy, paths, directories):
            first.write_bytes(b"new-first")
            last.write_bytes(b"new-last")
            first.chmod(0o600)
            last.chmod(0o644)
            missing.write_bytes(b"new-file")
            deploy.chmod(0o755)
            if failure == "rmdir":
                directory.mkdir()
                (directory / "external-data").write_bytes(b"preserve")
            monkeypatch.setattr(installer.shutil, "copy2", copy)
            monkeypatch.setattr(Path, "unlink", unlink)
            monkeypatch.setattr(Path, "chmod", chmod)
            raise error
    assert caught.value is error
    failed_path = {"copy": first, "unlink": missing, "chmod": directory, "rmdir": directory}[failure]
    assert str(failed_path) in str(error)
    assert last.read_bytes() == b"old-last"
    assert last.stat().st_mode & 0o777 == 0o600
    assert deploy.stat().st_mode & 0o777 == 0o700
    if failure != "copy":
        assert first.read_bytes() == b"old-first"
        assert first.stat().st_mode & 0o777 == 0o640
    if failure != "unlink":
        assert not missing.exists()
    if failure == "rmdir":
        assert (directory / "external-data").read_bytes() == b"preserve"


@pytest.mark.parametrize("name", [
    "Dockerfile.toolchain", "compose.env", ".dockerignore", "manifest.json",
    "owner-web-key", "wheels", "wheel",
])
def test_upgrade_refuses_symlink_before_writes(upgrade_setup, monkeypatch, name):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = "1.0.1"
    if name == "wheel":
        wheel = installer.resolve_release("1.0.1").cultivate
        name = "wheels/" + wheel.filename
        (deploy / name).write_bytes(wheel.data)
    path = deploy / name
    target = deploy.parent / ("saved-" + name.replace("/", "-"))
    path.rename(target)
    path.symlink_to(target)
    before = _deployment_snapshot(deploy)
    with monkeypatch.context() as guarded:
        guarded.setattr(installer, "_write", lambda *a, **kw: pytest.fail("write before path rejection"))
        with pytest.raises(installer.SetupError, match="regular file|non-regular|real directory"):
            invoke()
    assert _deployment_snapshot(deploy) == before
    assert path.is_symlink()
    path.unlink()
    target.rename(path)
    invoke()
    assert json.loads((deploy / "manifest.json").read_text())["mimir_version"] == "1.0.1"


def test_upgrade_rewrites_owned_files_preserves_state_and_prints_rollback(upgrade_setup, capsys):
    deploy, args, state, calls, invoke = upgrade_setup
    old = SHA
    previous = json.loads((deploy / 'manifest.json').read_text())
    old_tag = previous['layer_tag']
    old_wheels = previous['wheels']
    assert previous['mimir_version'] == VERSION
    state['sha'] = 'c' * 40
    args.mimir_version = '1.0.1'
    env = (deploy / 'compose.env').read_bytes()
    key = (deploy / 'owner-web-key').read_bytes()
    (deploy / 'persisted-volume-marker').write_text('untouched')
    invoke()
    output = capsys.readouterr().out
    manifest = json.loads((deploy / 'manifest.json').read_text())
    new_tag = manifest['layer_tag']
    assert manifest['mimir_version'] == '1.0.1'
    for name in ('mimir-agent', 'mimir-cultivate'):
        assert manifest['wheels'][name]['sha256'] == hashlib.sha256((name + '1.0.1').encode()).hexdigest()
        assert manifest['wheels'][name]['sha256'] != old_wheels[name]['sha256']
    expected_identity = installer._image_identity(
        '1.0.1', manifest['wheels'], installer._DOCKER_ARCHITECTURES[manifest['docker_platform']])
    assert new_tag == ('mimir-cultivate-agent:' + expected_identity + '-'
                       + manifest['toolchain'] + manifest['toolchain_version'].replace('.', '-'))
    assert new_tag != old_tag
    assert 'Upgrading 1.0.0rc2 -> 1.0.1' in output
    assert 'Previous agent image retained: ' + old_tag in output
    assert 'docker compose -f compose.yml -f <(printf' in output
    assert "image: " + old_tag + "\\n') up -d --force-recreate --no-deps agent" in output
    assert yaml.safe_load((deploy / 'compose.yml').read_text())['services']['agent']['image'] == new_tag
    assert (deploy / 'compose.env').read_bytes() == env
    assert (deploy / 'owner-web-key').read_bytes() == key
    assert (deploy / 'persisted-volume-marker').read_text() == 'untouched'
    assert not any('down' in argv or 'volume' in argv or '-v' in argv for argv in calls)
    assert sum(argv[:2] == ['docker', 'build'] for argv in calls) == 2
    assert any(argv[-2:] == ['--rm', 'init'] for argv in calls)
    assert any('compose.provision.yml' in argv for argv in calls)
    assert any(argv[-3:] == ['up', '-d', 'agent'] for argv in calls)
    assert manifest['review_tests'] == 'targeted'
    hashes = manifest['generated_sha256']
    assert set(hashes) == {'compose.yml', 'provision.py', 'compose.provision.yml', '.gitignore', 'build_context.py'}
    assert all(hashes[name] == hashlib.sha256((deploy / name).read_bytes()).hexdigest() for name in hashes)


@pytest.mark.parametrize("cron", ["", "0 * * * *"])
def test_upgrade_preserves_operator_reaper_cron(upgrade_setup, cron):
    deploy, args, state, calls, invoke = upgrade_setup
    path = deploy / 'compose.env'
    original = path.read_text() + f'MIMIR_WORKLINK_REAPER_CRON={cron}\n'
    path.write_text(original)
    invoke()
    assert path.read_text() == original


def test_setup_stops_agent_for_provision_and_reports_skill_upgrade(upgrade_setup, capsys):
    deploy, args, state, calls, invoke = upgrade_setup
    state['provision_output'] = ('Upgraded skill cultivate:github-poller '
                                 '(0.9.10-2026 -> 2057-auto-review)\nSETUP_CHANGED=1')
    invoke()
    output = capsys.readouterr().out
    assert output.count('Upgraded skill cultivate:github-poller (0.9.10-2026 -> 2057-auto-review)') == 1
    stop = calls.index(['docker', 'compose', 'stop', 'agent'])
    provision = next(i for i, argv in enumerate(calls) if 'compose.provision.yml' in argv)
    up = calls.index(['docker', 'compose', 'up', '-d', 'agent'])
    assert stop < provision < up
    assert not any(argv[-2:] == ['restart', 'agent'] for argv in calls)


@pytest.mark.parametrize('was_running', [True, False])
@pytest.mark.parametrize('no_start', [True, False])
@pytest.mark.parametrize('failure', [
    'Modified Cultivate skill cultivate:review; reconcile it or run '
    'mimir skills install cultivate:review --restore.',
    'unclassified provision failure',
])
def test_setup_restores_previous_running_state_on_provision_failure(
        upgrade_setup, capsys, was_running, no_start, failure):
    deploy, args, state, calls, invoke = upgrade_setup
    capsys.readouterr()
    state['running'] = was_running
    state['provision_failure'] = failure
    state['sha'] = 'c' * 40
    args.no_start = no_start
    expected = failure if failure.startswith('Modified Cultivate skill') else 'Docker provision failed'
    with pytest.raises(installer.SetupError, match=re.escape(expected)):
        invoke()
    assert state['running'] is was_running
    assert not any(argv[-3:] == ['up', '-d', 'agent'] for argv in calls)
    assert not any(argv[-2:] == ['restart', 'agent'] for argv in calls)
    provision = next(i for i, argv in enumerate(calls) if 'compose.provision.yml' in argv)
    if was_running:
        assert calls.index(['docker', 'compose', 'stop', 'agent']) < provision
        assert calls.index(['docker', 'compose', 'start', 'agent']) > provision
        assert 'agent restarted on its previous image' in capsys.readouterr().out
    else:
        assert ['docker', 'compose', 'stop', 'agent'] not in calls
        assert ['docker', 'compose', 'start', 'agent'] not in calls
        assert 'agent restarted' not in capsys.readouterr().out


def test_setup_preserves_provision_error_when_previous_agent_cannot_start(upgrade_setup, capsys):
    deploy, args, state, calls, invoke = upgrade_setup
    state['provision_failure'] = 'Modified Cultivate skill cultivate:review; reconcile it.'
    state['start_failure'] = 'private subprocess output'
    with pytest.raises(installer.SetupError, match='Modified Cultivate skill cultivate:review'):
        invoke()
    assert ['docker', 'compose', 'start', 'agent'] in calls
    assert state['running'] is False
    output = capsys.readouterr().out
    assert 'previous agent could not be restarted' in output
    assert 'private subprocess output' not in output


def test_failed_provision_reports_only_known_modified_skill(monkeypatch):
    def result(stdout):
        monkeypatch.setattr(installer.subprocess, 'run', lambda *a, **kw: subprocess.CompletedProcess(
            a[0], 1, stdout=stdout, stderr='private-token-in-stderr'))
        with pytest.raises(installer.SetupError) as exc:
            installer._run(['docker', 'compose', 'run'])
        assert 'private-token-in-stderr' not in str(exc.value)
        return str(exc.value)

    assert 'mimir skills install cultivate:github-poller --restore' in result('CULTIVATE_SKILL_MODIFIED:github-poller\n')
    assert 'mimir skills install' not in result('CULTIVATE_SKILL_MODIFIED:untrusted\n')


@pytest.mark.parametrize('name', ['compose.yml', 'provision.py', 'compose.provision.yml', '.gitignore'])
def test_upgrade_refuses_operator_edits_until_forced(upgrade_setup, name):
    deploy, args, state, calls, invoke = upgrade_setup
    path = deploy / name
    path.write_text(path.read_text() + '\n# operator edit\n')
    state['sha'] = 'c' * 40
    with pytest.raises(installer.SetupError, match=re.escape(f'{path} already differs')):
        invoke()
    assert not calls and '# operator edit' in path.read_text()
    args.force = True
    invoke()
    assert '# operator edit' not in path.read_text()


@pytest.mark.parametrize('force', [False, True])
def test_source_era_upgrade_refused_before_deployment_writes(upgrade_setup, force):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / 'manifest.json').read_text())
    manifest.pop('mimir_install_mode')
    manifest['source_sha'] = SHA
    (deploy / 'manifest.json').write_text(json.dumps(manifest))
    before = {p.relative_to(deploy): p.read_bytes() for p in deploy.rglob('*') if p.is_file()}
    args.force = force
    with pytest.raises(installer.SetupError, match='Source-era Cultivate deployments cannot be upgraded'):
        invoke()
    assert not calls
    assert {p.relative_to(deploy): p.read_bytes() for p in deploy.rglob('*') if p.is_file()} == before


def test_missing_generated_hashes_refused_even_with_force(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / 'manifest.json').read_text())
    manifest.pop('generated_sha256')
    (deploy / 'manifest.json').write_text(json.dumps(manifest))
    args.force = True
    with pytest.raises(installer.SetupError, match='Previous generated file hashes are missing'):
        invoke()
    assert not calls


@pytest.mark.parametrize('reason', ['Cannot reach PyPI', 'No common compatible, non-yanked PyPI wheel release'])
def test_release_resolution_refuses_without_deployment_or_docker_writes(setup_environment, monkeypatch, reason):
    deploy, args, state, calls, invoke = setup_environment
    def unavailable(version=None, *, architecture="x86_64"):
        raise installer.ReleaseError(reason)
    monkeypatch.setattr(installer, 'resolve_release', unavailable)
    with pytest.raises(installer.ReleaseError, match=reason):
        invoke()
    assert not deploy.exists() and not calls


def test_rerun_preserves_saved_release_unless_explicitly_changed(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    before = json.loads((deploy / 'manifest.json').read_text())
    state['sha'] = 'c' * 40  # fake index now offers a newer release
    invoke()
    after = json.loads((deploy / 'manifest.json').read_text())
    assert after['mimir_version'] == before['mimir_version']
    assert after['wheels'] == before['wheels']
    args.mimir_version = '1.0.1'
    invoke()
    assert json.loads((deploy / 'manifest.json').read_text())['mimir_version'] == '1.0.1'


@pytest.mark.parametrize("changed", ["hash", "filename", "missing_wheels"])
def test_rerun_refuses_changed_saved_wheels_before_mutation(upgrade_setup, monkeypatch, changed):
    from dataclasses import replace
    deploy, args, state, calls, invoke = upgrade_setup
    before = {path.name: path.read_bytes() for path in deploy.iterdir() if path.is_file()}
    resolver = installer.resolve_release
    if changed == "missing_wheels":
        manifest = json.loads((deploy / "manifest.json").read_text())
        del manifest["wheels"]
        (deploy / "manifest.json").write_text(json.dumps(manifest))
        before["manifest.json"] = (deploy / "manifest.json").read_bytes()
    else:
        def altered(*args, **kwargs):
            pair = resolver(*args, **kwargs)
            wheel = replace(pair.agent, **({"sha256": "0" * 64} if changed == "hash" else
                                          {"filename": pair.agent.filename.replace("-py3", "-1-py3")}))
            return replace(pair, agent=wheel)
        monkeypatch.setattr(installer, "resolve_release", altered)
    with pytest.raises(installer.SetupError, match="Resolved wheels differ"):
        invoke()
    assert not calls
    assert {path.name: path.read_bytes() for path in deploy.iterdir() if path.is_file()} == before


def test_rerun_refuses_missing_saved_version(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / "manifest.json").read_text())
    del manifest["mimir_version"]
    (deploy / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(installer.SetupError, match="Missing exact Mimir version"):
        invoke()
    assert not calls


def test_explicit_version_and_source_free_artifact_inventory(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    args.mimir_version = '2.0.0rc1'
    invoke()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['mimir_install_mode'] == 'pypi'
    assert manifest['mimir_version'] == '2.0.0rc1'
    assert set(manifest['wheels']) == {'mimir-agent', 'mimir-cultivate'}
    for package, wheel in manifest['wheels'].items():
        archive = deploy / 'wheels' / wheel['filename']
        assert hashlib.sha256(archive.read_bytes()).hexdigest() == wheel['sha256']
    for name in ('build.sh', 'compose.yml', 'compose.provision.yml'):
        text = (deploy / name).read_text()
        assert '2.0.0rc1' in text
        assert all(wheel['sha256'] in text for wheel in manifest['wheels'].values())
        assert not any(item in text for item in ('MIMIR_GIT_REF', 'MIMIR_CONTROLLER_COMMIT',
                                                  'MIMIR_EXECUTOR_COMMIT', 'github.com/SquashMerge/mimir'))
    root_build, = (argv for argv in calls if argv[:2] == ['docker', 'build'] and
                   'MIMIR_INSTALL_MODE=pypi' in argv)
    assert root_build[-1] != '.' and not root_build[-1].startswith('https://')
    assert 'MIMIR_VERSION=2.0.0rc1' in root_build
    assert 'MIMIR_PLUGIN_SELECTION=cultivate' in root_build
    assert 'CHAINLINK_ARTIFACT_STAGE=chainlink-build' in root_build
    assert 'MIMIR_EXTRAS=local-embeddings,mcp,openai' in root_build


def test_arm_deployment_selects_arm_wheels_and_pins_both_builds(setup_environment, monkeypatch):
    from test_release_resolver import index, wheel

    deploy, args, state, calls, invoke = setup_environment
    args.platform = 'linux/arm64'
    arm = (wheel('mimir-agent', '2.0.0', tag='cp311-cp311-manylinux_2_28_aarch64'),
           wheel('mimir-cultivate', '2.0.0', dependency='2.0.0',
                 tag='cp311-cp311-manylinux_2_28_aarch64'))
    x86 = (wheel('mimir-agent', '2.0.0', tag='cp311-cp311-manylinux_2_28_x86_64'),
           wheel('mimir-cultivate', '2.0.0', dependency='2.0.0',
                 tag='cp311-cp311-manylinux_2_28_x86_64'))
    fetch, _ = index({'2.0.0': [x86[0], arm[0]]}, {'2.0.0': [x86[1], arm[1]]})
    from mimir_cultivate.release_resolver import resolve_release as real_resolver
    monkeypatch.setattr(installer, 'resolve_release',
                        lambda version=None, *, architecture: real_resolver(version, fetch=fetch, architecture=architecture))
    invoke()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['docker_platform'] == 'linux/arm64'
    for name, selected in zip(('mimir-agent', 'mimir-cultivate'), arm):
        assert manifest['wheels'][name]['sha256'] == selected['digests']['sha256']
        assert hashlib.sha256((deploy / 'wheels' / selected['filename']).read_bytes()).hexdigest() == selected['digests']['sha256']
    assert all('x86_64' not in entry['filename'] for entry in manifest['wheels'].values())
    builds = [argv for argv in calls if argv[:2] == ['docker', 'build']]
    assert len(builds) == 2
    assert all(argv[2:4] == ['--platform', 'linux/arm64'] for argv in builds)
    assert 'BASE_IMAGE=' + installer._PYTHON_BASE_IMAGE in builds[0]
    script = (deploy / 'build.sh').read_text()
    assert script.count('docker build --platform linux/arm64') == 2
    assert 'BASE_IMAGE=' + installer._PYTHON_BASE_IMAGE in script
    args.platform = None
    monkeypatch.setattr(installer.platform, 'machine', lambda: 'x86_64')
    calls.clear()
    invoke()
    assert json.loads((deploy / 'manifest.json').read_text())['docker_platform'] == 'linux/arm64'
    assert all(argv[2:4] == ['--platform', 'linux/arm64'] for argv in calls if argv[:2] == ['docker', 'build'])


def test_unsupported_platform_fails_before_effects(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    args.platform = 'linux/ppc64le'
    monkeypatch.setattr(installer, '_license_gate', lambda args: pytest.fail('license side effect'))
    with pytest.raises(installer.SetupError, match='Unsupported Docker platform'):
        invoke()
    assert not deploy.exists() and not calls


def test_saved_build_runs_without_host_mimir_or_python(setup_environment, monkeypatch, tmp_path):
    import io
    import zipfile
    from mimir.plugin_dockerfile import _S6_FILES, _CONTEXT_SCRIPTS
    from mimir_cultivate.release_resolver import ReleasePair, Wheel

    version = '2.0.0rc1'
    def wheel(name, entries):
        filename = name.replace('-', '_') + f'-{version}-py3-none-any.whl'
        data = io.BytesIO()
        with zipfile.ZipFile(data, 'w') as archive:
            for member in entries:
                archive.writestr(member, f'{name}:{member}')
        content = data.getvalue()
        return Wheel(name, filename, 'https://files.pythonhosted.org/' + filename,
                     hashlib.sha256(content).hexdigest(), content)

    agent = wheel('mimir-agent', ['mimir/docker_context/Dockerfile',
                                  *(f'mimir/docker_context/deploy/s6-overlay/s6-rc.d/{name}' for name in _S6_FILES)])
    cultivate = wheel('mimir-cultivate', [f'mimir_cultivate/docker/{name}' for name in _CONTEXT_SCRIPTS])
    monkeypatch.setattr(installer, 'resolve_release', lambda version=None, **kw: ReleasePair(version or '2.0.0rc1', agent, cultivate))
    deploy, args, state, calls, invoke = setup_environment
    args.mimir_version = version
    invoke()
    binary = tmp_path / 'bin'
    binary.mkdir()
    docker = binary / 'docker'
    docker.write_text('#!/bin/sh\nset -eu\nfor arg do [ "$arg" != "-f" ] || exit 0; done\n'
                      'if [ "$1" = build ]; then\n'
                      '  for last do :; done\n  cp -R "$last" "$CAPTURE"\nfi\n')
    docker.chmod(0o755)
    for command in ('dirname', 'mktemp', 'rm', 'cp'):
        # Resolve the host's own tools: macOS keeps cp and rm in /bin.
        (binary / command).symlink_to(shutil.which(command))
    capture = tmp_path / 'captured'
    environment = {'PATH': str(binary), 'CAPTURE': str(capture),
                   'PYTHONPATH': str(tmp_path / 'nonexistent'), 'HOME': str(tmp_path)}
    def rebuild():
        with subprocess.Popen([str(deploy / 'build.sh')], env=environment,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
            stdout, stderr = process.communicate(timeout=30)
        return subprocess.CompletedProcess(process.args, process.returncode, stdout, stderr)

    result = rebuild()
    assert result.returncode == 0, result.stderr
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['mimir_version'] == version
    for selected in (agent, cultivate):
        assert (capture / 'plugins/cultivate/mimir_cultivate/docker/wheels' / selected.filename).read_bytes() == selected.data
        assert manifest['wheels'][selected.name]['sha256'] == hashlib.sha256(selected.data).hexdigest()
    assert (capture / 'Dockerfile').read_text() == 'mimir-agent:mimir/docker_context/Dockerfile'
    assert (capture / 'plugins/cultivate/mimir_cultivate/docker/base.sh').read_text() == (
        'mimir-cultivate:mimir_cultivate/docker/base.sh')
    assert not (capture / 'compose.env').exists()

    # #2121: the rebuild survives the interpreter setup ran with disappearing
    # (e.g. a removed setup venv) by resolving python3 at build time.
    script = (deploy / 'build.sh').read_text()
    recorded = re.search(r"^interpreter=(.+)$", script, re.M).group(1)
    (deploy / 'build.sh').write_text(script.replace(
        'interpreter=' + recorded + '\n', 'interpreter=' + str(tmp_path / 'gone-venv/bin/python') + '\n'))
    shutil.rmtree(capture)
    result = rebuild()
    assert result.returncode != 0 and 'needs python3 on PATH' in result.stderr
    assert not capture.exists()
    (binary / 'python3').symlink_to(Path(sys.executable).resolve())
    result = rebuild()
    assert result.returncode == 0, result.stderr
    assert (capture / 'Dockerfile').read_text() == 'mimir-agent:mimir/docker_context/Dockerfile'
    (binary / 'python3').unlink()
    (deploy / 'build.sh').write_text(script)

    (deploy / 'build_context.py').write_text('raise SystemExit("tampered")\n')
    capture.rename(tmp_path / 'previous-capture')
    result = rebuild()
    assert result.returncode != 0 and 'build context helper differs' in result.stderr
    assert not capture.exists()
    (deploy / 'build_context.py').unlink()
    result = rebuild()
    assert result.returncode != 0 and not capture.exists()


def test_changed_verified_wheel_refused_before_build(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / 'manifest.json').read_text())
    archive = deploy / 'wheels' / manifest['wheels']['mimir-agent']['filename']
    archive.write_bytes(b'tampered')
    before = (deploy / 'manifest.json').read_bytes()
    with pytest.raises(installer.SetupError, match='Deployment wheel differs'):
        invoke()
    assert not any(argv[:2] == ['docker', 'build'] or 'compose.provision.yml' in argv for argv in calls)
    assert (deploy / 'manifest.json').read_bytes() == before


@pytest.mark.parametrize('annotation', [
    pytest.param('  active incident: failure_kind=operator_required signature=test '
                 'occurrence_id=test-incident failed_at=2026-11-27T14:30:00Z', id='active-incident'),
    pytest.param('  disagreement: tracker labels differ', id='disagreement'),
    pytest.param('  future annotation: additional issue details', id='generic-annotation'),
])
@pytest.mark.parametrize('preamble', [
    '',
    'OpenCode daemon: ready zombies=0\n  opencode-pty parent_pid=321 zombies=0\n',
])
def test_upgrade_allows_clean_worklink_status_annotations(upgrade_setup, annotation, preamble):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = '1.0.1'
    state['status'] = (preamble + 'ISSUE  STATE       ATTEMPT\n'
                       '42     clean       1\n' + annotation)

    invoke()

    assert not args.force
    assert any(argv[-3:] == ['mimir', 'worklink', 'status'] for argv in calls)
    assert any(argv[-1] == installer._PR_LEASE_PROBE for argv in calls)
    assert any(argv == ['docker', 'compose', 'up', '-d', 'agent'] for argv in calls)
    assert json.loads((deploy / 'manifest.json').read_text())['mimir_version'] == '1.0.1'


@pytest.mark.parametrize('preamble', [
    '',
    'OpenCode daemon: ready zombies=0\n  opencode-pty parent_pid=321 zombies=0\n',
])
@pytest.mark.parametrize('status', [
    'No Worklink leaf runs or labeled issues.',
    'ISSUE  STATE       ATTEMPT\n7 failed 1\n  active incident: retained',
    'ISSUE  STATE       ATTEMPT\n7 clean 1',
])
def test_in_flight_legacy_idle_status(tmp_path, capsys, preamble, status):
    calls = []

    def run(argv, *, cwd):
        assert cwd == tmp_path
        calls.append(argv)
        if argv[-1] == '--json':
            raise installer._CommandFailed("old agent", "mimir: error: unrecognized arguments: --json\n")
        if argv[-1] == 'status':
            return preamble + status
        assert argv[-1] == installer._PR_LEASE_PROBE
        return '[]'

    installer._check_in_flight(tmp_path, run)

    assert len(calls) == 3
    assert calls[0] == calls[1] + ['--json']
    output = capsys.readouterr().out
    assert ('Retained Worklink work (not in flight): #7 (failed)' in output) == ('7 failed' in status)
    assert 'opencode-pty' not in output


@pytest.mark.parametrize('preamble', [
    '',
    'OpenCode daemon: ready zombies=0\n  opencode-pty parent_pid=321 zombies=0\n',
])
def test_in_flight_legacy_busy_status(tmp_path, preamble):
    def run(argv, *, cwd):
        if argv[-1] == '--json':
            raise installer._CommandFailed("old agent", "mimir: error: unrecognized arguments: --json")
        if argv[-1] == 'status':
            return preamble + 'ISSUE  STATE       ATTEMPT\n7 clean 1\n42 running 1'
        return '[]'

    with pytest.raises(installer.SetupError, match=r'Agent is busy: Worklink #42 \(running\)'):
        installer._check_in_flight(tmp_path, run)


@pytest.mark.parametrize('preamble', [
    '',
    'OpenCode daemon: ready zombies=0\n  opencode-pty parent_pid=321 zombies=0\n',
])
def test_in_flight_legacy_empty_state_before_active_table_never_idle(tmp_path, preamble):
    calls = []
    command = ['docker', 'compose', 'exec', '-T', '-u', 'mimir', 'agent',
               'mimir', 'worklink', 'status']

    def run(argv, *, cwd):
        assert cwd == tmp_path
        calls.append(argv)
        if argv == command + ['--json']:
            raise installer._CommandFailed("old agent", "mimir: error: unrecognized arguments: --json")
        if argv == command:
            return (preamble + 'No Worklink leaf runs or labeled issues.\n'
                    'ISSUE  STATE       ATTEMPT\n42 running 1')
        assert argv[-1] == installer._PR_LEASE_PROBE
        return '[]'

    with pytest.raises(installer.SetupError, match=r'Agent is busy: Worklink #42 \(running\)'):
        installer._check_in_flight(tmp_path, run)

    assert calls[:2] == [command + ['--json'], command]
    assert len(calls) == 3
    assert calls[2][-1] == installer._PR_LEASE_PROBE


@pytest.mark.parametrize('payload', [
    [],
    [{'issue_id': 7, 'classification': 'clean'}],
    [{'issue_id': 7, 'classification': 'failed'}],
])
def test_upgrade_prefers_json_worklink_status(upgrade_setup, payload):
    deploy, args, state, calls, invoke = upgrade_setup
    state['status_json'] = json.dumps(payload)
    state['status'] = 'must not read legacy status'
    invoke()
    assert any(argv[-4:] == ['mimir', 'worklink', 'status', '--json'] for argv in calls)
    assert not any(argv[-3:] == ['mimir', 'worklink', 'status'] for argv in calls)
    assert any(argv[-1] == installer._PR_LEASE_PROBE for argv in calls)
    assert any(argv == ['docker', 'compose', 'up', '-d', 'agent'] for argv in calls)


@pytest.mark.parametrize('classification', ['running', 'unknown', 'future-state'])
def test_in_flight_json_busy_status(tmp_path, classification):
    def run(argv, *, cwd):
        if argv[-1] == '--json':
            return json.dumps([{'issue_id': 42, 'classification': classification}])
        assert argv[-1] == installer._PR_LEASE_PROBE
        return '[]'

    with pytest.raises(installer.SetupError, match=rf'Agent is busy: Worklink #42 \({classification}\)'):
        installer._check_in_flight(tmp_path, run)


@pytest.mark.parametrize('output', [
    '', 'garbage', '{}', 'null', '[null]', '[[]]', '[{}]',
    '[{"issue_id": true, "classification": "clean"}]',
    '[{"issue_id": -1, "classification": "clean"}]',
    '[{"issue_id": "7", "classification": "clean"}]',
    '[{"issue_id": null, "classification": "unknown"}]',
    '[{"issue_id": 7}]',
    '[{"issue_id": 7, "classification": null}]',
    '[{"issue_id": 7, "classification": ""}]',
    '[{"issue_id": 7, "classification": "clean"}, {}]',
])
def test_in_flight_json_malformed_status_never_falls_back(tmp_path, output):
    calls = []

    def run(argv, *, cwd):
        calls.append(argv)
        assert argv[-1] == '--json'
        return output

    with pytest.raises(installer.SetupError, match='Cannot read Worklink status'):
        installer._check_in_flight(tmp_path, run)
    assert len(calls) == 1


@pytest.mark.parametrize('output', [
    'connection refused',
    'error: Worklink status unavailable',
    'mimir: error: unrecognized arguments: --other',
])
def test_in_flight_status_failure_never_falls_back(tmp_path, output):
    calls = []

    def run(argv, *, cwd):
        calls.append(argv)
        raise installer._CommandFailed("status failed", output)

    with pytest.raises(installer.SetupError, match='status failed'):
        installer._check_in_flight(tmp_path, run)
    assert len(calls) == 1


@pytest.mark.parametrize('classification', [
    'failed', 'parked', 'closed-retained', 'stopped', 'terminal', 'published-with-controller-error',
])
@pytest.mark.parametrize('annotation', ['', '\n  active incident: operator_required'])
def test_upgrade_allows_retained_worklink_not_in_flight(upgrade_setup, capsys, classification, annotation):
    deploy, args, state, calls, invoke = upgrade_setup
    args.mimir_version = '1.0.1'
    state['status'] = f'ISSUE  STATE       ATTEMPT\n7     {classification}     1{annotation}'

    invoke()

    assert not args.force
    assert f'Retained Worklink work (not in flight): #7 ({classification})' in capsys.readouterr().out
    assert any(argv[-1] == installer._PR_LEASE_PROBE for argv in calls)
    assert any(argv == ['docker', 'compose', 'up', '-d', 'agent'] for argv in calls)
    assert json.loads((deploy / 'manifest.json').read_text())['mimir_version'] == '1.0.1'


@pytest.mark.parametrize('classification', [
    'running', 'orphaned', 'unknown', 'future-state', 'unrecorded', 'publication-pending',
])
def test_upgrade_refuses_live_or_unverifiable_in_flight(upgrade_setup, capsys, classification):
    deploy, args, state, calls, invoke = upgrade_setup
    state['status'] = f'ISSUE  STATE       ATTEMPT\n42     {classification}     1'

    with pytest.raises(installer.SetupError) as exc:
        invoke()

    assert str(exc.value) == (
        f'Agent is busy: Worklink #42 ({classification}); retry when idle or use --force.')
    assert 'Retained Worklink work' not in capsys.readouterr().out
    assert not any(argv[:2] == ['docker', 'build'] for argv in calls)


def test_upgrade_refuses_only_running_in_mixed_in_flight_status(upgrade_setup, capsys):
    deploy, args, state, calls, invoke = upgrade_setup
    state['status'] = ('ISSUE  STATE       ATTEMPT\n'
                       '7     failed     1\n'
                       '  active incident: operator_required\n'
                       '42     running     1')

    with pytest.raises(installer.SetupError) as exc:
        invoke()

    assert str(exc.value) == (
        'Agent is busy: Worklink #42 (running); retry when idle or use --force.')
    assert 'Retained Worklink work (not in flight): #7 (failed)' in capsys.readouterr().out
    assert not any(argv[:2] == ['docker', 'build'] for argv in calls)


@pytest.mark.parametrize('activity,detail', [('worklink', 'Worklink #42 (running)'),
                                           ('lease', 'PR checkout lease org/repo#17'),
                                           ('retained-lease', 'PR checkout lease org/repo#17')])
@pytest.mark.parametrize('mode', ['reembed', 'no_start'])
def test_upgrade_refuses_in_flight_before_stop(upgrade_setup, activity, detail, mode):
    deploy, args, state, calls, invoke = upgrade_setup
    state['sha'] = 'c' * 40
    setattr(args, mode, True)  # A rerun that would explicitly stop the old agent.
    if activity == 'worklink':
        state['status'] = ('ISSUE  STATE       ATTEMPT  BACKEND           BRANCH                    CHECKOUT  ELAPSED\n'
                           '42     running     1        opencode          main                      -         1m\n'
                           '  active incident: failure_kind=operator_required signature=test '
                           'occurrence_id=test-incident failed_at=2026-11-27T14:30:00Z')
    else:
        if activity == 'retained-lease':
            state['status'] = 'ISSUE  STATE       ATTEMPT\n7     failed     1'
        state['leases'] = '["org/repo#17"]'
    with pytest.raises(installer.SetupError) as exc:
        invoke()
    assert str(exc.value) == f'Agent is busy: {detail}; retry when idle or use --force.'
    assert not any(argv[-2:] == ['stop', 'agent'] for argv in calls)
    assert not any(argv[:2] == ['docker', 'build'] for argv in calls)
    assert VERSION in (deploy / 'compose.yml').read_text()
    args.force = True
    invoke()
    assert any(argv[-2:] == ['stop', 'agent'] for argv in calls)


@pytest.mark.parametrize('probe,output', [
    pytest.param('status', 'ISSUE  STATE       ATTEMPT\n42', id='short-status-row'),
    pytest.param('status', 'ISSUE  STATE       ATTEMPT\nunknown clean 1', id='nonnumeric-status-row'),
    pytest.param('status', 'Error: Worklink status unavailable', id='unexpected-status-output'),
    pytest.param('status', '', id='empty-status-output'),
    pytest.param('status', 'OpenCode daemon: ready zombies=0\n  opencode-pty parent_pid=321 zombies=0',
                 id='preamble-without-table'),
    pytest.param('status', 'OpenCode daemon: ready zombies=0\n'
                 'ISSUE  STATE       ATTEMPT\n7 clean 1\n42', id='preamble-short-status-row'),
    pytest.param('status', 'OpenCode daemon: ready zombies=0\n'
                 'ISSUE  STATE       ATTEMPT\nunknown clean 1', id='preamble-nonnumeric-status-row'),
    pytest.param('status', 'No Worklink leaf runs or labeled issues.\n42 running 1',
                 id='empty-state-with-unexpected-row'),
    pytest.param('leases', 'Error: lease registry unavailable', id='non-json-leases'),
    pytest.param('leases', '', id='empty-lease-output'),
    pytest.param('leases', '{}', id='non-list-leases'),
    pytest.param('leases', '[17]', id='non-string-lease'),
])
def test_upgrade_refuses_unreadable_activity_before_mutation_until_forced(upgrade_setup, probe, output):
    deploy, args, state, calls, invoke = upgrade_setup
    state['sha'] = 'c' * 40
    args.mimir_version = '1.0.1'
    state[probe] = output
    args.reembed = True  # A successful upgrade would stop the running agent.
    before = {path.name: path.read_bytes() for path in deploy.iterdir() if path.is_file()}
    detail = 'Cannot read Worklink status' if probe == 'status' else 'Cannot read PR checkout leases'

    with pytest.raises(installer.SetupError, match=detail):
        invoke()

    # Only read-only probes may run: no stop, up, restart, build or provision.
    expected_calls = [
        ['docker', 'compose', 'ps', '-q', 'agent'],
        ['docker', 'compose', 'exec', '-T', '-u', 'mimir', 'agent', 'mimir', 'worklink', 'status', '--json'],
        ['docker', 'compose', 'exec', '-T', '-u', 'mimir', 'agent', 'mimir', 'worklink', 'status'],
    ]
    if probe == 'leases':
        expected_calls.append([
            'docker', 'compose', 'exec', '-T', '-u', 'mimir', 'agent', 'python', '-c', installer._PR_LEASE_PROBE,
        ])
    assert calls == expected_calls
    assert {path.name: path.read_bytes() for path in deploy.iterdir() if path.is_file()} == before

    # The explicit override must really complete, not merely avoid the refusal.
    calls.clear()
    args.force = True
    invoke()
    assert any(argv == ['docker', 'compose', 'stop', 'agent'] for argv in calls)
    assert sum(argv[:2] == ['docker', 'build'] for argv in calls) == 2
    assert any(argv == ['docker', 'compose', 'up', '-d', 'agent'] for argv in calls)
    assert not any(argv[-3:] == ['mimir', 'worklink', 'status'] for argv in calls)
    assert not any(argv[-1] == installer._PR_LEASE_PROBE for argv in calls)
    assert '1.0.1' in (deploy / 'compose.yml').read_text()
    assert json.loads((deploy / 'manifest.json').read_text())['mimir_version'] == '1.0.1'


def test_same_commit_rerun_with_system_packages(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    args.system_packages = 'lsof'
    invoke()
    assert 'lsof' in (deploy / 'Dockerfile.toolchain').read_text()
    assert json.loads((deploy / 'manifest.json').read_text())['system_packages'] == ['lsof']


def test_heavy_lock_timeout_parser():
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["cultivate", "setup", "--heavy-lock-timeout", "86400"])
    assert args.heavy_lock_timeout == "86400"
    assert parser.parse_args(["cultivate", "setup"]).heavy_lock_timeout is None


@pytest.mark.parametrize("value", ["0", "59", "86401", "999999", "", "-60", "+60", "60.0",
                                  " 60", "60 ", "60\n", "٦٠", "６０", 14400, True, [], {}])
@pytest.mark.parametrize("source", ["option", "manifest"])
def test_heavy_lock_timeout_setup_fails_closed(value, source):
    args = argparse.Namespace(heavy_lock_timeout=value if source == "option" else None)
    previous = {"heavy_lock_timeout": value} if source == "manifest" else {}
    with pytest.raises(installer.SetupError, match="--heavy-lock-timeout.*manifest.json"):
        installer._heavy_lock_timeout(args, previous, "/locks")


@pytest.mark.parametrize("value", ["60", "86400", "00060"])
def test_heavy_lock_timeout_setup_accepts_boundaries(value):
    assert installer._heavy_lock_timeout(argparse.Namespace(heavy_lock_timeout=value), {}, "/locks") == value


def test_heavy_lock_settings_manifest_default_override_preserve_and_clear(setup_environment, tmp_path):
    deploy, args, state, calls, invoke = setup_environment

    def check(directory, timeout):
        manifest = json.loads((deploy / "manifest.json").read_text())
        assert manifest["heavy_lock_dir"] == directory
        assert manifest["heavy_lock_timeout"] == timeout
        env = yaml.safe_load((deploy / "compose.yml").read_text())["services"]["agent"]["environment"]
        if directory is None:
            assert "MIMIR_HEAVY_LOCK_FILE" not in env
            assert "MIMIR_HEAVY_LOCK_TIMEOUT" not in env
        else:
            assert env["MIMIR_HEAVY_LOCK_FILE"] == "/mimir-heavy-locks/heavy.lock"
            assert env["MIMIR_HEAVY_LOCK_TIMEOUT"] == timeout

    args.heavy_lock_timeout = "60"
    invoke()  # A timeout alone must not enable a lease.
    check(None, None)
    args.heavy_lock_dir = str(tmp_path)
    args.heavy_lock_timeout = None
    invoke()
    check(str(tmp_path), "14400")
    args.heavy_lock_timeout = "86400"
    invoke()
    check(str(tmp_path), "86400")
    args.heavy_lock_dir = args.heavy_lock_timeout = None
    invoke()
    check(str(tmp_path), "86400")
    args.heavy_lock_dir = "none"
    invoke()
    check(None, None)
    args.heavy_lock_dir = str(tmp_path)
    invoke()
    check(str(tmp_path), "14400")


def test_heavy_lock_existing_directory_without_saved_timeout_gets_default(setup_environment, tmp_path):
    deploy, args, state, calls, invoke = setup_environment
    args.heavy_lock_dir = str(tmp_path)
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    del manifest["heavy_lock_timeout"]
    (deploy / "manifest.json").write_text(json.dumps(manifest))
    args.heavy_lock_dir = None
    invoke()
    assert json.loads((deploy / "manifest.json").read_text())["heavy_lock_timeout"] == "14400"


def test_gate_settings_manifest_default_override_and_omission(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['worklink_gate'] == 'local'
    assert manifest['quick_gate_command'] is None
    args.worklink_gate = 'ci'
    args.quick_gate_command = 'npm run smoke'
    invoke()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert (manifest['worklink_gate'], manifest['quick_gate_command']) == ('ci', 'npm run smoke')
    args.worklink_gate = None
    args.quick_gate_command = None
    invoke()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert (manifest['worklink_gate'], manifest['quick_gate_command']) == ('ci', 'npm run smoke')
    args.worklink_gate = 'local'
    with pytest.raises(installer.SetupError, match='only valid'):
        invoke()


def test_auto_review_manifest_upgrade_preserves_choice(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = deploy / 'manifest.json'
    assert json.loads(manifest.read_text())['auto_review'] == 'all'
    args.auto_review = 'requested-only'
    invoke()
    assert json.loads(manifest.read_text())['auto_review'] == 'requested-only'
    args.auto_review = None
    state['sha'] = 'c' * 40
    invoke()
    assert json.loads(manifest.read_text())['auto_review'] == 'requested-only'
    args.auto_review = 'invalid'
    with pytest.raises(installer.SetupError, match='Invalid auto review'):
        invoke()
    assert json.loads(manifest.read_text())['auto_review'] == 'requested-only'


def test_auto_review_first_run_prompts_and_validates(monkeypatch):
    args = argparse.Namespace(auto_review=None)
    monkeypatch.delenv('MIMIR_CULTIVATE_AUTO_REVIEW', raising=False)
    monkeypatch.setattr(installer.sys.stdin, 'isatty', lambda: True)
    prompts = []
    monkeypatch.setattr('builtins.input', lambda prompt: prompts.append(prompt) or 'requested-only')
    assert installer._field(args, 'auto_review', 'Automatic PR reviews', default='all') == 'requested-only'
    assert prompts == ['Auto Review [all]: ']


@pytest.mark.parametrize('running', [False, True])
def test_no_start_provisions_and_leaves_agent_stopped(upgrade_setup, capsys, running):
    deploy, args, state, calls, invoke = upgrade_setup
    state['running'] = running
    args.no_start = True
    (deploy / 'owner-web-key').unlink()
    invoke()
    assert state['running'] is False
    assert any(argv[-2:] == ['--rm', 'init'] for argv in calls)
    assert any('compose.provision.yml' in argv for argv in calls)
    assert sum(argv[:2] == ['docker', 'build'] for argv in calls) == 2
    assert (['docker', 'compose', 'stop', 'agent'] in calls) == running
    assert not any(argv[2] in {'up', 'restart', 'start'} for argv in calls if argv[:2] == ['docker', 'compose'])
    assert not (deploy / 'owner-web-key').exists()
    assert f'from {deploy} run: docker compose up -d agent' in capsys.readouterr().out


def test_fresh_no_start_explains_web_key_and_verification_follow_up(setup_environment, capsys):
    deploy, args, state, calls, invoke = setup_environment
    assert not deploy.exists()
    args.no_start = True
    invoke()
    output = capsys.readouterr().out
    assert not state['running']
    assert not (deploy / 'owner-web-key').exists()
    assert not state['verified']
    assert any('compose.provision.yml' in argv for argv in calls)
    assert not any(argv[2] in {'up', 'restart', 'start'} for argv in calls
                   if argv[:2] == ['docker', 'compose'])
    assert f'from {deploy} run: docker compose up -d agent' in output
    assert 're-run mimir cultivate setup with the same deployment and settings, without --no-start' in output
    assert 'to retrieve the owner web key and verify the deployment' in output
    assert 'Live verification has not run.' in output
    # The documented follow-up must actually hand over the key and verify.
    args.no_start = False
    invoke()
    assert state['running']
    assert (deploy / 'owner-web-key').read_text() == 'owner-key\n'
    assert len(state['verified']) == 1


@pytest.mark.parametrize('provider,other_provider', [('openai', 'anthropic'), ('anthropic', 'openai')])
@pytest.mark.parametrize('upgrade', [False, True], ids=['rerun', 'upgrade'])
def test_api_setup_preserves_operator_key(setup_environment, provider, other_provider, upgrade):
    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = f'{provider}:model'
    args.saga_model_spec = f'{provider}:model'
    args.embedding = 'local'
    invoke()
    path = deploy / 'compose.env'
    other_key = other_provider.upper() + '_API_KEY'
    with path.open('a') as output:
        output.write(f'{other_key}=operator-added-key\n')
    before = path.read_bytes()
    if upgrade:
        state['sha'] = 'c' * 40
        args.mimir_version = '1.0.1'
    invoke()
    assert path.read_bytes() == before
    assert f'{other_key}=operator-added-key' in path.read_text()
    assert f'MIMIR_MODEL_SPEC={provider}:model' in path.read_text()
    assert state['verified'] and state['running']
    assert json.loads((deploy / 'manifest.json').read_text())['mimir_version'] == ('1.0.1' if upgrade else VERSION)


@pytest.mark.parametrize('provider,target', [('openai', 'anthropic'), ('anthropic', 'openai')])
def test_api_setup_rejects_provider_switch(setup_environment, provider, target):
    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = f'{provider}:model'
    args.saga_model_spec = f'{provider}:model'
    args.embedding = 'local'
    invoke()
    path = deploy / 'compose.env'
    before = path.read_bytes()
    args.model_spec = f'{target}:model'
    with pytest.raises(installer.SetupError, match='Existing compose.env conflicts on MIMIR_MODEL_SPEC'):
        invoke()
    assert path.read_bytes() == before


def test_codex_cli_install_has_drift_pin():
    from mimir_cultivate.worklink.tool_pins import default_tool_pins

    pin = next(pin for pin in default_tool_pins() if pin.name == 'codex')
    assert pin.source == 'npm'
    assert pin.package == '@openai/codex'
    assert pin.pin == '0.139.0'
    assert pin.smoke == 'codex --version'
    script = (Path(installer.__file__).parent / 'docker/base.sh').read_text()
    assert f'{pin.package}@{pin.pin}' in script


def _fixture_codex_login(deploy):
    from tests.opencode_fixtures import seed_codex_subscription

    # Only copy the synthetic document created in this test's temporary tree.
    fixture = deploy.parent / 'fixture-home'
    seed_codex_subscription(fixture)
    auth = deploy / 'codex' / 'auth.json'
    auth.write_bytes((fixture / '.codex' / 'auth.json').read_bytes())
    auth.chmod(0o600)


def test_subscription_fresh_setup_requires_login_before_start(setup_environment, monkeypatch, capsys, tmp_path):
    from mimir_cultivate import opencode

    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = 'codex-plus:gpt-5.6-luna'
    args.saga_model_spec = None  # setup fixture defaults to openai; exercise the actual recommended default below
    args.embedding = 'local'
    original_field = installer._field
    def field(a, name, description, *, default=None):
        if name == 'saga_model_spec':
            assert default == 'codex-plus:gpt-5.6-luna:low'
            return default
        return original_field(a, name, description, default=default)
    monkeypatch.setattr(installer, '_field', field)
    original_secret = installer._secret
    def secret(a, name, *p, **kw):
        assert name == 'github_token', 'subscription setup requested a model API key'
        return original_secret(a, name, *p, **kw)
    monkeypatch.setattr(installer, '_secret', secret)
    args.no_start = True
    invoke()
    command = installer._codex_login_command(deploy)
    assert command == f'From {deploy} run: docker compose run --rm --no-deps --user 1001:1001 --entrypoint codex agent login --device-auth'
    assert command in capsys.readouterr().out
    assert (deploy / 'codex').stat().st_mode & 0o777 == 0o700
    env_text = (deploy / 'compose.env').read_text()
    assert 'MIMIR_MODEL_SPEC=codex-plus:gpt-5.6-luna' in env_text
    assert 'OPENAI_API_KEY=' not in env_text
    assert 'ANTHROPIC_API_KEY=' not in env_text
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['saga_model_spec'] == 'codex-plus:gpt-5.6-luna:low'
    assert 'codex-plus' in (deploy / 'build.sh').read_text()
    assert '@openai/codex@0.139.0' in (Path(installer.__file__).parent / 'docker/base.sh').read_text()
    assert any('MIMIR_EXTRAS=codex-plus,local-embeddings,mcp' in ' '.join(c) for c in calls)
    compose = yaml.safe_load((deploy / 'compose.yml').read_text())
    agent = compose['services']['agent']
    assert agent['volumes'].count('./codex:/home/mimir/.codex') == 1
    assert compose['services']['init']['volumes'].count('./codex:/home/mimir/.codex') == 1
    assert agent['environment']['CODEX_HOME'] == '/home/mimir/.codex'
    assert 'chown -R 1001:1001 /home/mimir/.codex && chmod 0700 /home/mimir/.codex' in compose['services']['init']['command'][0]
    assert '/.codex' not in ' '.join(agent['volumes']).replace('/home/mimir/.codex', '')
    args.no_start = False
    calls.clear()
    with pytest.raises(installer.SetupError, match=re.escape(command)):
        invoke()
    assert not any(c[-3:] == ['up', '-d', 'agent'] for c in calls)
    assert not state['running']
    (deploy / 'codex' / 'auth.json').write_text('{"auth_mode":"apikey"}')
    with pytest.raises(installer.SetupError, match=re.escape(command)):
        invoke()
    _fixture_codex_login(deploy)
    diagnostic_probe = (
        'import faulthandler\n'
        f'faulthandler.dump_traceback_later({SUBPROCESS_HANG_GUARD_SECONDS / 2})\n'
        + installer._CODEX_LOGIN_PROBE
    )
    started = time.monotonic()
    with subprocess.Popen(
        [sys.executable, '-c', diagnostic_probe],
        env={**os.environ, 'CODEX_HOME': str(deploy / 'codex')},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as probe:
        try:
            stdout, stderr = probe.communicate(timeout=SUBPROCESS_HANG_GUARD_SECONDS)
        except subprocess.TimeoutExpired:
            probe.kill()
            stdout, stderr = probe.communicate()
            pytest.fail(
                f'login probe timed out after {time.monotonic() - started:.2f}s '
                f'(hang guard: {SUBPROCESS_HANG_GUARD_SECONDS}s)\n'
                f"stdout so far:\n{stdout or '(empty)'}\nstderr so far:\n{stderr or '(empty)'}",
                pytrace=False,
            )
    assert probe.returncode == 0 and stdout.strip() == 'ok', (
        f'login probe exited {probe.returncode} after {time.monotonic() - started:.2f}s\n'
        f'stdout:\n{stdout}\nstderr:\n{stderr}'
    )
    invoke()
    assert state['running'] and state['verified']
    assert 'OPENAI_API_KEY=' not in (deploy / 'compose.env').read_text()
    # Simulate the container's dedicated mount, with its actual process model spec.
    home = tmp_path / 'container-home'
    home.mkdir()
    values = dict(line.split('=', 1) for line in (deploy / 'compose.env').read_text().splitlines())
    values.update(agent['environment'])
    values.update({'HOME': str(home), 'CODEX_HOME': str(deploy / 'codex')})
    assert opencode.resolve_daemon_model(values) == {'providerID': 'openai', 'id': 'gpt-5.6-luna'}
    assert 'OPENAI_API_KEY' not in values
    from mimir_cultivate.worklink import compute
    from mimir_cultivate.worklink.backends import opencode as backend_module
    from mimir_cultivate.worklink.backends.base import WorkOrder
    order = WorkOrder(2075, tmp_path, 'prompt', None, 30, {**values, 'MIMIR_HOME': str(home)})
    work = backend_module.OpenCodeBackend().work_spec(
        order, attempt=1, repo_url='repo', base_ref='main', branch='issue/2075', test_command='true')
    worker = compute._enabled_child_env(work, 'test-worker')
    assert 'OPENAI_API_KEY' not in work.env and 'OPENAI_API_KEY' not in worker
    assert 'worker_projections' not in work.backend_config
    assert work.session_request.model == {'providerID': 'openai', 'id': 'gpt-5.6-luna'}
    assert 'OPENCODE_PERMISSION' not in work.env


def test_subscription_upgrade_drops_stale_openai_key(upgrade_setup, monkeypatch):
    deploy, args, state, calls, invoke = upgrade_setup
    assert 'OPENAI_API_KEY=secret' in (deploy / 'compose.env').read_text()
    with (deploy / 'compose.env').open('a') as output:
        output.write('OPENAI_API_KEY=another-stale-key\n')
    args.model_spec = 'codex-plus:gpt-5.6-luna'
    args.saga_model_spec = 'codex-plus:gpt-5.6-luna:low'
    args.embedding = 'local'
    args.no_start = True
    original_secret = installer._secret
    monkeypatch.setattr(installer, '_secret', lambda a, name, *p, **kw: (
        original_secret(a, name, *p, **kw) if name == 'github_token' else pytest.fail('model key prompted')))
    invoke()
    text = (deploy / 'compose.env').read_text()
    assert 'OPENAI_API_KEY=' not in text
    assert 'MIMIR_MODEL_SPEC=codex-plus:gpt-5.6-luna' in text
    assert 'codex-plus' in (deploy / 'build.sh').read_text()
    assert './codex:/home/mimir/.codex' in yaml.safe_load((deploy / 'compose.yml').read_text())['services']['agent']['volumes']
    _fixture_codex_login(deploy)
    args.no_start = False
    invoke()
    assert 'OPENAI_API_KEY=' not in (deploy / 'compose.env').read_text()


@pytest.mark.parametrize("force,was_running", [
    (False, True), (True, True), (False, False),
], ids=["ordinary", "force", "already-stopped"])
def test_upgrade_to_codex_login_keeps_mount_for_retry(upgrade_setup, capsys, force, was_running):
    deploy, args, state, calls, invoke = upgrade_setup
    compose_path = deploy / "compose.yml"
    assert "./codex:" not in compose_path.read_text()
    assert "MIMIR_MODEL_SPEC=openai:model" in (deploy / "compose.env").read_text()
    assert not (deploy / "codex").exists()
    verified_before = len(state["verified"])
    args.model_spec = "codex-plus:gpt-5.6-luna"
    args.saga_model_spec = "codex-plus:gpt-5.6-luna:low"
    args.embedding = "local"
    args.force = force
    state["running"] = was_running
    capsys.readouterr()

    with pytest.raises(installer.SetupError, match="Codex subscription login missing or invalid") as caught:
        invoke()
    command = installer._codex_login_command(deploy)
    assert command in str(caught.value)
    output = capsys.readouterr().out
    assert command in output
    assert ("Agent remains running on its previous image." in output) is was_running
    builds = [argv for argv in calls if argv[:2] == ["docker", "build"]]
    assert len(builds) == 2 and "Dockerfile.toolchain" in builds[1]
    assert calls[-1][-1] == installer._CODEX_LOGIN_PROBE
    stop = ["docker", "compose", "stop", "agent"]
    up = ["docker", "compose", "up", "-d", "agent"]
    assert stop not in calls and up not in calls
    assert not any("compose.provision.yml" in argv for argv in calls)
    assert state["running"] is was_running
    assert len(state["verified"]) == verified_before
    assert "MIMIR_MODEL_SPEC=codex-plus:gpt-5.6-luna" in (deploy / "compose.env").read_text()

    # Simulate the printed login command writing through the persisted bind mount.
    agent = yaml.safe_load(compose_path.read_text())["services"]["agent"]
    assert agent["environment"]["CODEX_HOME"] == "/home/mimir/.codex"
    assert "./codex:/home/mimir/.codex" in agent["volumes"]
    assert (deploy / "codex").stat().st_mode & 0o777 == 0o700
    _fixture_codex_login(deploy)

    calls.clear()
    invoke()
    probe = next(i for i, argv in enumerate(calls) if argv[-1] == installer._CODEX_LOGIN_PROBE)
    provision = next(i for i, argv in enumerate(calls) if "compose.provision.yml" in argv)
    assert probe < provision < calls.index(up)
    if was_running:
        assert probe < calls.index(stop) < provision
    else:
        assert stop not in calls
    assert state["running"] and len(state["verified"]) == verified_before + 1


@pytest.mark.parametrize("failure,expected", [
    ("unexpected", "Codex subscription login check returned an unexpected result"),
    ("exit", "Codex subscription login check failed; check that codex/auth.json is readable"),
    ("io", "I/O timed out or failed; check deployment permissions"),
])
def test_codex_login_probe_failure_restores_upgrade(upgrade_setup, monkeypatch, capsys, failure, expected):
    deploy, args, state, calls, invoke = upgrade_setup
    before = _deployment_snapshot(deploy)
    args.model_spec = "codex-plus:gpt-5.6-luna"
    args.mimir_version = "1.0.1"
    args.force = True
    args.cultivate_action = "setup"
    state["codex_login_probe"] = installer._run

    def probe(argv, **kwargs):
        assert argv[-1] == installer._CODEX_LOGIN_PROBE
        if failure == "io":
            raise PermissionError("private-probe-path")
        return subprocess.CompletedProcess(argv, int(failure == "exit"),
                                            stdout="private-probe-stdout", stderr="private-probe-stderr: not-a-login")

    monkeypatch.setattr(installer.subprocess, "run", probe)
    monkeypatch.setattr(installer, "setup", lambda _: invoke())
    assert installer.dispatch(args) == 1
    output = capsys.readouterr()
    assert expected in output.err
    assert "private-probe-" not in output.out + output.err
    assert "not-a-login" not in output.out + output.err
    assert _deployment_snapshot(deploy) == before
    assert not (deploy / "codex").exists()
    assert state["running"]
    assert calls[-1][-1] == installer._CODEX_LOGIN_PROBE


def test_codex_login_probe_does_not_treat_unreadable_auth_as_missing(tmp_path, monkeypatch):
    deploy = tmp_path / "deploy"
    (deploy / "codex").mkdir(parents=True)
    _fixture_codex_login(deploy)
    auth = deploy / "codex" / "auth.json"
    read = Path.read_text

    def unreadable(path, *args, **kwargs):
        if path == auth:
            raise PermissionError()
        return read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", unreadable)
    with pytest.raises(PermissionError):
        installer._codex_auth_valid(auth)


@pytest.mark.parametrize('document', [
    '{"auth_mode":"chatgpt","tokens":{"access_token":"not-a-jwt","refresh_token":"fixture"}}',
    '{"auth_mode":"apikey","tokens":{"access_token":"not-a-jwt","refresh_token":"fixture"}}',
    '{not json',
])
def test_subscription_refuses_invalid_login_without_leaking_document(tmp_path, document):
    deploy = tmp_path / 'deploy'
    deploy.mkdir()
    directory = installer._codex_directory(deploy)
    auth = directory / 'auth.json'
    auth.write_text(document)
    def probe(argv, *, cwd):
        assert argv[-1] == installer._CODEX_LOGIN_PROBE and cwd == deploy
        return 'ok' if installer._codex_auth_valid(auth) else 'missing'
    with pytest.raises(installer.SetupError, match='codex agent login --device-auth') as raised:
        installer._require_codex_login(deploy, probe)
    assert document not in str(raised.value)
    auth.unlink()
    from tests.opencode_fixtures import seed_codex_subscription
    seed_codex_subscription(tmp_path)
    auth.symlink_to(tmp_path / '.codex' / 'auth.json')
    with pytest.raises(installer.SetupError, match='codex agent login --device-auth'):
        installer._require_codex_login(deploy, probe)


def test_subscription_directory_rejects_symlink(tmp_path):
    deploy = tmp_path / 'deploy'
    deploy.mkdir()
    (deploy / 'codex').symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(installer.SetupError, match='real directory'):
        installer._codex_directory(deploy)


def test_subscription_directory_requires_owner_only_permissions(tmp_path):
    deploy = tmp_path / 'deploy'
    deploy.mkdir()
    directory = installer._codex_directory(deploy)
    directory.chmod(0o755)
    with pytest.raises(installer.SetupError, match='owner-only'):
        installer._codex_directory(deploy)


def test_subscription_rejects_api_mode_even_with_oauth_tokens(tmp_path):
    deploy = tmp_path / 'deploy'
    deploy.mkdir()
    installer._codex_directory(deploy)
    _fixture_codex_login(deploy)
    path = deploy / 'codex' / 'auth.json'
    document = json.loads(path.read_text())
    document['auth_mode'] = 'apikey'
    path.write_text(json.dumps(document))
    probe = lambda argv, *, cwd: 'ok' if installer._codex_auth_valid(path) else 'missing'
    with pytest.raises(installer.SetupError, match='codex agent login --device-auth'):
        installer._require_codex_login(deploy, probe)
    document['auth_mode'] = 'chatgpt'
    document['tokens']['refresh_token'] = ''
    path.write_text(json.dumps(document))
    with pytest.raises(installer.SetupError, match='codex agent login --device-auth'):
        installer._require_codex_login(deploy, probe)


def test_subscription_saga_does_not_require_model_key_but_api_saga_does(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    args.model_spec = 'codex-plus:gpt-5.6-luna'
    args.saga_model_spec = 'anthropic:claude-haiku-5-5'
    args.embedding = 'local'
    args.no_start = True
    prompts = []
    monkeypatch.setattr(installer, '_secret', lambda a, name, *p, **kw: prompts.append(name) or 'secret')
    invoke()
    assert prompts == ['github_token', 'saga_model_key']
    assert 'ANTHROPIC_API_KEY=secret' in (deploy / 'compose.env').read_text()
    assert 'OPENAI_API_KEY=' not in (deploy / 'compose.env').read_text()


def test_default_setup_still_starts_agent(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    state['running'] = False
    invoke()
    assert ['docker', 'compose', 'up', '-d', 'agent'] in calls
    assert state['running'] is True


@pytest.mark.parametrize('step', ['build', 'init', 'provision', 'up'])
def test_docker_failure_names_step_without_secrets(tmp_path, monkeypatch, step):
    monkeypatch.setattr(installer, '_license_gate', lambda args: None)
    fields = {'repo': 'org/repo', 'branch': 'main', 'bot_login': 'bot',
              'bot_email': 'bot@example.com', 'owner': 'owner', 'display_name': 'Owner',
              'owner_email': 'owner@example.com', 'deploy': str(tmp_path / 'deploy'),
              'model_spec': 'openai:model', 'saga_model_spec': 'openai:model',
              'embedding': 'openai:model', 'source_ref': 'refs/heads/feature/plugins',
              'source_repo': 'org/mimir', 'test_command': 'npm test', 'review_tests': 'targeted',
              'auto_review': 'all', 'port': '8123'}
    monkeypatch.setattr(installer, '_field', lambda args, name, *a, **kw: fields[name])
    monkeypatch.setattr(installer, '_secret', lambda *a, **kw: 'secret-from-compose-env')
    monkeypatch.setattr(installer, 'validate_token', lambda *a: None)
    monkeypatch.setattr(installer, '_content', lambda *a: '{"engines":{"node":"22.16.0"}}' if a[2] == 'package.json' else None)
    monkeypatch.setattr(installer, '_verify_script', lambda *a: None)

    def request(url, token):
        response = snapshot_response(url)
        assert response is not None, url
        return response

    def run(argv, *, cwd):
        if argv[-3:] == ['ps', '-q', 'agent']:
            return ''
        current = ('build' if argv[1] == 'build' else
                   'provision' if 'compose.provision.yml' in argv else
                   'init' if argv[-2:] == ['--rm', 'init'] else 'up')
        if current == step:
            raise installer.SetupError('docker operation failed (exit 1): secret-from-compose-env')
        return ''

    args = argparse.Namespace(rotate_web_key=False, reembed=False, force=False)
    with pytest.raises(installer.SetupError, match=f'Docker {step} failed') as caught:
        installer.setup(args, request=request, run=run)
    assert 'secret-from-compose-env' not in str(caught.value)

@pytest.mark.parametrize('image', ['Mimir root image', 'agent toolchain layer'])
def test_image_build_failure_shows_redacted_build_output(tmp_path, monkeypatch, image):
    monkeypatch.setattr(installer, '_license_gate', lambda args: None)
    fields = {'repo': 'org/repo', 'branch': 'main', 'bot_login': 'bot',
              'bot_email': 'bot@example.com', 'owner': 'owner', 'display_name': 'Owner',
              'owner_email': 'owner@example.com', 'deploy': str(tmp_path / 'deploy'),
              'model_spec': 'openai:model', 'saga_model_spec': 'openai:model',
              'embedding': 'openai:model', 'source_ref': 'refs/heads/feature/plugins',
              'source_repo': 'org/mimir', 'test_command': 'npm test', 'review_tests': 'targeted',
              'auto_review': 'all', 'port': '8123'}
    monkeypatch.setattr(installer, '_field', lambda args, name, *a, **kw: fields[name])
    monkeypatch.setattr(installer, '_secret', lambda *a, **kw: 'secret-from-compose-env')
    monkeypatch.setattr(installer, 'validate_token', lambda *a: None)
    monkeypatch.setattr(installer, '_content', lambda *a: '{"engines":{"node":"22.16.0"}}' if a[2] == 'package.json' else None)
    monkeypatch.setattr(installer, '_verify_script', lambda *a: None)

    def request(url, token):
        response = snapshot_response(url)
        assert response is not None, url
        return response

    def run(argv, *, cwd):
        if argv[-3:] == ['ps', '-q', 'agent']:
            return ''
        toolchain = argv[1] == 'build' and 'Dockerfile.toolchain' in argv
        if argv[1] == 'build' and toolchain == (image == 'agent toolchain layer'):
            # #2121: the apt failure is the only diagnosis, but build output can
            # never relay a secret that setup or compose.env holds.
            raise installer._CommandFailed('docker operation failed (exit 1)', '\n'.join([
                *(f'#5 step {n}' for n in range(80)),
                '#5 6.451 E: Unable to locate package libasound2t64',
                'leaked secret-from-compose-env and GITHUB_TOKEN=ghp_abcdefghijklmnopqrstuvwx',
                'ERROR: failed to solve: process "/bin/sh -c apt-get install" did not complete',
            ]))
        return ''

    args = argparse.Namespace(rotate_web_key=False, reembed=False, force=False)
    with pytest.raises(installer.SetupError, match=f'Docker build failed \\({image}\\)') as caught:
        installer.setup(args, request=request, run=run)
    message = str(caught.value)
    assert 'E: Unable to locate package libasound2t64' in message
    assert 'failed to solve' in message and '--system-packages' in message
    assert 'secret-from-compose-env' not in message and 'ghp_' not in message
    assert '#5 step 10' not in message  # bounded to the last lines


def test_pinned_auxiliary_tools_and_repo_override():
    files = {".github/workflows/rust.yml": "uses: taiki-e/install-action@v2\nwith:\n  tool: cargo-nextest@0.9.151"}
    pin = installer._tool_pin(files, "nextest", installer.DEFAULT_NEXTEST_VERSION)
    assert pin == "0.9.151"
    layer = installer.render_layer("rust", "1.99.1", "root:sha", nextest_version=pin)
    assert "https://get.nexte.st/0.9.151/$platform" in layer
    assert "platform=linux-arm" in layer and "platform=linux" in layer
    assert "cargo install" not in layer and "sh.rustup.rs" not in layer
    assert "/rustup/archive/1.28.2/" in layer
    assert installer._tool_pin({}, "nextest", installer.DEFAULT_NEXTEST_VERSION) == installer.DEFAULT_NEXTEST_VERSION
    assert "https://github.com/astral-sh/uv/releases/download/" + installer.DEFAULT_UV_VERSION + "/$archive.tar.gz" in installer.render_layer("python", "3.11.11", "root:sha")
    files["another"] = "cargo-nextest@0.9.150"
    with pytest.raises(installer.SetupError, match="Conflicting"):
        installer._tool_pin(files, "nextest", installer.DEFAULT_NEXTEST_VERSION)


def test_nextest_default_outside_advisory_range():
    version = tuple(map(int, installer.DEFAULT_NEXTEST_VERSION.split(".")))
    assert not (0, 9, 125) <= version <= (0, 9, 149), "GHSA-vc25-qg58-w57c"
    assert version >= (0, 9, 150)
    assert f"https://get.nexte.st/{installer.DEFAULT_NEXTEST_VERSION}/$platform" in installer.render_layer(
        "rust", "1.99.1", "root:sha")


@pytest.mark.parametrize("path", [
    ".github/actions/install-nextest/action.yml",
    ".github/actions/install-nextest/action.yaml",
    ".github/workflows/release.yml",
    ".github/workflows/checks.yaml",
])
@pytest.mark.parametrize("tool,declaration,pin", [
    ("nextest", "tool: cargo-nextest@0.9.151", "0.9.151"),
    ("uv", "uv-version: '0.11.1'", "0.11.1"),
])
def test_setup_discovers_tool_pins(setup_environment, path, tool, declaration, pin):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {
        "rust-toolchain.toml": '[toolchain]\nchannel = "1.99.1"',
        path: declaration,
        # These are not workflow/composite-action declarations.
        ".github/workflows/nested/ignored.yml": "tool: cargo-nextest@0.9.152",
        ".github/actions/install-nextest/README.md": "tool: cargo-nextest@0.9.152",
    }
    if tool == "uv":
        state["repository_files"].pop("rust-toolchain.toml")
        state["repository_files"].update({"pyproject.toml": "[project]", ".python-version": "3.11.11"})
    invoke()
    layer = (deploy / "Dockerfile.toolchain").read_text()
    assert (f"https://get.nexte.st/{pin}/$platform" if tool == "nextest"
            else f"https://github.com/astral-sh/uv/releases/download/{pin}/$archive.tar.gz") in layer
    requests = state["requests"]
    assert sum("/git/trees/" in url for url in requests) == 1
    assert sum(f"/contents/{path}?" in url for url in requests) == 1
    assert not any("/contents/" in url and ("ignored.yml" in url or "README.md" in url) for url in requests)


@pytest.mark.parametrize("tool,declarations", [
    ("nextest", ["cargo-nextest@0.9.150", "cargo-nextest@0.9.151"]),
    ("uv", ["uv-version: 0.11.0", 'uv-version: "0.11.1"']),
])
def test_setup_conflicting_action_workflow_pins_fail_before_build(setup_environment, tool, declarations):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"].update(dict(zip(
        [".github/actions/install/action.yml", ".github/workflows/release.yaml"], declarations)))
    with pytest.raises(installer.SetupError, match=f"Conflicting {tool} version pins"):
        invoke()
    assert not calls
    assert not deploy.exists()


@pytest.mark.parametrize("version,amd64,arm64", [
    ("0.11.0", "cc0fbb42b3642125f600a55b0b095bea65cddaadb94c6ea2b6ba5d79c5825089",
     "8e179ca110343a17f801444ff9ef117dba56ef5fc9f6a4c9bb77b318ddba5f24"),
    ("0.11.1", "7c0c8069053e6e99e5911ff32b916be571f3419cd8e11bd28fb7da2c7dcaa553",
     "1340e62da1ee3c1109764340e1247e8a1a232c30dde4a0f0548976dcaa90f06d"),
])
def test_uv_layer_pins_archives_and_root_owned_binaries(version, amd64, arm64):
    assert installer.DEFAULT_UV_VERSION == "0.11.0"
    layer = installer.render_layer("python", "3.11.11", "root:sha", uv_version=version)
    assert "FROM root:sha\nUSER root\n" in layer
    assert f"https://github.com/astral-sh/uv/releases/download/{version}/$archive.tar.gz" in layer
    assert "archive=uv-$triple" in layer
    assert f"amd64) triple=x86_64-unknown-linux-gnu; sha256={amd64}" in layer
    assert f"arm64) triple=aarch64-unknown-linux-gnu; sha256={arm64}" in layer
    assert 'echo "$sha256  /tmp/uv.tar.gz" | sha256sum -c - && ' in layer
    assert ('install -o root -g root -m 0755 "/tmp/uv-install/$archive/uv" '
            '"/tmp/uv-install/$archive/uvx" /usr/local/bin/') in layer
    assert "astral.sh" not in layer and "install.sh" not in layer and "/root/.local/bin" not in layer
    assert "ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python\n" in layer
    assert "apt-get install -y --no-install-recommends gcc libc6-dev" in layer
    assert "RUN set -eu; uv python install 3.11.11 && chmod -R a+rX /opt/uv-python\n" in layer


@pytest.mark.parametrize("arch", ["amd64", "arm64", "unsupported"])
@pytest.mark.parametrize("download", ["verified", "mismatch", "failed"])
def test_uv_layer_checksum_check_executes_before_extraction(tmp_path, monkeypatch, arch, download):
    payload = b"downloaded uv archive"
    if download == "verified" and arch != "unsupported":
        # Positive control owns the download and its pin; sha256sum is real.
        monkeypatch.setitem(installer.UV_SHA256, installer.DEFAULT_UV_VERSION, {
            **installer.UV_SHA256[installer.DEFAULT_UV_VERSION], arch: hashlib.sha256(payload).hexdigest()})
    layer = installer.render_layer("python", "3.11.11", "root:sha")
    script = next(line.removeprefix("RUN ") for line in layer.splitlines() if "/tmp/uv.tar.gz" in line)
    script = script.replace("/tmp/uv", str(tmp_path / "uv")).replace("/usr/local/bin/", str(tmp_path) + "/")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    extracted, installed = tmp_path / "extracted", tmp_path / "installed"
    downloaded = tmp_path / "downloaded"
    for name, body in [
        ("dpkg", f"echo {arch}"),
        ("curl", f"touch {shlex.quote(str(downloaded))}\n" + (
            "exit 22" if download == "failed" else f"printf %s {shlex.quote(payload.decode())} > \"$2\"")),
        ("tar", f"touch {shlex.quote(str(extracted))}"),
        ("install", f"touch {shlex.quote(str(installed))}"),
    ]:
        path = bin_dir / name
        path.write_text("#!/bin/sh\n" + body + "\n")
        path.chmod(0o755)
    result = subprocess.run(["/bin/sh", "-c", script], capture_output=True, text=True,
                            env=dict(os.environ, PATH=str(bin_dir) + ":/usr/bin:/bin"))
    if arch == "unsupported":
        assert result.returncode == 2
        assert not downloaded.exists()
    elif download == "verified":
        assert result.returncode == 0, result.stderr
        assert extracted.exists() and installed.exists()
    else:
        assert result.returncode != 0
        if download == "mismatch":
            assert "FAILED" in result.stdout
    if arch == "unsupported" or download != "verified":
        assert not extracted.exists() and not installed.exists()


def test_uv_unreviewed_version_fails_before_writes_or_build(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {
        "pyproject.toml": "[project]", ".python-version": "3.11.11",
        ".github/workflows/test.yml": "uv-version: 999.0.0",
    }
    with pytest.raises(installer.SetupError, match="No verified uv checksums for 999.0.0; add reviewed pins"):
        invoke()
    assert not deploy.exists()
    assert not any(argv[:2] == ["docker", "build"] for argv in calls)


def test_uv_re_setup_replaces_installer_without_force(setup_environment, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    state["repository_files"] = {"pyproject.toml": "[project]", ".python-version": "3.11.11"}
    render = installer.render_layer

    def previous_render(kind, version, root_image, **kwargs):
        assert kind == "python"
        return (
            f"FROM {root_image}\nUSER root\nENV UV_PYTHON_INSTALL_DIR=/opt/uv-python\n"
            "RUN set -eu; apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && "
            "rm -rf /var/lib/apt/lists/* && "
            f"curl -fsSLo /tmp/uv-install.sh https://astral.sh/uv/{kwargs['uv_version']}/install.sh && "
            "sh /tmp/uv-install.sh && rm /tmp/uv-install.sh && "
            "cp /root/.local/bin/uv /usr/local/bin/uv && cp /root/.local/bin/uvx /usr/local/bin/uvx\n"
            f"RUN set -eu; uv python install {version} && chmod -R a+rX /opt/uv-python\n"
            "RUN set -eu; mkdir -p /workspace /workspace/pr-leases /workspace/worklink && chown -R 1001:1001 /workspace\nUSER root\n")

    with monkeypatch.context() as old:
        old.setattr(installer, "render_layer", previous_render)
        invoke()
    prior = (deploy / "Dockerfile.toolchain").read_text()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert "https://astral.sh/uv/0.11.0/install.sh" in prior
    assert manifest["generated_sha256"]
    for name, digest in manifest["generated_sha256"].items():
        assert hashlib.sha256((deploy / name).read_bytes()).hexdigest() == digest
    calls.clear()
    assert args.force is False
    invoke()
    upgraded = (deploy / "Dockerfile.toolchain").read_text()
    assert upgraded == render("python", "3.11.11", prior.splitlines()[0].removeprefix("FROM "))
    assert "sha256sum -c -" in upgraded and "install.sh" not in upgraded
    assert state["toolchain_builds"] == [prior, upgraded]
    assert sum(argv[:2] == ["docker", "build"] and "Dockerfile.toolchain" in argv for argv in calls) == 1
    updated = json.loads((deploy / "manifest.json").read_text())
    assert updated["generated_sha256"] == manifest["generated_sha256"]
    assert updated["layer_tag"] == manifest["layer_tag"]
    invoke()  # Same-release re-setup is also safe without --force.
    assert (deploy / "Dockerfile.toolchain").read_text() == upgraded


@pytest.mark.parametrize("kind,version", [("rust", "1.99.1"), ("node", "22.16.0")])
def test_non_python_layer_does_not_install_uv(kind, version):
    layer = installer.render_layer(kind, version, "root:sha", uv_version="unreviewed")
    assert "astral-sh/uv" not in layer and "/usr/local/bin/uv" not in layer


@pytest.mark.parametrize("source", ["default", "composite"])
def test_re_setup_replaces_vulnerable_nextest_layer_and_rebuilds(setup_environment, source):
    deploy, args, state, calls, invoke = setup_environment
    action = ".github/actions/install-nextest/action.yml"
    state["repository_files"] = {
        "rust-toolchain.toml": '[toolchain]\nchannel = "1.99.1"',
        action: "tool: cargo-nextest@0.9.148",
    }
    invoke()
    old_layer = (deploy / "Dockerfile.toolchain").read_text()
    assert "https://get.nexte.st/0.9.148/$platform" in old_layer
    old_manifest = json.loads((deploy / "manifest.json").read_text())
    if source == "default":
        del state["repository_files"][action]
        pin = installer.DEFAULT_NEXTEST_VERSION
    else:
        state["repository_files"][action] = "tool: cargo-nextest@0.9.151"
        pin = "0.9.151"
    calls.clear()
    invoke()
    new_layer = (deploy / "Dockerfile.toolchain").read_text()
    assert f"https://get.nexte.st/{pin}/$platform" in new_layer
    assert "0.9.148" not in new_layer
    assert state["toolchain_builds"] == [old_layer, new_layer]
    assert sum(argv[:2] == ["docker", "build"] and "Dockerfile.toolchain" in argv for argv in calls) == 1
    # Tool pin changes must rebuild even without a Mimir/Rust version change.
    assert json.loads((deploy / "manifest.json").read_text())["layer_tag"] == old_manifest["layer_tag"]


@pytest.mark.parametrize("path,encoded_path", [
    (".github/workflows/a#b?c.yml", ".github/workflows/a%23b%3Fc.yml"),
    (".github/workflows/x?ref=other&a.yml", ".github/workflows/x%3Fref%3Dother%26a.yml"),
    (".github/actions/install 100%/action.yaml", ".github/actions/install%20100%25/action.yaml"),
])
def test_tool_pin_scan_quotes_content_paths(path, encoded_path):
    text = "tool: cargo-nextest@0.9.151"
    row = {"path": path, "type": "blob", "mode": "100644", "size": len(text)}
    requests = []

    def request(url, token):
        requests.append((url, token))
        # Literal expectations pin path escaping independently of the production
        # quote helper, while retaining '/' as path separators and the real ref.
        assert url == f"https://api.github.com/repos/org/repo/contents/{encoded_path}?ref=main"
        assert token == "secret"
        return 200, {"encoding": "base64", "content": base64.b64encode(text.encode()).decode()}

    files = installer._tool_pin_files("org/repo", "main", "secret", [row], request)
    assert len(requests) == 1
    assert files == {path: text}
    assert installer._tool_pin(files, "nextest", installer.DEFAULT_NEXTEST_VERSION) == "0.9.151"


def test_tool_pin_scan_bounds_file_count_before_fetch():
    def request(*args):
        pytest.fail("must reject an oversized inventory before fetching files")

    rows = [{"path": f".github/workflows/check-{i}.yml", "type": "blob", "mode": "100644", "size": 0}
            for i in range(installer._MAX_TOOL_PIN_FILES + 1)]
    with pytest.raises(installer.SetupError, match="Too many"):
        installer._tool_pin_files("org/repo", "main", "secret", rows, request)


@pytest.mark.parametrize("metadata", [
    pytest.param({"size": installer._MAX_TOOL_PIN_FILE_BYTES + 1}, id="oversized"),
    pytest.param({"size": -1}, id="negative-size"),
    pytest.param({"size": "100"}, id="string-size"),
    pytest.param({"size": None}, id="missing-size"),
    pytest.param({"size": True}, id="boolean-size"),
    pytest.param({"type": "tree"}, id="directory"),
    pytest.param({"mode": "120000"}, id="symlink"),
])
def test_tool_pin_scan_rejects_unsafe_metadata_before_fetch(metadata):
    row = {"path": ".github/actions/install/action.yml", "type": "blob", "mode": "100644", "size": 0}
    row.update(metadata)
    with pytest.raises(installer.SetupError, match="regular file within the setup size limit"):
        installer._tool_pin_files("org/repo", "main", "secret", [row],
                                 lambda *args: pytest.fail("unsafe file fetched"))


def test_tool_pin_scan_accepts_count_and_size_boundaries():
    text = "#" * installer._MAX_TOOL_PIN_FILE_BYTES
    rows = [{"path": f".github/workflows/check-{i}.yaml", "type": "blob", "mode": "100755", "size": len(text)}
            for i in range(installer._MAX_TOOL_PIN_FILES)]
    urls = []

    def request(url, token):
        urls.append(url)
        return 200, {"encoding": "base64", "content": base64.encodebytes(text.encode()).decode()}

    files = installer._tool_pin_files("org/repo", "feature/test", "secret", rows, request)
    assert len(files) == len(urls) == installer._MAX_TOOL_PIN_FILES
    assert set(files.values()) == {text}
    assert all(url.endswith("?ref=feature%2Ftest") for url in urls)


@pytest.mark.parametrize("response", ["missing", "oversized", "encoded-oversized"])
def test_tool_pin_scan_refuses_changed_file_instead_of_default(response):
    row = {"path": ".github/actions/install/action.yaml", "type": "blob", "mode": "100644", "size": 1}
    if response == "missing":
        result = (404, {})
    else:
        content = (base64.b64encode(b"x" * (installer._MAX_TOOL_PIN_FILE_BYTES + 1)).decode()
                   if response == "oversized" else " " * (installer._MAX_TOOL_PIN_FILE_BYTES * 2 + 1))
        result = (200, {"encoding": "base64", "content": content})
    with pytest.raises(installer.SetupError, match="disappeared|size limit"):
        installer._tool_pin_files("org/repo", "main", "secret", [row], lambda *args: result)


@pytest.mark.parametrize("status,tree", [
    (403, {"tree": []}), (200, []), (200, {"tree": [], "truncated": True}), (200, {}), (200, {"tree": {}}),
])
def test_tool_pin_inventory_fails_closed(status, tree):
    with pytest.raises(installer.SetupError, match="Cannot inspect repository tool pins"):
        installer._repository_tree("org/repo", "main", "secret", lambda *args: (status, tree))


@pytest.mark.parametrize("path", ["tools/verify", "scripts/verify", "tools/verify.sh", "scripts/verify.sh"])
def test_executable_verify_script_preferred(path):
    for mode, expected in (("100755", "./" + path), ("100644", None)):
        assert installer._verify_script("org/repo", "feature/test", "secret", lambda url, token: (
            200, {"tree": [{"path": path, "mode": mode, "type": "blob"}]})) == expected
    with pytest.raises(installer.SetupError, match="inspect"):
        installer._verify_script("org/repo", "main", "secret", lambda *a: (200, {"truncated": True}))


def test_compose_structural_changes_survive_format_drift_and_refuse_invalid_shape():
    from mimir.scaffold_docker import render_compose_yml
    template = render_compose_yml(service_name="agent", web_port=8123, mode="pypi")
    doc = yaml.safe_load(template[template.index("services:\n"):])
    doc["services"]["agent"]["environment"].pop("MIMIR_PLUGINS")
    doc["services"]["agent"]["environment"].pop("MIMIR_ENABLE_CLAUDE_CODE")
    # Different ordering, indentation and missing old lines cannot silently
    # omit required settings when the installer modifies a parsed mapping.
    drifted = yaml.safe_dump(doc, sort_keys=True, indent=4)
    result = yaml.safe_load(installer.render_compose(drifted, "image:sha", "rust", "repo"))
    agent = result["services"]["agent"]
    assert agent["image"] == "image:sha" and "build" not in agent
    assert agent["environment"]["MIMIR_PLUGINS"] == "cultivate"
    assert agent["environment"]["MIMIR_ACP_ENABLED"] == "1"
    assert agent["environment"]["MIMIR_HOME"] == "/home/mimir/agent"
    assert "WORKLINK_CHECKOUT_ROOT" not in agent["environment"]
    assert "workspace:/workspace" in agent["volumes"]
    assert "mkdir -p /workspace/pr-leases /workspace/worklink /workspace/.worklink" in result["services"]["init"]["command"][0]
    assert "chmod 0755 /workspace/.worklink" in result["services"]["init"]["command"][0]
    for bad in ("services: {}", "services: {agent: {build: {}, environment: []}}", "broken: ["):
        with pytest.raises(installer.SetupError, match="Incompatible scaffold"):
            installer.render_compose(bad, "image:sha", "rust", "repo")


def test_plain_git_credential_helper_reads_environment_without_persisting_secret(tmp_path):
    # Exercise Git's real helper protocol with no network or gh binary. Run the
    # production helper assignments extracted from the provisioning program.
    import ast
    tree = ast.parse(installer._PROVISION)
    helper_node = next(node for node in tree.body if isinstance(node, ast.Assign)
                       and any(isinstance(t, ast.Name) and t.id == "helper" for t in node.targets))
    helper = ast.literal_eval(helper_node.value)
    import os
    env = dict(os.environ, GITHUB_TOKEN="fixture-private-token", GIT_CONFIG_NOSYSTEM="1",
               GIT_CONFIG_GLOBAL=str(tmp_path / "empty-config"), GIT_TERMINAL_PROMPT="0")
    result = subprocess.run(["git", "-c", "credential.helper=", "-c", "credential.helper=" + helper,
                             "credential", "fill"], input="protocol=https\nhost=github.com\n\n",
                            text=True, capture_output=True, env=env, check=True)
    assert "password=fixture-private-token" in result.stdout
    assert "fixture-private-token" not in helper and not result.stderr


def test_setup_cli_has_no_mimir_source_options():
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest='command'))
    for option in ('--source-repo', '--source-ref', '--source-url', '--source-commit'):
        with pytest.raises(SystemExit):
            parser.parse_args(['cultivate', 'setup', option, 'org/mimir'])
    assert parser.parse_args(['cultivate', 'setup', '--mimir-version', VERSION]).mimir_version == VERSION


def test_secret_file_requires_private_mode(tmp_path):
    file = tmp_path / "key"
    file.write_text("secret")
    file.chmod(0o644)
    with pytest.raises(installer.SetupError, match="mode 600"):
        installer._secret(argparse.Namespace(github_token_file=str(file), github_token_stdin=False),
                          "github_token", "hidden")


def test_verification_requires_current_binding_pollers_and_new_reply(tmp_path, monkeypatch):
    monkeypatch.setattr(installer.time, "sleep", lambda seconds: None)
    base = tmp_path / 'base'
    subprocess.run(['git', 'init', str(base)], check=True, capture_output=True)
    subprocess.run(['git', '-C', str(base), 'config', '--local', 'user.name', 'trellisbot-squashmerge'], check=True)
    subprocess.run(['git', '-C', str(base), 'config', '--local', 'user.email', 'trellisbot@example.com'], check=True)
    pending = {"alerts": [], "pollers": ["github-activity", "github-ci-watch", "worklink-ready-queue"], "reply": True, "auth": "ok", "root": "ok", "binary": "ok", "model": "ok", "toolchain": "ok"}
    reads = []
    exec_calls = []
    from mimir_cultivate.worklink import worker_client
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig

    async def verify_executor_identity():
        errors = {
            "checkout_root_mismatch": worker_client.CheckoutRootMismatchError("different roots"),
            "executor_stale": worker_client.StaleWorkerExecutorError("old protocol"),
            "executor_peer_rejected": ConnectionResetError("peer rejected"),
            "executor_permission_denied": PermissionError("peer denied"),
            "executor_unreachable": FileNotFoundError("socket unavailable"),
            "executor_refused": ConnectionRefusedError("socket not listening"),
        }
        if pending["root"] != "ok":
            raise errors[pending["root"]]
        return "a" * 40

    monkeypatch.setattr(worker_client, "verify_executor_identity", verify_executor_identity)

    def http(url, *, key=None, data=None):
        reads.append((url, key, data))
        if url.endswith("/health"):
            return {"ok": True}
        if url.endswith("/api/v1/scheduler"):
            return {"data": {"pollers": [{"name": p, "next_run_at": "tomorrow"} for p in pending["pollers"]]}}
        if url.endswith("/api/v1/chat/history"):
            return {"data": {"messages": [] if not any(row[2] for row in reads) else
                    [{"role": "assistant", "text": "Hello"}] if pending["reply"] else []}}
        return {"ok": True}

    def run(argv, *, cwd):
        exec_calls.append(argv)
        assert cwd == tmp_path
        if installer._OPENCODE_DAEMON_PROBE in argv:
            return json.dumps({'ok': all(pending[name] == 'ok' for name in ('binary', 'auth', 'model')),
                               'daemon_enabled': True})
        if installer._TOOLCHAIN_ENV_PROBE in argv:
            return json.dumps(installer.toolchain_probe_environment(WorklinkConfig()))
        if installer._TOOLCHAIN_WORKER_PROBE in argv:
            assert argv[:10] == ["docker", "compose", "exec", "-T", "-u", "worklink",
                                 "-w", "/tmp", "agent", "/usr/local/bin/python"]
            assert argv[-2:] == ['rust', '1.99.1']
            return pending['toolchain']
        assert argv[:7] == ["docker", "compose", "exec", "-T", "-u", "mimir", "agent"]
        if "plugins" in argv:
            return json.dumps([{"name": "cultivate", "enabled": True}])
        if "verify_executor_identity" in argv[-1]:
            # Execute the actual docker python -c payload: exceptions must be
            # converted to stdout reason codes rather than a nonzero exit.
            output = io.StringIO()
            with redirect_stdout(output):
                exec(compile(argv[-1], "<executor-verification>", "exec"), {})
            return output.getvalue().strip()
        if "base_identity_mismatch" in argv[-1]:
            return subprocess.run([sys.executable, '-c', argv[-1]], check=True, capture_output=True, text=True,
                env=dict(os.environ, WORKLINK_REPO=str(base))).stdout.strip()
        return json.dumps(pending["alerts"])

    monkeypatch.setattr(installer, "_http", http)
    monkeypatch.setattr(installer, "_run", run)
    def verify(**kwargs):
        installer._verify(tmp_path, 8123, "org/repo", "owner-key", 'rust', '1.99.1', **kwargs)

    verify()
    assert len(exec_calls) == 7
    assert [argv[7:9] for argv in exec_calls] == [
        ["python", "-c"], ["mimir", "plugins"], ["python", "-c"],
        ["python", "-c"], ["python", "-c"],
        ["/home/mimir/venv/bin/python", "-c"], ["/tmp", "agent"]]
    assert any(url.endswith("/api/v1/chat") and key == "owner-key" for url, key, _ in reads)
    subprocess.run(['git', '-C', str(base), 'config', '--local', 'user.email', 'wrong@example.com'], check=True)
    reads.clear()
    with pytest.raises(installer.SetupError, match="Worklink base identity mismatch.*base_identity_mismatch"):
        verify()
    # A missing key (git rc 1) is a mismatch, not an unreadable repository.
    subprocess.run(['git', '-C', str(base), 'config', '--local', '--unset', 'user.email'], check=True)
    with pytest.raises(installer.SetupError, match="Worklink base identity mismatch.*base_identity_mismatch"):
        verify()
    subprocess.run(['git', '-C', str(base), 'config', '--local', 'user.email', 'trellisbot@example.com'], check=True)
    # Real git returns rc 128 when the configured base cannot be opened.
    moved_base = tmp_path / 'moved-base'
    base.rename(moved_base)
    with pytest.raises(installer.SetupError, match="Worklink base identity unreadable.*base_identity_unreadable") as raised:
        verify()
    assert 'fatal:' not in str(raised.value)
    moved_base.rename(base)
    for reason, message in (
        ("checkout_root_mismatch", "checkout root mismatch; align WORKLINK_CHECKOUT_ROOT"),
        ("executor_stale", "executor is stale; rebuild the image"),
        ("executor_peer_rejected", "executor rejected the agent peer"),
        ("executor_permission_denied", "executor rejected the agent peer"),
        ("executor_unreachable", "executor is unreachable; inspect its service and socket"),
        ("executor_refused", "executor is unreachable; inspect its service and socket"),
    ):
        pending["root"] = reason
        with pytest.raises(installer.SetupError, match=message):
            verify()
    pending["root"] = "ok"
    pending['toolchain'] = 'toolchain_missing: rustc'
    with pytest.raises(installer.SetupError, match='toolchain_missing: rustc'):
        verify()
    pending['toolchain'] = 'ok'
    pending["binary"] = "opencode_missing"
    with pytest.raises(installer.SetupError, match="OpenCode daemon verification failed"):
        verify()
    pending["binary"] = "ok"
    pending["auth"] = "auth_missing"
    with pytest.raises(installer.SetupError, match="OpenCode daemon verification failed"):
        verify()
    pending["auth"] = "private-key-material"
    with pytest.raises(installer.SetupError, match="OpenCode daemon verification failed") as raised:
        verify()
    assert "private-key-material" not in str(raised.value)
    pending["auth"] = "ok"
    pending["model"] = "opencode_model_unknown"
    with pytest.raises(installer.SetupError, match="OpenCode daemon verification failed"):
        verify()
    pending["model"] = "ok"
    pending["alerts"] = [{"repository": "org/repo"}]
    with pytest.raises(installer.SetupError, match="binding"):
        verify()
    pending["alerts"] = []
    pending["pollers"] = ["github-activity"]
    with pytest.raises(installer.SetupError, match="github-ci-watch"):
        verify()
    pending["pollers"] = ["github-activity", "github-ci-watch"]
    with pytest.raises(installer.SetupError, match="worklink-ready-queue"):
        verify()
    pending["pollers"] = ["github-activity", "github-ci-watch", "worklink-ready-queue"]
    with pytest.raises(installer.SetupError, match="tracker-poller was not scheduled"):
        verify(trackers=("linear",))
    pending["pollers"].append("tracker-poller")
    reads.clear()
    verify(trackers=("linear",))
    pending["pollers"].remove("tracker-poller")
    pending["reply"] = False
    with pytest.raises(installer.SetupError, match="no assistant reply"):
        verify()


@pytest.mark.parametrize('state', ['disabled', 'ready', 'refreshable', 'missing_login', 'stale', 'unavailable', 'invalid'])
def test_setup_daemon_probe_uses_actual_activation_and_gate(tmp_path, monkeypatch, state):
    from contextlib import redirect_stdout
    import io
    from mimir import worklink_daemon_activation as activation
    from mimir_cultivate.worklink import daemon_gate, daemon_health
    from mimir_cultivate.worklink.daemon_service import RuntimePaths
    from mimir_cultivate.worklink.identities import WorklinkIdentities
    import time
    import uuid

    paths = RuntimePaths(tmp_path / 'daemon', tmp_path / 'run')
    paths.status.parent.mkdir(parents=True)
    paths.status.parent.chmod(0o755)
    paths.snapshot.parent.mkdir(parents=True, mode=0o700)
    paths.snapshot.parent.chmod(0o700)
    marker = tmp_path / 'installed'
    marker.write_text('0\n' if state == 'disabled' else 'bad' if state == 'invalid' else '1\n')
    marker.chmod(0o644)
    binary = tmp_path / 'opencode'
    binary.write_text('#!/bin/sh\nexit 0\n')
    binary.chmod(0o755)
    if state == 'unavailable':
        binary.unlink()
    fstat = os.fstat
    marker_inode = marker.stat().st_ino
    def marker_owner(fd):
        info = fstat(fd)
        return SimpleNamespace(st_uid=0, st_size=info.st_size, st_mode=info.st_mode) if info.st_ino == marker_inode else info
    monkeypatch.setattr(activation.os, 'fstat', marker_owner)
    monkeypatch.setattr(activation, 'DAEMON_PATH', str(tmp_path))
    resolve = activation.resolve_activation
    monkeypatch.setattr(activation, 'resolve_activation', lambda values: resolve(values, marker=marker))
    monkeypatch.setattr(daemon_health, 'resolve_activation', activation.resolve_activation)
    ids = WorklinkIdentities(os.getuid(), os.getuid(), os.getgid())
    monkeypatch.setattr(daemon_health, 'get_identities', lambda: ids)
    # This matrix owns status/activation, not provider credential reconciliation.
    # Credential API seeding and rejection are exercised in test_opencode_auth.
    from mimir_cultivate import opencode
    monkeypatch.setattr(opencode, 'reconcile_codex_auth', lambda *a, **kw: 'equal')
    generation = str(uuid.uuid4())
    token = 'fixture-' + 'bot-token'
    paths.snapshot.write_text(json.dumps({'version': 1, 'launch_generation': generation,
                                        'bot_token': token, 'publishing_identity': None}))
    paths.snapshot.chmod(0o600)
    paths.status.write_text(json.dumps({'version': 1, 'launch_generation': generation,
        'checked_at_ms': int(time.time() * 1000), 'daemon_state': 'ready', 'daemon_version': '2.5.1',
        'login_state': 'missing' if state == 'missing_login' else 'refreshable_unverified' if state == 'refreshable' else 'locally_unexpired',
        'login_expires_at_ms': None, 'telemetry_state': 'off'}))
    paths.status.chmod(0o644)
    monkeypatch.setenv('MIMIR_PLUGINS', 'cultivate')
    monkeypatch.setenv('MIMIR_MODEL_SPEC', 'codex-plus:fixture-model')
    monkeypatch.delenv('GH_TOKEN', raising=False)
    monkeypatch.delenv('MIMIR_FACTORY_PUBLISHING_IDENTITY', raising=False)
    monkeypatch.setenv('GITHUB_TOKEN', token if state != 'stale' else 'fixture-' + 'changed-token')
    wait = daemon_gate.wait_for_daemon
    monkeypatch.setattr(daemon_gate, 'wait_for_daemon', lambda values: wait(values, paths=paths, timeout=0))
    calls = []
    def run(argv, *, cwd):
        calls.append(argv)
        output = io.StringIO()
        with redirect_stdout(output):
            exec(compile(argv[-1], '<setup-daemon-probe>', 'exec'), {})
        return output.getvalue().strip()
    monkeypatch.setattr(installer, '_run', run)
    if state in {'disabled', 'ready', 'refreshable'}:
        installer._verify_opencode_daemon(tmp_path)
    else:
        with pytest.raises(installer.SetupError, match='daemon verification failed') as raised:
            installer._verify_opencode_daemon(tmp_path)
        assert token not in str(raised.value)
    assert calls == [['docker', 'compose', 'exec', '-T', '-u', 'mimir', 'agent',
                      'python', '-c', installer._OPENCODE_DAEMON_PROBE]]


@pytest.mark.parametrize('spec, expected', [
    ('codex-plus:gpt-test#high', {'providerID': 'openai', 'id': 'gpt-test', 'variant': 'high'}),
    ('anthropic:claude-test', {'providerID': 'anthropic', 'id': 'claude-test'}),
    ('proxy:arbitrary/model', {'providerID': 'proxy', 'id': 'arbitrary/model'}),
])
def test_setup_reuses_daemon_model_validator_without_cli_catalog(monkeypatch, spec, expected):
    from mimir_cultivate.opencode import resolve_daemon_model
    monkeypatch.setattr(subprocess, 'run', lambda *a, **kw: pytest.fail('model validation must not run a CLI'))
    assert resolve_daemon_model({'MIMIR_MODEL_SPEC': spec}) == expected


def test_real_image_probe_adapter_accepts_actual_setup_argv(monkeypatch):
    import runpy
    import subprocess

    # Execute the shipped credential-free payload, not a copy of its adapter.
    # Only the final setuid transport is faked; setup's refusal remains real.
    script = Path(__file__).resolve().parents[3] / 'scripts/worklink_image_identity.py'
    payload = runpy.run_path(str(script))['SETUP_DAEMON_PROOF']
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        output = json.dumps({'ok': False, 'daemon_enabled': True})
        return SimpleNamespace(returncode=0, stdout=output, stderr='')

    monkeypatch.setattr(subprocess, 'run', run)
    monkeypatch.setattr(installer, '_run', installer._run)
    exec(compile(payload, '<real-image-setup-probe>', 'exec'), {})
    assert [argv for argv, _ in calls] == [
        ['/command/s6-setuidgid', 'mimir', 'python', '-c', installer._OPENCODE_DAEMON_PROBE],
    ]
    assert all(kwargs == dict(cwd='/tmp', capture_output=True, text=True, timeout=30)
               for _, kwargs in calls)


@pytest.mark.parametrize('projection', ['not-json', '[]', '{}', '{"ok":false,"daemon_enabled":true}'])
def test_setup_daemon_projection_failure_does_not_launch_worker(tmp_path, monkeypatch, projection):
    calls = []
    def run(argv, *, cwd):
        calls.append(argv)
        return projection
    monkeypatch.setattr(installer, '_run', run)
    with pytest.raises(installer.SetupError, match='daemon verification failed'):
        installer._verify_opencode_daemon(tmp_path)
    assert len(calls) == 1
    assert calls[0][-1] == installer._OPENCODE_DAEMON_PROBE


@pytest.mark.parametrize('kind, version, tools', [
    ('rust', '1.99.1', ('rustc', 'cargo', 'cargo-fmt', 'cargo-clippy', 'cargo-nextest', 'sccache')),
    ('node', '22.16.0', ('node', 'npm', 'npx')),
    ('python', '3.11.11', ('uv', 'python')),
])
def test_toolchain_probe_runs_versions_on_worker_path(tmp_path, monkeypatch, kind, version, tools):
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    marker = tmp_path / 'launches.jsonl'
    for tool in tools:
        binary = bin_dir / tool
        binary.write_text(
            f'#!{sys.executable}\nimport os, json, pathlib, sys\n'
            f'with pathlib.Path({str(marker)!r}).open("a") as out:\n'
            ' out.write(json.dumps([pathlib.Path(sys.argv[0]).name, sys.argv[1:], dict(os.environ)]) + "\\n")\n'
            + (f'print({str("/opt/uv-python/mock/bin/python")!r})\n' if tool == 'uv' else
               f'print({("rustc " if tool == "rustc" else "v" if tool == "node" else "Python " if tool == "python" else tool + " ") + version!r})\n')
        )
        binary.chmod(0o755)
    # A fake native compiler only links when invoked with source and -o;
    # --version alone cannot satisfy this test.
    compiler = {'rust': 'rustc', 'node': 'c++', 'python': 'cc'}[kind]
    (bin_dir / compiler).write_text(
        f'#!{sys.executable}\nimport os, json, pathlib, sys\n'
        f'with pathlib.Path({str(marker)!r}).open("a") as out:\n'
        ' out.write(json.dumps([pathlib.Path(sys.argv[0]).name, sys.argv[1:], dict(os.environ)]) + "\\n")\n'
        'if "--version" in sys.argv:\n'
        f' print({("rustc " if kind == "rust" else compiler + " ") + version!r})\n'
        'else:\n'
        ' output = pathlib.Path(sys.argv[sys.argv.index("-o") + 1])\n'
        ' output.write_text("#!/bin/sh\\nexit 0\\n")\n'
        ' output.chmod(0o755)\n'
    )
    (bin_dir / compiler).chmod(0o755)
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig
    from mimir_cultivate.worklink.compute import _enabled_child_env

    cache = tmp_path / 'cargo-cache'
    cache.mkdir()
    test_env = installer.toolchain_test_env(kind)
    if kind == 'rust':
        assert test_env == {
            'RUSTUP_HOME': '/opt/rustup', 'CARGO_HOME': '/var/cache/mimir-cargo',
            'RUSTC_WRAPPER': '/usr/local/bin/sccache', 'SCCACHE_DIR': '/var/cache/mimir-sccache',
            'SCCACHE_CACHE_SIZE': '20G'}
        test_env['CARGO_HOME'] = str(cache)
        sccache_dir = tmp_path / 'sccache'
        sccache_dir.mkdir(mode=0o700)
        test_env['SCCACHE_DIR'] = str(sccache_dir)
    config_path = tmp_path / 'worklink.yaml'
    config_path.write_text(yaml.safe_dump({'defaults': {'test_command': './tools/verify'},
        'backends': {'opencode': {'test_env': test_env, 'bash_allowlist': ['./tools/verify']}}}))
    config = WorklinkConfig.load(config_path)
    real_run = subprocess.run
    missing = {'rust': 'rustc', 'node': 'node', 'python': 'uv'}[kind]
    launch_marker = tmp_path / 'launch-env.json'

    def run(argv, *, cwd):
        assert cwd == tmp_path
        if installer._TOOLCHAIN_ENV_PROBE in argv:
            return json.dumps(installer.toolchain_probe_environment(config))
        assert argv[:10] == ['docker', 'compose', 'exec', '-T', '-u', 'worklink',
                             '-w', '/tmp', 'agent', '/usr/local/bin/python']
        assert argv[-2:] == [kind, version]
        # Remap only the executable at the child subprocess boundary. Its env,
        # argv and isolated HOME remain the production worker probe's values.
        recorder = (
            'import json, pathlib, subprocess\n'
            'real_run = subprocess.run\n'
            'def launch(argv, **kwargs):\n'
            f' pathlib.Path({str(launch_marker)!r}).write_text(json.dumps(kwargs["env"]))\n'
            f' name = pathlib.Path(argv[0]).name\n'
            ' if name == "cargo" and len(argv) > 1 and argv[1] in ("fmt", "clippy"):\n'
            '  name = "cargo-" + argv[1]\n'
            '  argv = [name, *argv[2:]]\n'
            f' binary = pathlib.Path({str(bin_dir)!r}) / name\n'
            ' if not binary.exists() and pathlib.Path(argv[0]).is_absolute():\n'
            f'  pathlib.Path({str(tmp_path / "executed")!r}).write_text(name)\n'
            '  binary = pathlib.Path(argv[0])\n'
            ' return real_run([str(binary), *argv[1:]], **kwargs)\n'
            'subprocess.run = launch\n'
        )
        output = real_run([sys.executable, '-I', '-S', '-c', recorder + argv[11], *argv[12:]],
                          capture_output=True, text=True, check=True)
        return output.stdout.strip()

    monkeypatch.setattr(installer, '_run', run)
    installer._verify_toolchain(tmp_path, kind, version)
    observed = json.loads(launch_marker.read_text())
    from mimir_cultivate.worklink.backends import opencode as backend_module
    from mimir_cultivate.worklink.backends.base import WorkOrder
    from mimir_cultivate.worklink.backends.registry import BackendRegistry
    monkeypatch.setenv('MIMIR_MODEL_SPEC', 'codex-plus:proof-model')
    spec = BackendRegistry(config).get('opencode').work_spec(
        WorkOrder(1, tmp_path, '', None, 30, {}), attempt=1,
        repo_url='', base_ref='', branch='', test_command='./tools/verify')
    expected = _enabled_child_env(spec, 'parity-control')
    runtime_home = expected['HOME']
    expected = {key: value.replace(runtime_home, observed['HOME']) for key, value in expected.items()}
    assert observed == expected
    if kind == 'rust':
        assert observed['RUSTUP_HOME'] == '/opt/rustup'
        assert not list(cache.iterdir()), 'probe must remove its cache write test'
    launches = [json.loads(row) for row in marker.read_text().splitlines()]
    assert [row[0] for row in launches] == (['rustc', 'cargo', 'cargo-fmt', 'cargo-clippy', 'cargo', 'sccache', 'rustc'] if kind == 'rust' else
                                             ['node', 'npm', 'npx', 'c++'] if kind == 'node' else
                                             ['uv', 'uv', 'python', 'cc'])
    assert (tmp_path / 'executed').read_text() == 'probe'
    assert launches[-1][1][-2].endswith('/probe') and launches[-1][1][-1].endswith(('.rs', '.cc', '.c'))
    assert all(row[2]['PATH'] == '/usr/local/bin:/usr/bin:/bin' for row in launches)
    if kind == 'python':
        assert launches[1][1] == ['python', 'find', '--managed-python', '--no-python-downloads', '--no-project', version]
    homes = {row[2]['HOME'] for row in launches}
    assert len(homes) == 1 and not Path(homes.pop()).exists()
    if kind == 'rust':
        assert launches[2][1] == ['--version'] and launches[3][1] == ['--version']
        assert launches[4][1] == ['nextest', '--version']
        assert launches[5][1] == ['--version']
        assert not list(sccache_dir.iterdir())
        for mode in (0o707, 0o770, 0o777):
            sccache_dir.chmod(mode)
            with pytest.raises(installer.SetupError, match='toolchain_missing: sccache'):
                installer._verify_toolchain(tmp_path, kind, version)
        sccache_dir.chmod(0o700)
        sccache = bin_dir / 'sccache'
        contents = sccache.read_text()
        sccache.write_text('#!/bin/sh\nexit 23\n')
        with pytest.raises(installer.SetupError, match='toolchain_missing: sccache'):
            installer._verify_toolchain(tmp_path, kind, version)
        sccache.unlink()
        with pytest.raises(installer.SetupError, match='toolchain_missing: sccache'):
            installer._verify_toolchain(tmp_path, kind, version)
        sccache.write_text(contents)
        sccache.chmod(0o755)
        # Cargo subcommands must be available on the fixed worker PATH,
        # independently of the installer's /opt/cargo/bin.
        for name in ('cargo-fmt', 'cargo-clippy'):
            binary = bin_dir / name
            contents = binary.read_text()
            binary.unlink()
            with pytest.raises(installer.SetupError, match='toolchain_missing: ' + name):
                installer._verify_toolchain(tmp_path, kind, version)
            binary.write_text(contents)
            binary.chmod(0o755)
        # A cache that cannot accept a file must fail before version probes.
        cache.rmdir()
        cache.write_text('not a directory')
        with pytest.raises(installer.SetupError, match='toolchain_missing: cargo'):
            installer._verify_toolchain(tmp_path, kind, version)
        cache.unlink()
        cache.mkdir()
        # Rustup proxies must fail with the *configured* gate env, not be
        # rescued by tool-specific settings injected inside the probe.
        rustc = bin_dir / 'rustc'
        rustc.write_text(f'#!{sys.executable}\nimport os, sys\n'
                         'sys.exit(7) if os.environ.get("RUSTUP_HOME") != "/opt/rustup" else None\n'
                         f'print("rustc {version}") if "--version" in sys.argv else None\n'
                         'if "-o" in sys.argv:\n'
                         ' from pathlib import Path\n'
                         ' binary = Path(sys.argv[sys.argv.index("-o") + 1])\n'
                         ' binary.write_text("#!/bin/sh\\nexit 0\\n")\n'
                         ' binary.chmod(0o755)\n')
        installer._verify_toolchain(tmp_path, kind, version)
        del config.backend_settings['opencode']['test_env']['RUSTUP_HOME']
        with pytest.raises(installer.SetupError, match='toolchain_missing: rustc'):
            installer._verify_toolchain(tmp_path, kind, version)
        config.backend_settings['opencode']['test_env']['RUSTUP_HOME'] = '/opt/rustup'
        rustc.write_text(f'#!{sys.executable}\nimport sys\n'
                         f'print("rustc {version}") if "--version" in sys.argv else None\n')
        with pytest.raises(installer.SetupError, match='toolchain_missing: cc'):
            installer._verify_toolchain(tmp_path, kind, version)
    (bin_dir / missing).unlink()
    with pytest.raises(installer.SetupError, match='toolchain_missing: ' + missing):
        installer._verify_toolchain(tmp_path, kind, version)
    if kind in {'rust', 'node'}:
        binary = bin_dir / missing
        binary.write_text(f'#!{sys.executable}\nprint({("rustc " if kind == "rust" else "v") + version + ".bad"!r})\n')
        binary.chmod(0o755)
        with pytest.raises(installer.SetupError, match='toolchain_missing: ' + missing):
            installer._verify_toolchain(tmp_path, kind, version)
    if kind == 'python':
        uv = bin_dir / 'uv'
        uv.write_text(f'#!{sys.executable}\nprint("/usr/bin/python")\n')
        uv.chmod(0o755)
        with pytest.raises(installer.SetupError, match='toolchain_missing: python'):
            installer._verify_toolchain(tmp_path, kind, version)


def test_real_image_toolchain_proof_uses_clean_env_and_negative_control(tmp_path, monkeypatch):
    import runpy

    script = Path(__file__).resolve().parents[3] / 'scripts/worklink_image_identity.py'
    proof = runpy.run_path(str(script))['TOOLCHAIN_PROOF']
    calls = []
    linked = {'cargo-fmt', 'cargo-clippy', 'rustdoc'}

    def launch(argv, **kwargs):
        assert argv[:4] == ['/command/s6-setuidgid', 'worklink', 'env', '-i']
        if argv[4] == '/usr/local/bin/python':
            assert argv[4:7] == ['/usr/local/bin/python', '-c', installer._TOOLCHAIN_WORKER_PROBE]
            env = json.loads(argv[7])
            command = 'probe'
        else:
            assignments = dict(item.split('=', 1) for item in argv[4:] if '=' in item)
            env = assignments
            command = ' '.join(arg for arg in argv[4:] if '=' not in arg)
            assert env['PATH'] == '/usr/local/bin:/usr/bin:/bin'
        assert env['CARGO_HOME'] == '/var/cache/mimir-cargo'
        assert {k: v for k, v in kwargs.items() if k != 'cwd'} == dict(
            capture_output=True, text=True, timeout=120)
        if command == 'cargo doc --offline --no-deps':
            assert (Path(kwargs['cwd']) / 'src/lib.rs').read_text() == 'pub fn proof() {}\n'
        else:
            assert kwargs['cwd'] == '/tmp'
        calls.append((command, env))
        if command == 'probe':
            return SimpleNamespace(returncode=0, stdout='ok' if 'RUSTUP_HOME' in env else 'toolchain_missing: rustc')
        required = {'cargo fmt --version': 'cargo-fmt',
                    'cargo clippy --version': 'cargo-clippy', 'rustdoc --version': 'rustdoc'}
        return SimpleNamespace(returncode=int(required.get(command) not in linked) if command in required else 0,
                               stdout='version')

    monkeypatch.setattr(subprocess, 'run', launch)
    exec(compile(proof, '<image-toolchain-proof>', 'exec'), {})
    assert [command for command, _ in calls] == [
        'probe', 'cargo fmt --version', 'cargo clippy --version', 'rustdoc --version',
        'cargo doc --offline --no-deps', 'probe']
    assert calls[0][1]['RUSTUP_HOME'] == '/opt/rustup'
    assert calls[-1][1] == {k: v for k, v in calls[0][1].items() if k != 'RUSTUP_HOME'}
    linked.remove('cargo-fmt')
    with pytest.raises(AssertionError):
        exec(compile(proof, '<missing-cargo-fmt-image-proof>', 'exec'), {})
    linked.add('cargo-fmt')
    # Mutation: a config producer that forgets Rust's required home must make
    # the live proof's positive control fail, not just its negative pass.
    original = installer.toolchain_test_env
    monkeypatch.setattr(installer, 'toolchain_test_env', lambda kind:
                        {k: v for k, v in original(kind).items() if k != 'RUSTUP_HOME'})
    with pytest.raises(AssertionError):
        exec(compile(proof, '<mutated-image-toolchain-proof>', 'exec'), {})
    assert "'-c', TOOLCHAIN_PROOF" in script.read_text()
    assert 'print(render_layer("rust", "1.90.0"' in script.read_text()


@pytest.mark.parametrize('env', [
    {'RUSTUP_HOME': '/opt/rustup', 'CARGO_HOME': '/var/cache/mimir-cargo'},
    {'UV_PYTHON_INSTALL_DIR': '/opt/uv-python'},
])
def test_toolchain_test_env_validates_paths_and_keeps_reserved_names_closed(env):
    from mimir_cultivate.worklink.backends.opencode import validate_test_env
    validate_test_env(env)
    for key in env:
        for value in ('relative', '/opt/../home/mimir', '/opt/tool\nsecret', ''):
            with pytest.raises(ValueError):
                validate_test_env({key: value})
    for key in ('PATH', 'HOME', 'LD_PRELOAD', 'GITHUB_TOKEN'):
        with pytest.raises(ValueError, match='not allowed'):
            validate_test_env({key: '/tmp/value'})


def test_sccache_test_env_defaults_and_opt_out():
    expected = {
        'RUSTUP_HOME': '/opt/rustup', 'CARGO_HOME': '/var/cache/mimir-cargo',
        'RUSTC_WRAPPER': '/usr/local/bin/sccache', 'SCCACHE_DIR': '/var/cache/mimir-sccache',
        'SCCACHE_CACHE_SIZE': '20G'}
    assert installer.toolchain_test_env('rust') == expected
    assert installer.toolchain_test_env('rust', sccache_cache_size='30G') == {
        **expected, 'SCCACHE_CACHE_SIZE': '30G'}
    assert installer.toolchain_test_env('rust', sccache=False) == {
        'RUSTUP_HOME': '/opt/rustup', 'CARGO_HOME': '/var/cache/mimir-cargo'}
    assert installer.toolchain_test_env('node') == {}
    assert installer.toolchain_test_env('python') == {'UV_PYTHON_INSTALL_DIR': '/opt/uv-python'}


@pytest.mark.parametrize('key,value', [
    ('RUSTC_WRAPPER', '/usr/local/bin/sccache'),
    ('SCCACHE_DIR', '/workspace/compiler-cache'),
    ('SCCACHE_CACHE_SIZE', '20G'),
    ('SCCACHE_CACHE_SIZE', '512M'),
])
def test_sccache_test_env_accepts_safe_values(key, value):
    from mimir_cultivate.worklink.backends.opencode import validate_test_env
    validate_test_env({key: value})


@pytest.mark.parametrize('key,values', [
    ('RUSTC_WRAPPER', ('', 'sccache', '/tmp/sccache', '/bin/sh', '/usr/local/bin/sccache ',
                       '/usr/local/bin/../bin/sccache', '/usr/local/bin/sccache\n')),
    ('SCCACHE_DIR', ('', 'cache', '/workspace/../cache', '/cache\n', '/cache\x00')),
    ('SCCACHE_CACHE_SIZE', ('', '0G', '-20G', '20', '20GB', '20g', '1.5G', '20G ',
                           '20G\n', '20G;id', '/20G', None)),
    ('SCCACHE_BUCKET', ('bucket',)),
    ('SCCACHE_ENDPOINT', ('https://example.com',)),
])
def test_sccache_test_env_rejects_unsafe_values(key, values):
    from mimir_cultivate.worklink.backends.opencode import validate_test_env
    for value in values:
        with pytest.raises(ValueError):
            validate_test_env({key: value})


@pytest.mark.parametrize('kind,digest', [
    ('rust', 'f42061aa822a85caa52058027b404e45eda753e6dd3edd7648c5cb7b7aed8d34'),
    ('node', 'a0afe9b11dfa69081a6a920256fb34049ddb27948003d47f5a49b31dcb1f6dbd'),
    ('python', '12919e52b99a62f515e5225777eb559546ec24c552d324224f5192834f848e8f'),
])
def test_sccache_opt_out_layer_matches_reviewed_bytes(kind, digest):
    # Rust/Node retain the pre-cache bytes, including the nextest pin.
    # Python's oracle includes the reviewed checksum-verified uv archive install.
    layer = installer.render_layer(kind, '1.99.1', 'root:sha', sccache=False)
    assert hashlib.sha256(layer.encode()).hexdigest() == digest
    if kind != 'rust':
        assert installer.render_layer(kind, '1.99.1', 'root:sha') == layer


def test_sccache_compose_persists_private_worker_cache_and_opt_out():
    from mimir.scaffold_docker import render_compose_yml
    template = render_compose_yml(service_name='agent', web_port=8123, mode='pypi')
    uncached = installer.render_compose(template, 'image:sha', 'rust', 'repo', sccache=False)
    # Pin the combined renderer against the historical Playwright rendering,
    # authorizing only main's exact cargo mounts, volume and init addition.
    historical = yaml.safe_load(uncached)
    historical['services']['init']['command'][0] = _previous_workspace_init(
        historical['services']['init']['command'][0])
    assert historical['volumes'].pop('cargo') is None
    for service in ('agent', 'init'):
        historical['services'][service]['volumes'].remove('cargo:/var/cache/mimir-cargo')
    cargo_init = ' && install -d -o worklink -g worklink -m 0700 /var/cache/mimir-cargo'
    assert historical['services']['init']['command'][0].count(cargo_init) == 1
    historical['services']['init']['command'][0] = historical['services']['init']['command'][0].replace(cargo_init, '')
    previous = yaml.safe_dump(historical, sort_keys=False)
    anchor = '      MIMIR_ACP_ENABLED:'
    assert previous.count(anchor) == 1
    previous = previous.replace(anchor,
        '      PLAYWRIGHT_BROWSERS_PATH: /var/cache/mimir-playwright\n' + anchor)
    assert hashlib.sha256(previous.encode()).hexdigest() == (
        '97a8a160da4d2ce15adbe93d693b8a304ffe7d24835ce18c0cd03d4141fa7c21')
    cached = yaml.safe_load(installer.render_compose(template, 'image:sha', 'rust', 'repo'))
    plain = yaml.safe_load(uncached)
    assert plain['volumes']['cargo'] is None
    assert 'sccache' not in uncached
    for service in ('agent', 'init'):
        assert 'cargo:/var/cache/mimir-cargo' in plain['services'][service]['volumes']
        mounts = cached['services'][service]['volumes']
        assert mounts == [
            *plain['services'][service]['volumes'],
            'sccache:/var/cache/mimir-sccache', 'sccache-mimir:/var/cache/mimir-sccache-mimir',
        ]
    assert cached['volumes'] == {**plain['volumes'], 'sccache': None, 'sccache-mimir': None}
    command = cached['services']['init']['command'][0]
    assert command.endswith(
        ' && install -d -o worklink -g worklink -m 0700 /var/cache/mimir-sccache'
        ' && install -d -o mimir -g mimir -m 0700 /var/cache/mimir-sccache-mimir')
    assert cached['services']['agent']['environment']['MIMIR_SHELL_PASS_ENV'].endswith(
        ',RUSTC_WRAPPER,SCCACHE_DIR,SCCACHE_CACHE_SIZE,PLAYWRIGHT_BROWSERS_PATH')
    for kind in ('node', 'python'):
        assert 'cargo' not in yaml.safe_load(
            installer.render_compose(template, 'image:sha', kind, 'repo'))['volumes']
        assert installer.render_compose(template, 'image:sha', kind, 'repo') == (
            installer.render_compose(template, 'image:sha', kind, 'repo', sccache=False))
    # Independently preserve main's byte oracle, removing only this PR's
    # browser mount, init and pass-through additions from the combined tree.
    historical = yaml.safe_load(uncached)
    historical['services']['init']['command'][0] = _previous_workspace_init(
        historical['services']['init']['command'][0])
    assert historical['volumes'].pop('playwright') is None
    for service in ('agent', 'init'):
        historical['services'][service]['volumes'].remove('playwright:/var/cache/mimir-playwright')
    browser_init = ' && install -d -o worklink -g worklink -m 0700 /var/cache/mimir-playwright'
    assert historical['services']['init']['command'][0].count(browser_init) == 1
    historical['services']['init']['command'][0] = historical['services']['init']['command'][0].replace(browser_init, '')
    assert historical['services']['agent']['environment']['MIMIR_SHELL_PASS_ENV'] == (
        'RUSTUP_HOME,CARGO_HOME,PLAYWRIGHT_BROWSERS_PATH')
    historical['services']['agent']['environment']['MIMIR_SHELL_PASS_ENV'] = 'RUSTUP_HOME,CARGO_HOME'
    assert hashlib.sha256(yaml.safe_dump(historical, sort_keys=False).encode()).hexdigest() == (
        '3aa6761a9ec0f5166b5744a077cee96b270896e23e91bad7d18157402c603cb2')


@pytest.mark.parametrize('sccache', [False, True])
def test_rust_cache_volume_init_repairs_owner_mode_and_preserves_contents(tmp_path, sccache):
    from mimir.scaffold_docker import render_compose_yml

    template = render_compose_yml(service_name='agent', web_port=8123, mode='pypi')
    init = yaml.safe_load(installer.render_compose(
        template, 'image:sha', 'rust', 'repo', sccache=sccache))['services']['init']
    assert init['user'] == 'root'
    command = init['command'][0]
    caches = {'/var/cache/mimir-playwright': 'worklink', '/var/cache/mimir-cargo': 'worklink'}
    if sccache:
        caches.update({installer.SCCACHE_DIR: 'worklink', installer.SCCACHE_MIMIR_DIR: 'mimir'})
    # Run the rendered init without Docker or host accounts. Only paths and
    # account resolution are mapped; install/chown/chmod are the real utilities.
    owners = {
        'worklink': (1002, 1002) if os.geteuid() == 0 else (os.geteuid(), os.getegid()),
        'mimir': (1001, 1001) if os.geteuid() == 0 else (os.geteuid(), os.getegid()),
    }
    for cache, user in caches.items():
        assert f'install -d -o {user} -g {user} -m 0700 {cache}' in init['command'][0].split(' && ')
    command = command.replace('1001:1001', f'{os.geteuid()}:{os.getegid()}')
    for user, (uid, gid) in owners.items():
        command = command.replace(f'-o {user} -g {user}', f'-o {uid} -g {gid}')
    for path in ('/workspace', '/home/mimir'):
        command = command.replace(path, str(tmp_path / path.lstrip('/')))
    command += ' '
    for cache in caches:
        command = command.replace(f' {cache} ', f' {tmp_path / cache.lstrip("/")} ')
        (tmp_path / cache.lstrip('/')).mkdir(parents=True, mode=0o755)
    for attempt in range(2):  # Fresh volume, then an upgrade/re-run with contents.
        result = subprocess.run([*init['entrypoint'], command], capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        for cache, user in caches.items():
            directory = tmp_path / cache.lstrip('/')
            info = directory.stat()
            assert (info.st_uid, info.st_gid, info.st_mode & 0o777) == (*owners[user], 0o700)
            marker = directory / 'persisted-crate'
            if attempt:
                assert marker.read_bytes() == b'cached data'
            else:
                marker.write_bytes(b'cached data')
                # Upgrade must repair a volume root, not rely on image metadata.
                directory.chmod(0o755)
                if os.geteuid() == 0:
                    os.chown(directory, 0, 0)


@pytest.mark.parametrize('cache', ['/var/cache/mimir-cargo', installer.SCCACHE_DIR, installer.SCCACHE_MIMIR_DIR])
def test_rust_cache_volume_init_fails_closed_on_permission_error(cache):
    from mimir.scaffold_docker import render_compose_yml

    template = render_compose_yml(service_name='agent', web_port=8123, mode='pypi')
    init = yaml.safe_load(installer.render_compose(template, 'image:sha', 'rust', 'repo'))['services']['init']
    # Inject an install failure without touching host paths or needing root.
    functions = ('mkdir() { :; }; find() { :; }; chown() { :; }; chmod() { :; }; '
                 f'install() {{ echo "$*"; case "$*" in *" {cache}") return 23;; esac; }}; ')
    result = subprocess.run([*init['entrypoint'], functions + init['command'][0]],
                            capture_output=True, text=True)
    assert result.returncode == 23
    assert result.stdout.splitlines()[-1].endswith(cache)


@pytest.mark.parametrize('sccache', [False, True])
@pytest.mark.parametrize('no_start', [False, True])
def test_rust_cache_volume_upgrade_from_previous_rendering(setup_environment, monkeypatch, sccache, no_start):
    deploy, args, state, calls, invoke = setup_environment
    state['repository_files'] = {'rust-toolchain.toml': '[toolchain]\nchannel = "1.99.1"'}
    args.sccache = sccache
    args.no_start = no_start
    render = installer.render_compose

    def previous_rendering(*a, **kw):
        # Model a release with cache directories only in the image layer.
        doc = yaml.safe_load(render(*a, **kw))
        for name, path, user in [
            ('cargo', '/var/cache/mimir-cargo', 'worklink'),
            ('sccache', installer.SCCACHE_DIR, 'worklink'),
            ('sccache-mimir', installer.SCCACHE_MIMIR_DIR, 'mimir'),
        ]:
            doc['volumes'].pop(name, None)
            for service in ('agent', 'init'):
                mounts = doc['services'][service]['volumes']
                if f'{name}:{path}' in mounts:
                    mounts.remove(f'{name}:{path}')
            doc['services']['init']['command'][0] = doc['services']['init']['command'][0].replace(
                f' && install -d -o {user} -g {user} -m 0700 {path}', '', 1)
        return yaml.safe_dump(doc, sort_keys=False)

    with monkeypatch.context() as old:
        old.setattr(installer, 'render_compose', previous_rendering)
        invoke()
    previous_compose = (deploy / 'compose.yml').read_bytes()
    args.mimir_version = '1.0.1'
    assert args.force is False
    for _ in range(2):
        calls.clear()
        invoke()  # Upgrade, then same-release re-run; neither requires --force.
        compose = (deploy / 'compose.yml').read_bytes()
        assert compose != previous_compose
        manifest = json.loads((deploy / 'manifest.json').read_text())
        assert manifest['generated_sha256']['compose.yml'] == hashlib.sha256(compose).hexdigest()
        doc = yaml.safe_load(compose)
        for service in ('agent', 'init'):
            assert 'cargo:/var/cache/mimir-cargo' in doc['services'][service]['volumes']
            assert ('sccache:' + installer.SCCACHE_DIR in doc['services'][service]['volumes']) is sccache
            assert ('sccache-mimir:' + installer.SCCACHE_MIMIR_DIR in doc['services'][service]['volumes']) is sccache
        assert ['docker', 'compose', 'run', '--rm', 'init'] in calls
        assert not any('down' in argv or 'volume' in argv or '-v' in argv for argv in calls)
        assert (['docker', 'compose', 'up', '-d', 'agent'] in calls) is not no_start


def test_sccache_layer_pins_both_architectures_and_root_owned_binary():
    layer = installer.render_layer('rust', '1.99.1', 'root:sha')
    assert installer.DEFAULT_SCCACHE_VERSION == '0.20.1'
    assert 'https://github.com/mozilla/sccache/releases/download/v0.20.1/$archive.tar.gz' in layer
    assert 'archive=sccache-v0.20.1-$triple' in layer
    assert 'amd64) triple=x86_64-unknown-linux-musl; sha256=c9f6c5a3ae84d9da0956b28c357a365827bda33f3383647fc0b67484c74a5ea9' in layer
    assert 'arm64) triple=aarch64-unknown-linux-musl; sha256=505324daad5fcbb1a3cab5d57d26ef42baf4d10b236df7de93a008196f1f2230' in layer
    assert 'install -o root -g root -m 0755 "/tmp/sccache-install/$archive/sccache" /usr/local/bin/sccache' in layer
    assert 'RUN set -eu; install -d -o worklink -g worklink -m 0700 /var/cache/mimir-sccache\n' in layer
    assert 'RUN set -eu; install -d -o mimir -g mimir -m 0700 /var/cache/mimir-sccache-mimir\n' in layer
    assert 'ENV RUSTC_WRAPPER=/usr/local/bin/sccache SCCACHE_DIR=/var/cache/mimir-sccache SCCACHE_CACHE_SIZE=20G\n' in layer


@pytest.mark.parametrize('arch', ['amd64', 'arm64', 'unsupported'])
@pytest.mark.parametrize('valid_checksum', [False, True])
def test_sccache_layer_checksum_check_executes_before_extraction(tmp_path, monkeypatch, arch, valid_checksum):
    version = installer.DEFAULT_SCCACHE_VERSION
    if valid_checksum and arch != 'unsupported':
        # The positive control owns its download AND its pin; no network or Docker.
        monkeypatch.setitem(installer.SCCACHE_SHA256, version, {
            **installer.SCCACHE_SHA256[version], arch: hashlib.sha256(b'downloaded archive').hexdigest()})
    layer = installer.render_layer('rust', '1.99.1', 'root:sha')
    script = next(line.removeprefix('RUN ') for line in layer.splitlines() if '/tmp/sccache.tar.gz' in line)
    script = script.replace('/tmp/sccache', str(tmp_path / 'sccache'))
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    marker = tmp_path / 'extracted'
    installed = tmp_path / 'installed'
    for name, body in [
        ('dpkg', f'echo {arch}'),
        ('curl', 'printf "downloaded archive" > "$2"'),
        ('tar', f'touch {marker}'),
        ('install', f'touch {installed}'),
    ]:
        path = bin_dir / name
        path.write_text('#!/bin/sh\n' + body + '\n')
        path.chmod(0o755)
    result = subprocess.run(['/bin/sh', '-c', script], capture_output=True, text=True,
                            env=dict(os.environ, PATH=str(bin_dir) + ':/usr/bin:/bin'))
    if valid_checksum and arch != 'unsupported':
        assert result.returncode == 0, result.stderr
        assert marker.exists() and installed.exists()
    else:
        assert result.returncode != 0
        assert not marker.exists() and not installed.exists()
        if arch != 'unsupported':
            assert 'FAILED' in result.stdout


def test_sccache_repository_pin_requires_reviewed_hashes():
    pin = installer._tool_pin({'workflow': 'tool: sccache@0.12.0'}, 'sccache', installer.DEFAULT_SCCACHE_VERSION)
    assert pin == '0.12.0'
    assert '/v0.12.0/$archive.tar.gz' in installer.render_layer(
        'rust', '1.99.1', 'root:sha', sccache_version=pin)
    with pytest.raises(installer.SetupError, match='No verified sccache checksums'):
        installer.render_layer('rust', '1.99.1', 'root:sha', sccache_version='999.0.0')
    with pytest.raises(installer.SetupError, match='Conflicting sccache'):
        installer._tool_pin({'a': 'sccache@0.12.0', 'b': 'sccache@0.20.1'}, 'sccache', pin)


def test_sccache_setup_options_persist_and_reconcile(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state['repository_files'] = {
        'rust-toolchain.toml': '[toolchain]\nchannel = "1.99.1"',
        '.github/workflows/build.yml': 'tool: sccache@0.12.0'}
    args.sccache_cache_size = '30G'
    invoke()
    assert '/v0.12.0/' in (deploy / 'Dockerfile.toolchain').read_text()
    assert 'SCCACHE_CACHE_SIZE=30G' in (deploy / 'Dockerfile.toolchain').read_text()
    provision = (deploy / 'provision.py').read_text()
    assert "sccache=m.get('sccache', True)" in provision
    assert "sccache_cache_size=m.get('sccache_cache_size', '20G')" in provision
    args.sccache_cache_size = None
    invoke()
    manifest = json.loads((deploy / 'manifest.json').read_text())
    assert manifest['sccache'] is True and manifest['sccache_cache_size'] == '30G'
    args.sccache = False
    invoke()
    assert 'sccache' not in (deploy / 'Dockerfile.toolchain').read_text()
    assert 'sccache' not in yaml.safe_load((deploy / 'compose.yml').read_text())['volumes']
    args.sccache = None
    invoke()
    assert json.loads((deploy / 'manifest.json').read_text())['sccache'] is False
    args.sccache = True
    args.sccache_cache_size = '20G;id'
    before = {p.name: p.read_bytes() for p in deploy.iterdir() if p.is_file()}
    with pytest.raises(installer.SetupError, match='positive size'):
        invoke()
    assert before == {p.name: p.read_bytes() for p in deploy.iterdir() if p.is_file()}


def test_sccache_setup_rejects_non_boolean_saved_option(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state['repository_files'] = {'rust-toolchain.toml': '[toolchain]\nchannel = "1.99.1"'}
    invoke()
    path = deploy / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['sccache'] = 'false'
    path.write_text(json.dumps(manifest))
    with pytest.raises(installer.SetupError, match='expected a boolean'):
        invoke()


def test_sccache_setup_flags():
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest='command'))
    assert parser.parse_args(['cultivate', 'setup']).sccache is None
    assert parser.parse_args(['cultivate', 'setup', '--no-sccache']).sccache is False
    args = parser.parse_args(['cultivate', 'setup', '--sccache', '--sccache-cache-size', '30G'])
    assert args.sccache is True and args.sccache_cache_size == '30G'


@pytest.mark.parametrize('failure', ['owner', 'symlink', 'missing', 'unwritable'])
def test_sccache_toolchain_probe_rejects_invalid_cache(tmp_path, failure):
    cargo = tmp_path / 'cargo'
    cargo.mkdir()
    cache = tmp_path / 'cache'
    cache.mkdir(mode=0o700)
    prefix = 'import os, tempfile\n'
    if failure == 'owner':
        prefix += f'os.geteuid = lambda: {os.geteuid() + 1}\n'
    elif failure == 'symlink':
        link = tmp_path / 'link'
        link.symlink_to(cache)
        cache = link
    elif failure == 'missing':
        cache.rmdir()
    else:
        # Root can write a mode-000 directory. Inject the owned IO failure instead.
        prefix += ('real_temp = tempfile.NamedTemporaryFile\n'
                   'def temp(*args, **kwargs):\n'
                   f' if str(kwargs.get("dir")) == {str(cache)!r}: raise PermissionError("denied")\n'
                   ' return real_temp(*args, **kwargs)\n'
                   'tempfile.NamedTemporaryFile = temp\n')
    env = {**installer.toolchain_test_env('rust'), 'HOME': '/nonexistent-worker-home',
           'CARGO_HOME': str(cargo), 'SCCACHE_DIR': str(cache)}
    result = subprocess.run([sys.executable, '-I', '-S', '-c', prefix + installer._TOOLCHAIN_WORKER_PROBE,
                             json.dumps(env), 'rust', '1.99.1'], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == 'toolchain_missing: sccache'


def test_existing_env_never_overwrites_operator_secrets(tmp_path):
    installer._env(tmp_path, {"MIMIR_API_KEY": "generated", "GITHUB_TOKEN": "original"})
    before = (tmp_path / "compose.env").read_bytes()
    with pytest.raises(installer.SetupError, match="GITHUB_TOKEN"):
        installer._env(tmp_path, {"MIMIR_API_KEY": "new", "GITHUB_TOKEN": "different"})
    assert (tmp_path / "compose.env").read_bytes() == before


def _provision_env(monkeypatch, tmp_path):
    """The program sets both itself; this also puts them back after the test."""
    monkeypatch.setenv("HOME", str(tmp_path / "user"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "user/.cache"))


def _provision_script(program, manifest, home):
    """The provisioning program, with its container paths moved into the test's directory."""
    workspace = home.parent
    return (program
            .replace('/opt/cultivate-manifest.json', str(manifest))
            .replace("'/home/mimir'", repr(str(workspace / 'user')))
            .replace("'/home/mimir/.cache'", repr(str(workspace / 'user/.cache')))
            .replace('/home/mimir/agent', str(home))
            .replace("Path('/workspace')", 'Path(' + repr(str(workspace)) + ')')
            .replace("Path('/workspace/worklink/base')", 'Path(' + repr(str(workspace / 'worklink/base')) + ')'))


@pytest.fixture
def provisioned_skills(tmp_path, monkeypatch):
    """Execute the actual one-shot provision program with a seeded home and fake Git."""
    from mimir.plugins import skills

    monkeypatch.setenv('MIMIR_PLUGINS', 'cultivate')
    _provision_env(monkeypatch, tmp_path)
    home = tmp_path / 'home'
    (home / 'state').mkdir(parents=True)
    repo = tmp_path / 'repo'
    (repo / '.git').mkdir(parents=True)
    manifest = tmp_path / 'manifest.json'
    manifest.write_text(json.dumps({
        'slug': 'org/repo', 'branch': 'main', 'toolchain': 'node', 'owner': 'owner',
        'display': 'Owner', 'email': 'owner@example.com', 'test': 'npm test',
        'review_tests': 'targeted', 'auto_review': 'requested-only', 'rotate': False,
        'saga_model_spec': 'openai:model', 'embedding': 'local', 'reembed': False,
    }))
    script = _provision_script(installer._PROVISION, manifest, home)
    monkeypatch.setattr(installer, '_provision_saga', lambda *a, **kw: False)
    monkeypatch.setattr(installer, '_provision_worklink', lambda *a, **kw: False)

    def git(argv, **kwargs):
        if 'remote.origin.url' in argv:
            return subprocess.CompletedProcess(argv, 0, stdout='https://github.com/org/repo.git\n')
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(subprocess, 'run', git)
    selected = {skill.name: skill for skill in skills.selected_skills()}
    defaults = {name: selected[name] for name in ('github-poller', 'github-ci-watch', 'github', 'review')}

    def run():
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})

    return home, manifest, defaults, run


OLD_SAGA, NEW_SAGA, THIRD_SAGA = "codex-plus:gpt-5.6-luna:low", "claude-code:sonnet:low", "codex-plus:gpt-other:low"


@pytest.fixture
def provisioned_deployment(codex_deployment, setup_environment, provisioned_skills, monkeypatch):
    """The real setup and the provisioning program that it writes, on one agent home."""
    deploy, token, calls, switch = codex_deployment
    args, state = setup_environment[1:3]
    home = provisioned_skills[0]
    git = subprocess.run
    monkeypatch.setattr(subprocess, "run", lambda argv, **kw: git(argv, **kw) if argv[0] == "git" else (
        kw["stdout"].write(b"owner-key\n"), subprocess.CompletedProcess(argv, 0))[1])
    monkeypatch.setattr(installer, "_provision_saga", functools.partial(
        REAL_PROVISION_SAGA, prefetch=lambda: None, repair=lambda *a, **kw: {}))
    state["provision_errors"] = []

    def provision():
        program = _provision_script((deploy / "provision.py").read_text(), deploy / "manifest.json", home)
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                exec(compile(program, "provision.py", "exec"), {"__name__": "__main__"})
        except Exception as exc:  # As `_run` reports it; Ctrl-C passes through.
            state["provision_errors"].append(str(exc))
            raise installer._CommandFailed("docker failed", str(exc)) from None
        state["program_output"] = output.getvalue()
        return output.getvalue()

    state["provision"] = provision

    def run(saga):
        agent = "claude-code:sonnet" if saga == NEW_SAGA else "codex-plus:gpt-builders"
        switch(agent, token=str(token) if saga == NEW_SAGA else None, saga=saga)

    run(OLD_SAGA)
    return deploy, home, args, state, run


def _make_unrecorded(deploy, home, **models):
    """As a setup without the list of models left it."""
    (home / ".mimir/saga-setup-models").unlink()
    manifest = json.loads((deploy / "manifest.json").read_text())
    del manifest["saga_model_history"]
    (deploy / "manifest.json").write_text(json.dumps({**manifest, "previous_saga_model_spec": None, **models}))


def _edit_saga_model(path):
    edited = re.sub(r'(?m)^model = "(gpt-5.6-luna|gpt-other|sonnet)"$', 'model = "gpt-mine"', path.read_text())
    assert edited != path.read_text()
    path.write_text(edited)
    return edited


@contextlib.contextmanager
def _failing(state, monkeypatch, step, error):
    """Let every run fail or be interrupted before, in or after provisioning."""
    def fail(argv):
        if step == "login" and argv[-1] == installer._CODEX_LOGIN_PROBE or step == "up" and argv[-3:-1] == ["up", "-d"]:
            raise error("deliberate")

    def refuse(*args, **kwargs):
        raise (RuntimeError if error is installer.SetupError else error)("deliberate")

    with monkeypatch.context() as patch:
        patch.setitem(state, "fail", fail)
        if step == "provision":
            patch.setattr(installer, "_provision_worklink", refuse)
        elif step == "saga":
            saga = installer._provision_saga
            patch.setattr(installer, "_provision_saga", lambda *a, **kw: (saga(*a, **kw), refuse()))
        yield


_FAILED_RUNS = pytest.mark.parametrize("step,force,error", [
    (step, force, error) for step in ("login", "provision", "saga", "up")
    for force, error in ((False, installer.SetupError), (True, installer.SetupError), (False, KeyboardInterrupt))])


@_FAILED_RUNS
def test_setup_works_with_any_model_after_failed_runs(provisioned_deployment, monkeypatch, step, force, error):
    deploy, home, args, state, run = provisioned_deployment
    _make_unrecorded(deploy, home)
    args.force = force
    path = home / "saga.toml"
    for retry in (OLD_SAGA, THIRD_SAGA, NEW_SAGA):
        before = path.read_bytes()
        with _failing(state, monkeypatch, step, error):
            for saga in (NEW_SAGA, THIRD_SAGA):
                with pytest.raises(error):
                    run(saga)
                # Until the first change, the old agent can restart with its own models.
                assert step in {"saga", "up"} or path.read_bytes() == before
        run(retry)
        assert set(state["provision_errors"]) <= {"deliberate"}
        assert tomllib.loads(path.read_text())["llm"] == installer._saga_settings(retry, "local")["llm"]


@_FAILED_RUNS
def test_failed_runs_do_not_hide_an_operator_saga_edit(provisioned_deployment, monkeypatch, step, force, error):
    deploy, home, args, state, run = provisioned_deployment
    _make_unrecorded(deploy, home)
    args.force = force
    path = home / "saga.toml"
    with _failing(state, monkeypatch, step, error), pytest.raises(error):
        run(NEW_SAGA)
    edited = _edit_saga_model(path)
    for saga in (OLD_SAGA, THIRD_SAGA):
        with pytest.raises(installer.SetupError):
            run(saga)
        assert "[llm] conflicts" in state["provision_errors"][-1] and path.read_text() == edited


def test_saga_model_of_an_older_setup_in_between_is_not_an_operator_edit(provisioned_deployment):
    deploy, home, args, state, run = provisioned_deployment
    record = (home / ".mimir/saga-setup-models").read_text()
    run(THIRD_SAGA)
    _make_unrecorded(deploy, home)
    (home / ".mimir/saga-setup-models").write_text(record)
    run(NEW_SAGA)
    assert tomllib.loads((home / "saga.toml").read_text())["llm"]["provider"] == "claude_code"


def test_program_reports_changes_before_and_in_the_saga_step(provisioned_deployment):
    deploy, home, args, state, run = provisioned_deployment
    run(OLD_SAGA)
    assert state["program_output"] == "SETUP_CHANGED=0\n"
    run(THIRD_SAGA)
    assert state["program_output"] == "SETUP_CHANGED=1\n"
    inventory = yaml.safe_load((home / "repositories.yaml").read_text())
    inventory["allowed_roots"].pop()
    (home / "repositories.yaml").write_text(yaml.safe_dump(inventory, sort_keys=False))
    run(THIRD_SAGA)
    assert state["program_output"] == "SETUP_CHANGED=1\n"


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("retry", [OLD_SAGA, NEW_SAGA, THIRD_SAGA])
def test_manifest_of_a_failed_older_setup_names_both_saga_models(provisioned_deployment, retry, edited):
    deploy, home, args, state, run = provisioned_deployment
    path = home / "saga.toml"
    # With --force, before its Saga step: the manifest is new and saga.toml is not.
    _make_unrecorded(deploy, home, saga_model_spec=THIRD_SAGA, previous_saga_model_spec=OLD_SAGA)
    if edited:
        before = _edit_saga_model(path)
        with pytest.raises(installer.SetupError):
            run(retry)
        assert "[llm] conflicts" in state["provision_errors"][-1] and path.read_text() == before
    else:
        run(retry)
        assert tomllib.loads(path.read_text())["llm"] == installer._saga_settings(retry, "local")["llm"]


@pytest.mark.parametrize("field,value", [
    ("saga_model_history", None), ("saga_model_history", 5), ("saga_model_history", OLD_SAGA),
    ("saga_model_history", [OLD_SAGA, 5]), ("saga_model_history", [None]), ("saga_model_spec", {"model": OLD_SAGA})])
def test_invalid_saga_models_in_the_manifest_are_refused(codex_deployment, field, value):
    deploy, token, calls, switch = codex_deployment
    manifest = json.loads((deploy / "manifest.json").read_text())
    (deploy / "manifest.json").write_text(json.dumps({**manifest, field: value}))
    before = _generated(deploy)
    with pytest.raises(installer.SetupError, match="^Invalid Saga models in manifest.json"):
        switch("codex-plus:gpt-builders")
    assert _generated(deploy) == before and not calls


def test_manifest_names_each_saga_model_once(provisioned_deployment):
    deploy, *_, run = provisioned_deployment
    for saga in (OLD_SAGA, OLD_SAGA, NEW_SAGA, NEW_SAGA, OLD_SAGA, THIRD_SAGA):
        run(saga)
    assert json.loads((deploy / "manifest.json").read_text())["saga_model_history"] == [OLD_SAGA, NEW_SAGA]


@pytest.mark.parametrize("damage", [
    b"codex-plus:gpt-5.6-luna:low\ncodex-pl", b"\ncodex-plus:gpt-5.6-luna:low", b"codex-plus:gpt-5.6-luna:low\n\0\0",
    b"", b"codex-plus:gpt-5.6-luna:low\n\xff", None],
    ids=["cut line", "blank line", "NUL", "empty", "not UTF-8", "unreadable"])
def test_damaged_list_of_saga_models_is_ignored_and_repaired(provisioned_deployment, damage):
    deploy, home, args, state, run = provisioned_deployment
    path, record = home / "saga.toml", home / ".mimir/saga-setup-models"

    def spoil():
        if damage is None:
            record.chmod(0)
        else:
            record.write_bytes(damage)

    for saga in (OLD_SAGA, NEW_SAGA, THIRD_SAGA):
        spoil()
        run(saga)
        assert tomllib.loads(path.read_text())["llm"] == installer._saga_settings(saga, "local")["llm"]
        assert {OLD_SAGA, saga} <= set(record.read_text().splitlines()) <= {OLD_SAGA, NEW_SAGA, THIRD_SAGA}
    edited = _edit_saga_model(path)
    for saga in (OLD_SAGA, NEW_SAGA, THIRD_SAGA):
        spoil()
        with pytest.raises(installer.SetupError):
            run(saga)
        assert "[llm] conflicts" in state["provision_errors"][-1] and path.read_text() == edited


def test_unchanged_list_of_saga_models_is_not_written_again(provisioned_deployment):
    deploy, home, args, state, run = provisioned_deployment
    run(THIRD_SAGA)
    before = (home / ".mimir/saga-setup-models").stat()
    run(OLD_SAGA)
    after = (home / ".mimir/saga-setup-models").stat()
    assert (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)


@pytest.mark.parametrize("reembed", [False, True])
@pytest.mark.parametrize("failure", ["worklink", "skill", "roles", "key link", "key", "saga"])
def test_refused_provisioning_changes_neither_saga_models_nor_skills(
        provisioned_deployment, monkeypatch, failure, reembed):
    deploy, home, args, state, run = provisioned_deployment
    (home / ".mimir/saga.db").touch()
    args.reembed, args.rotate_web_key = reembed, failure == "saga"
    path, key, identities = home / "saga.toml", home / "owner-web-key", home / "state/identities.yaml"
    shutil.rmtree(home / "skills/cultivate-review")
    if failure == "worklink":
        monkeypatch.setattr(installer, "_provision_worklink", lambda *a, **kw: exec("raise RuntimeError('deliberate')"))
    elif failure == "skill":
        (home / "skills/cultivate-github/SKILL.md").write_text("operator edit")
    elif failure == "roles":
        doc = yaml.safe_load(identities.read_text())
        doc["people"][0]["access"]["roles"] = ["user"]
        identities.write_text(yaml.safe_dump(doc))
    elif failure == "key link":
        key.rename(home / "kept-key")
        key.symlink_to(home / "kept-key")
    elif failure == "key":
        key.write_text("another key\n")
    else:
        path.write_text(path.read_text().replace("gpt-5.6-luna", "gpt-mine"))
    before = path.read_bytes(), key.read_bytes(), identities.read_bytes()
    with pytest.raises(installer.SetupError):
        run(NEW_SAGA)
    assert re.search("deliberate|modified Cultivate skill|without admin|must not be a symlink|no longer matches"
                     r"|\[llm\] conflicts", state["provision_errors"][-1])
    assert (path.read_bytes(), key.read_bytes(), identities.read_bytes()) == before
    assert not (home / "skills/cultivate-review").exists()


def test_rotation_replaces_an_owner_key_that_no_longer_matches(provisioned_deployment):
    from mimir.identities import hash_web_key

    deploy, home, args, state, run = provisioned_deployment
    key = home / "owner-web-key"
    key.write_text("another key\n")
    args.rotate_web_key = True
    run(OLD_SAGA)
    assert key.read_text() != "another key\n"
    person = yaml.safe_load((home / "state/identities.yaml").read_text())["people"][0]
    assert hash_web_key(key.read_text().strip()) in person["aliases"]


def test_linked_saga_file_is_refused_without_reading_it(provisioned_deployment):
    deploy, home, args, state, run = provisioned_deployment
    (home / "saga.toml").unlink()
    (home / "not-toml").write_text("= private")
    (home / "saga.toml").symlink_to(home / "not-toml")
    with pytest.raises(installer.SetupError):
        run(NEW_SAGA)
    assert state["provision_errors"] == ["saga.toml must be a regular file; reconcile it manually"]


def test_provision_upgrades_recorded_poller_and_backs_up_tree(provisioned_skills, monkeypatch, capsys):
    import mimir.plugins.skills as skills
    from mimir.skill_install import _file_hashes

    home, manifest, defaults, run = provisioned_skills
    for skill in defaults.values():
        skills.install_skill(home, skill)
    poller = home / 'skills/cultivate-github-poller/scripts/poller.py'
    assert _file_hashes(poller.parents[1]) == skills.skill_inventory(defaults['github-poller'])
    assert skills.skill_state(home, defaults['github-poller']) == 'installed'
    poller.write_text('# historical poller without _auto_review_mode\n')
    old_tree = _file_hashes(poller.parents[1])
    recorded = skills.previous_skill_inventories
    def inventories(skill):
        return {'fixture-older-release': old_tree, **recorded(skill)} if skill.name == 'github-poller' else recorded(skill)
    monkeypatch.setattr(skills, 'previous_skill_inventories', inventories)
    assert skills.skill_state(home, defaults['github-poller']) == 'upgrade available'

    run()
    output = capsys.readouterr().out
    assert re.search(r'Upgraded skill cultivate:github-poller \(fixture-older-release -> [^)]+\)', output)
    assert output.count('Upgraded skill ') == 1
    assert 'SETUP_CHANGED=1' in output
    assert skills.skill_state(home, defaults['github-poller']) == 'installed'
    assert '_auto_review_mode' in poller.read_text()
    backups = list((home / '.mimir/plugin-skill-backups').glob('cultivate-github-poller-*'))
    assert len(backups) == 1
    assert _file_hashes(backups[0]) == old_tree
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    assert len(list((home / '.mimir/plugin-skill-backups').iterdir())) == 1


@pytest.mark.parametrize('name', ['chainlink-orchestrator', 'worklink-tool-pins'])
def test_provision_upgrades_installed_default_skill(provisioned_skills, monkeypatch, capsys, name):
    from mimir.plugins import skills
    from mimir.skill_install import _file_hashes

    home, _, _, run = provisioned_skills
    skill = next(s for s in skills.selected_skills() if s.label == 'cultivate:' + name)
    assert skill.default
    skills.install_skill(home, skill)
    path = home / 'skills' / skill.dirname / 'SKILL.md'
    path.write_text('previous packaged skill\n')
    old_tree = _file_hashes(path.parent)
    recorded = skills.previous_skill_inventories

    def inventories(candidate):
        return ({'fixture-older-release': old_tree, **recorded(candidate)}
                if candidate == skill else recorded(candidate))

    monkeypatch.setattr(skills, 'previous_skill_inventories', inventories)
    assert skills.skill_state(home, skill) == 'upgrade available'
    run()
    output = capsys.readouterr().out
    assert re.search(r'Upgraded skill cultivate:' + name +
                     r' \(fixture-older-release -> [^)]+\)', output)
    assert output.count('Upgraded skill ') == 1
    assert skills.skill_state(home, skill) == 'installed'
    backups = list((home / '.mimir/plugin-skill-backups').glob(skill.dirname + '-*'))
    assert len(backups) == 1
    assert _file_hashes(backups[0]) == old_tree
    other = 'worklink-tool-pins' if name == 'chainlink-orchestrator' else 'chainlink-orchestrator'
    assert not (home / 'skills' / ('cultivate-' + other)).exists()
    assert not (home / 'skills/cultivate-tracker-poller').exists()
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    assert len(list((home / '.mimir/plugin-skill-backups').iterdir())) == 1


@pytest.mark.parametrize('name', ['chainlink-orchestrator', 'worklink-tool-pins'])
def test_provision_refuses_modified_default_before_any_skill_change(provisioned_skills, capsys, name):
    from mimir.plugins import skills

    home, manifest, _, run = provisioned_skills
    skill = next(s for s in skills.selected_skills() if s.label == 'cultivate:' + name)
    skills.install_skill(home, skill)
    path = home / 'skills' / skill.dirname / 'SKILL.md'
    path.write_text(path.read_text() + '\noperator edit\n')
    with pytest.raises(RuntimeError, match=r'modified Cultivate skill cultivate:' + name +
                       r'.*mimir skills install cultivate:' + name + r' --restore'):
        run()
    assert 'CULTIVATE_SKILL_MODIFIED:' + name in capsys.readouterr().out
    assert skills.skill_state(home, skill) == 'modified'
    assert 'operator edit' in path.read_text()
    assert not (home / 'skills/cultivate-github-poller').exists()
    assert not (home / '.mimir/plugin-skill-backups').exists()

    data = json.loads(manifest.read_text())
    data['force'] = True
    manifest.write_text(json.dumps(data))
    run()
    assert 'Upgraded skill cultivate:' + name + ' (modified -> ' in capsys.readouterr().out
    assert skills.skill_state(home, skill) == 'installed'
    backups = list((home / '.mimir/plugin-skill-backups').glob(skill.dirname + '-*'))
    assert len(backups) == 1
    assert 'operator edit' in (backups[0] / 'SKILL.md').read_text()


@pytest.mark.parametrize('name', ['chainlink-orchestrator', 'worklink-tool-pins'])
def test_provision_leaves_current_default_skill_untouched(provisioned_skills, capsys, name):
    from mimir.plugins import skills

    home, _, _, run = provisioned_skills
    skill = next(s for s in skills.selected_skills() if s.label == 'cultivate:' + name)
    skills.install_skill(home, skill)
    path = home / 'skills' / skill.dirname / 'SKILL.md'
    before = path.stat().st_mtime_ns
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'  # optional skills were missing
    assert path.stat().st_mtime_ns == before
    assert skills.skill_state(home, skill) == 'installed'
    assert not (home / '.mimir/plugin-skill-backups').exists()
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    assert path.stat().st_mtime_ns == before


def test_provision_only_reconciles_cultivate_defaults(provisioned_skills, monkeypatch, capsys):
    from mimir.plugins import skills

    home, _, _, run = provisioned_skills
    foreign = SimpleNamespace(candidate=SimpleNamespace(name='other'), name='unrelated',
                              label='other:unrelated', dirname='other-unrelated', default=True)
    selected = skills.selected_skills
    state = skills.skill_state
    monkeypatch.setattr(skills, 'selected_skills', lambda: [*selected(), foreign])
    monkeypatch.setattr(skills, 'skill_state', lambda home, skill: (
        'modified' if skill is foreign else state(home, skill)))
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
    assert not (home / '.mimir/plugin-skill-backups').exists()


@pytest.mark.parametrize('metadata_failure', [False, True])
def test_provision_resolves_release_metadata_before_mutation(
        provisioned_skills, monkeypatch, capsys, metadata_failure):
    from mimir.plugins import skills
    import mimir.skill_install as skill_install

    home, _, defaults, run = provisioned_skills
    # Leave the first skill missing: metadata failure on the last skill must
    # prevent even that earlier installation, not merely an earlier restore.
    for name, skill in defaults.items():
        if name != 'github-poller':
            skills.install_skill(home, skill)
    review = home / 'skills/cultivate-review/SKILL.md'
    review.write_text('historical recorded review\n')
    old_tree = skill_install._file_hashes(review.parent)
    recorded = skills.previous_skill_inventories

    def inventories(skill):
        return ({'fixture-review': old_tree, **recorded(skill)}
                if skill.name == 'review' else recorded(skill))

    monkeypatch.setattr(skills, 'previous_skill_inventories', inventories)
    assert skills.skill_state(home, defaults['review']) == 'upgrade available'
    installs = []
    real_install = skills.install_skill

    def install(home, skill, **kwargs):
        installs.append(skill.name)
        return real_install(home, skill, **kwargs)

    monkeypatch.setattr(skills, 'install_skill', install)

    def display_hashes(path):
        if metadata_failure:
            raise OSError('display metadata unavailable')
        return {'different-walker-exclusion': 'not-the-recorded-inventory'}

    monkeypatch.setattr(skill_install, '_file_hashes', display_hashes)
    if metadata_failure:
        with pytest.raises(OSError, match='display metadata unavailable'):
            run()
        assert installs == []
        assert not (home / 'skills/cultivate-github-poller').exists()
        assert review.read_text() == 'historical recorded review\n'
        assert not (home / '.mimir/plugin-skill-backups').exists()
    else:
        run()
        assert installs == ['github-poller', 'review']
        assert 'Upgraded skill cultivate:review (recorded release -> ' in capsys.readouterr().out
        assert skills.skill_state(home, defaults['review']) == 'installed'
        backups = list((home / '.mimir/plugin-skill-backups').iterdir())
        assert len(backups) == 1
        assert (backups[0] / 'SKILL.md').read_text() == 'historical recorded review\n'


def test_provision_refuses_modified_skill_until_forced(provisioned_skills, capsys):
    from mimir.plugins import skills

    home, manifest, defaults, run = provisioned_skills
    for skill in defaults.values():
        skills.install_skill(home, skill)
    review = home / 'skills/cultivate-review/SKILL.md'
    review.write_text(review.read_text() + '\noperator edit\n')
    poller = home / 'skills/cultivate-github-poller/scripts/poller.py'
    poller.write_text('unrecorded poller\n')
    with pytest.raises(RuntimeError, match=r'modified Cultivate skill cultivate:github-poller.*mimir skills install cultivate:github-poller --restore'):
        run()
    assert poller.read_text() == 'unrecorded poller\n'
    assert 'operator edit' in review.read_text()
    assert not (home / '.mimir/plugin-skill-backups').exists()
    assert skills.skill_state(home, defaults['review']) == 'modified'

    data = json.loads(manifest.read_text())
    data['force'] = True
    manifest.write_text(json.dumps(data))
    run()
    output = capsys.readouterr().out
    assert 'Upgraded skill cultivate:github-poller (modified -> ' in output
    assert 'Upgraded skill cultivate:review (modified -> ' in output
    assert skills.skill_state(home, defaults['github-poller']) == 'installed'
    assert skills.skill_state(home, defaults['review']) == 'installed'
    backups = list((home / '.mimir/plugin-skill-backups').iterdir())
    assert len(backups) == 2
    assert next(b for b in backups if b.name.startswith('cultivate-github-poller-')).joinpath('scripts/poller.py').read_text() == 'unrecorded poller\n'
    assert 'operator edit' in next(b for b in backups if b.name.startswith('cultivate-review-')).joinpath('SKILL.md').read_text()


def test_provision_keeps_current_skill_and_installs_missing(provisioned_skills, capsys):
    from mimir.plugins import skills

    home, _, defaults, run = provisioned_skills
    for name, skill in defaults.items():
        if name != 'review':
            skills.install_skill(home, skill)
    poller = home / 'skills/cultivate-github-poller/scripts/poller.py'
    before = poller.stat().st_mtime_ns
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
    assert poller.stat().st_mtime_ns == before
    assert skills.skill_state(home, defaults['review']) == 'installed'
    assert not (home / '.mimir/plugin-skill-backups').exists()
    run()
    assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'


@pytest.mark.parametrize('review_tests', ['targeted', 'full', 'none'])
@pytest.mark.parametrize('toolchain', ['rust', 'python'])
def test_provision_clones_before_declaring_and_preserves_identity(tmp_path, monkeypatch, capsys, caplog, review_tests, toolchain):
    _provision_env(monkeypatch, tmp_path)
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    state = home / "state"
    state.mkdir(parents=True)
    existing = {"people": [{"canonical": "another", "aliases": ["email:another@example.com"]}]}
    (state / "identities.yaml").write_text(yaml.safe_dump(existing))
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"slug": "org/repo", "branch": "main", "toolchain": toolchain, "owner": "owner",
                                      "display": "Owner", "email": "owner@example.com",
                                      "test": "npm run verify", "review_tests": review_tests, "auto_review": "requested-only", "rotate": False,
                                      "worklink_gate": "ci", "quick_gate_command": "npm run smoke",
                                      "saga_model_spec": "openai:gpt-5.4-nano", "embedding": "local", "reembed": False}))
    script = _provision_script(installer._PROVISION, manifest, home)
    import mimir.plugins.skills as skills

    monkeypatch.setattr(skills, "resolve_skill", lambda name, core_names: SimpleNamespace(dirname=name.split(":")[1]))
    monkeypatch.setattr(skills, "skill_state", lambda home, skill: (
        'installed' if (home / 'skills' / skill.dirname).exists() else 'not installed'))

    def install_skill(home, skill, *, restore=False):
        assert not restore
        dest = home / "skills" / skill.dirname
        dest.mkdir(parents=True)
        return dest, None

    monkeypatch.setattr(skills, "install_skill", install_skill)
    calls = []
    base_identity = {}

    def git(argv, **kwargs):
        calls.append(argv)
        if argv[0] == 'chainlink':
            if argv[1:] == ['init', '-q']:
                (home / '.chainlink').mkdir()
            else:
                assert argv[1:] == ['agent', 'init', 'cultivate-worklink']
                (home / '.chainlink/agent.json').write_text('{"id":"cultivate-worklink"}')
            return subprocess.CompletedProcess(argv, 0)
        if "clone" in argv:
            (Path(argv[-1]) / ".git").mkdir(parents=True)
        if argv[:3] == ['git', '-C', str(tmp_path / 'worklink/base/repo')] and 'config' in argv:
            if argv[-2:] in (['--get', 'user.name'], ['--get', 'user.email']):
                key = argv[-1]
                return subprocess.CompletedProcess(argv, 0 if key in base_identity else 1,
                                                   stdout=base_identity.get(key, '') + '\n')
            if argv[-2] in ('user.name', 'user.email'):
                base_identity[argv[-2]] = argv[-1]
        if 'symbolic-ref' in argv:
            return subprocess.CompletedProcess(argv, 0, stdout='main\n')
        if 'status' in argv:
            return subprocess.CompletedProcess(argv, 0, stdout='')
        return subprocess.CompletedProcess(argv, 0, stdout="https://github.com/org/repo.git\n")

    monkeypatch.setattr(subprocess, "run", git)
    monkeypatch.setattr(installer, "_provision_saga", lambda *a, **kw: False)
    caplog.set_level(logging.DEBUG)
    for _ in range(2):
        exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
    stdout, stderr = capsys.readouterr()
    assert "SETUP_CHANGED=1" in stdout
    assert "SETUP_CHANGED=0" in stdout
    key = (home / "owner-web-key").read_text().strip()
    assert key not in stdout + stderr + caplog.text
    assert (home / "owner-web-key").stat().st_mode & 0o777 == 0o600
    inventory = yaml.safe_load((home / "repositories.yaml").read_text())
    assert inventory["repositories"][0]["root"] == str(repo)
    assert inventory["repositories"][0]["worklink_base"] == str(tmp_path / 'worklink/base/repo')
    assert inventory["repositories"][0]["origin"] == "https://github.com/org/repo.git"
    assert inventory["repositories"][0]["review_tests"] == review_tests
    assert inventory["repositories"][0]["auto_review"] == 'requested-only'
    assert inventory["repositories"][0]["worklink_gate"] == 'ci'
    assert inventory["repositories"][0]["quick_gate_command"] == 'npm run smoke'
    assert len(inventory["repositories"]) == 1
    if toolchain == 'rust':
        [suite] = inventory['repositories'][0]['test_suites']
        assert suite['name'] == 'focused' and not suite.get('default', False)
        assert suite['selector_suffixes'] == ['.rs']
        assert suite['legs'] == [{
            'name': 'nextest', 'command': 'cargo nextest run --locked',
            'env': installer.toolchain_test_env('rust'),
        }]
    else:
        assert 'test_suites' not in inventory['repositories'][0]
    assert base_identity == {'user.name': 'trellisbot-squashmerge', 'user.email': 'trellisbot@example.com'}
    assert {r["root"] for r in inventory["allowed_roots"]} == {"/workspace/pr-leases", "/workspace/worklink"}
    people = yaml.safe_load((state / "identities.yaml").read_text())["people"]
    assert {p["canonical"] for p in people} == {"another", "owner"}
    assert {"user", "admin"}.issubset(people[1]["access"]["roles"])
    assert 'https://github.com/org/repo.git' == inventory['repositories'][0]['origin']
    assert sum("clone" in argv for argv in calls) == 2
    assert [argv for argv in calls if argv[0] == 'chainlink'] == [
        ['chainlink', 'init', '-q'], ['chainlink', 'agent', 'init', 'cultivate-worklink']]
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig
    worklink = WorklinkConfig.load(home / 'worklink.yaml')
    assert worklink.repository == inventory['repositories'][0]['slug']
    assert worklink.defaults.base_branch == inventory['repositories'][0]['base_branch']
    assert worklink.defaults.test_command == inventory['repositories'][0]['test_command']
    assert worklink.defaults.allow_autonomous_local_subprocess
    assert worklink.backend_settings['opencode']['test_env'] == installer.toolchain_test_env(toolchain)
    assert (home / '.chainlink/agent.json').read_text() == '{"id":"cultivate-worklink"}'
    assert any(argv[-1] == str(tmp_path / 'worklink/base/repo') for argv in calls if 'clone' in argv)
    assert not any("setup-git" in argv for argv in calls)
    clone = next(argv for argv in calls if "clone" in argv and argv[-1] == str(repo))
    assert clone[-1] == str(tmp_path / "repo")
    assert "password=$GITHUB_TOKEN" in " ".join(clone)
    pushes = [argv for argv in calls if "push" in argv]
    assert len(pushes) == 2
    assert all(argv[:4] == ["git", "-C", str(repo), "push"] and
               argv[4:6] == ["--dry-run", "origin"] and
               argv[6].startswith("HEAD:refs/heads/cultivate-setup-probe-") for argv in pushes)
    assert pushes[0][6] != pushes[1][6]
    assert all("secret" not in " ".join(argv) for argv in pushes)
    prior_inventory = (home / "repositories.yaml").read_bytes()
    prior_worklink = (home / 'worklink.yaml').read_bytes()
    prior_key = (home / "owner-web-key").read_bytes()
    legacy = yaml.safe_load(prior_inventory)
    del legacy['repositories'][0]['worklink_base']
    (home / 'repositories.yaml').write_text(yaml.safe_dump(legacy, sort_keys=False))
    exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
    assert yaml.safe_load((home / 'repositories.yaml').read_text()) == inventory
    assert (home / 'worklink.yaml').read_bytes() == prior_worklink
    if toolchain == 'rust':
        legacy = yaml.safe_load(prior_inventory)
        del legacy['repositories'][0]['test_suites']
        (home / 'repositories.yaml').write_text(yaml.safe_dump(legacy, sort_keys=False))
        capsys.readouterr()
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
        assert yaml.safe_load((home / 'repositories.yaml').read_text()) == inventory
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    # Upgrade deployed entries with only test_command (no configured suites),
    # including older entries that also predate worklink_base. Exercise the real
    # provisioning writer and its changed/idempotent output, not a copied merge.
    for missing in [('auto_review',), ('review_tests',), ('worklink_base', 'review_tests'),
                    ('worklink_gate', 'quick_gate_command'),
                    ('worklink_base', 'review_tests', 'worklink_gate', 'quick_gate_command')]:
        legacy = yaml.safe_load(prior_inventory)
        for field in missing:
            del legacy['repositories'][0][field]
        (home / 'repositories.yaml').write_text(yaml.safe_dump(legacy, sort_keys=False))
        capsys.readouterr()
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
        assert yaml.safe_load((home / 'repositories.yaml').read_text()) == inventory
        assert (home / 'worklink.yaml').read_bytes() == prior_worklink
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    # Explicit operator policy conflicts remain refusals, even if a legacy
    # declaration is also missing the Worklink base. No inventory is written.
    for missing_base in [False, True]:
        conflict = yaml.safe_load(prior_inventory)
        conflict['repositories'][0]['review_tests'] = 'none' if review_tests != 'none' else 'full'
        if missing_base:
            del conflict['repositories'][0]['worklink_base']
        (home / 'repositories.yaml').write_text(yaml.safe_dump(conflict, sort_keys=False))
        before = (home / 'repositories.yaml').read_bytes()
        with pytest.raises(RuntimeError, match='existing repository declaration differs'):
            exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert (home / 'repositories.yaml').read_bytes() == before
        assert (home / 'worklink.yaml').read_bytes() == prior_worklink
    explicit = yaml.safe_load(prior_inventory)
    explicit['repositories'][0]['worklink_base'] = str(tmp_path / 'operator-base')
    (home / 'repositories.yaml').write_text(yaml.safe_dump(explicit, sort_keys=False))
    with pytest.raises(RuntimeError, match='existing repository declaration differs'):
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
    assert yaml.safe_load((home / 'repositories.yaml').read_text()) == explicit
    for field, value in [('auto_review', 'all'), ('worklink_gate', 'local'), ('quick_gate_command', 'npm run different')]:
        conflict = yaml.safe_load(prior_inventory)
        conflict['repositories'][0][field] = value
        (home / 'repositories.yaml').write_text(yaml.safe_dump(conflict, sort_keys=False))
        before = (home / 'repositories.yaml').read_bytes()
        with pytest.raises(RuntimeError, match='existing repository declaration differs; reconcile manually'):
            exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert (home / 'repositories.yaml').read_bytes() == before
        forced = json.loads(manifest.read_text())
        forced['force'] = True
        manifest.write_text(json.dumps(forced))
        exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
        assert yaml.safe_load((home / 'repositories.yaml').read_text()) == inventory
        forced.pop('force')
        manifest.write_text(json.dumps(forced))
    # Force may override setup-owned fields, never operator-only policy. Run
    # the real writer with a conflicting gate, then prove ordinary reruns and
    # legacy back-fill also retain the suites and unrelated repository entry.
    operator_inventory = yaml.safe_load(prior_inventory)
    suites = [{'name': 'python', 'command': 'uv run pytest', 'selector_prefixes': ['src/']}]
    operator_inventory['repositories'][0]['test_suites'] = suites
    unrelated = {'slug': 'org/other', 'root': '/workspace/other', 'mode': 'ro'}
    operator_inventory['repositories'].append(unrelated)
    conflict = yaml.safe_load(yaml.safe_dump(operator_inventory))
    conflict['repositories'][0]['worklink_gate'] = 'local'
    (home / 'repositories.yaml').write_text(yaml.safe_dump(conflict, sort_keys=False))
    forced = json.loads(manifest.read_text())
    forced['force'] = True
    manifest.write_text(json.dumps(forced))
    capsys.readouterr()
    exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
    assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
    assert yaml.safe_load((home / 'repositories.yaml').read_text()) == operator_inventory
    forced.pop('force')
    manifest.write_text(json.dumps(forced))
    exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
    assert capsys.readouterr().out == 'SETUP_CHANGED=0\n'
    legacy = yaml.safe_load((home / 'repositories.yaml').read_text())
    del legacy['repositories'][0]['quick_gate_command']
    (home / 'repositories.yaml').write_text(yaml.safe_dump(legacy, sort_keys=False))
    exec(compile(script, 'provision.py', 'exec'), {'__name__': '__main__'})
    assert capsys.readouterr().out == 'SETUP_CHANGED=1\n'
    assert yaml.safe_load((home / 'repositories.yaml').read_text()) == operator_inventory
    (home / 'repositories.yaml').write_bytes(prior_inventory)
    (repo / ".git").rmdir()
    with pytest.raises(subprocess.CalledProcessError):
        def fail_clone(argv, **kwargs):
            if "clone" in argv:
                raise subprocess.CalledProcessError(1, argv)
            return git(argv, **kwargs)
        monkeypatch.setattr(subprocess, "run", fail_clone)
        exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
    assert (home / "repositories.yaml").read_bytes() == prior_inventory
    assert (home / 'worklink.yaml').read_bytes() == prior_worklink
    assert (home / "owner-web-key").read_bytes() == prior_key
    (repo / ".git").mkdir()

    def wrong_origin(argv, **kwargs):
        if "remote.origin.url" in argv:
            return subprocess.CompletedProcess(argv, 0, stdout="https://github.com/another/repo.git\n")
        return git(argv, **kwargs)

    monkeypatch.setattr(subprocess, "run", wrong_origin)
    with pytest.raises(RuntimeError, match="origin disagrees"):
        exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
    assert (home / "repositories.yaml").read_bytes() == prior_inventory
    monkeypatch.setattr(subprocess, "run", git)
    identities = yaml.safe_load((state / "identities.yaml").read_text())
    owner_entry = next(person for person in identities["people"] if person["canonical"] == "owner")
    owner_entry["aliases"] = [alias for alias in owner_entry["aliases"] if not alias.startswith("webkey:")]
    (state / "identities.yaml").write_text(yaml.safe_dump(identities))
    with pytest.raises(RuntimeError, match="no longer matches"):
        exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
    assert (home / "owner-web-key").read_bytes() == prior_key
    owner_entry["access"]["roles"] = ["user"]
    (state / "identities.yaml").write_text(yaml.safe_dump(identities))
    with pytest.raises(RuntimeError, match=r"admin\+user"):
        exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})


@pytest.mark.parametrize('toolchain', ['rust', 'python', 'node'])
@pytest.mark.parametrize('host', ['opencode', 'claude_code'])
@pytest.mark.parametrize('sccache', [False, True])
def test_worklink_base_and_config_reconcile_with_real_git(tmp_path, monkeypatch, toolchain, host, sccache):
    from functools import partial
    # Effective Git config includes command-scope environment overrides, which
    # outrank the local identity this test provisions. Own all Git inputs for
    # these fixture repositories rather than inheriting the operator's publisher.
    for name in list(os.environ):
        if name.startswith("GIT_"):
            monkeypatch.delenv(name)
    global_config = tmp_path / "gitconfig"
    global_config.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_TERMINAL_PROMPT", "0")
    monkeypatch.setenv("GH_USER_NAME", "trellisbot-squashmerge")
    monkeypatch.setenv("GH_USER_EMAIL", "trellisbot@example.com")
    monkeypatch.setattr(installer, '_provision_worklink', partial(
        installer._provision_worklink, toolchain=toolchain, sccache=sccache, sccache_cache_size='30G',
        model_spec="claude-code:sonnet" if host == "claude_code" else None))
    original_run = subprocess.run
    origin = tmp_path / 'remote.git'
    seed = tmp_path / 'seed'
    original_run(['git', 'init', '--bare', str(origin)], check=True, capture_output=True)
    original_run(['git', 'init', '-b', 'integration', str(seed)], check=True, capture_output=True)
    (seed / 'README').write_text('seed\n')
    original_run(['git', '-C', str(seed), 'add', 'README'], check=True, capture_output=True)
    original_run(['git', '-C', str(seed), '-c', 'user.name=Test', '-c', 'user.email=test@example.com',
                  'commit', '-m', 'seed'], check=True, capture_output=True)
    original_run(['git', '-C', str(seed), 'push', str(origin), 'HEAD:refs/heads/integration'],
                 check=True, capture_output=True)
    home = tmp_path / 'home'
    home.mkdir()
    base = tmp_path / 'worklink/base/repo'
    checkout = tmp_path / 'repo'
    entry = {'slug': 'org/repo', 'origin': str(origin), 'base_branch': 'integration',
             'test_command': 'npm test' if host == 'claude_code' else './tools/verify'}

    def run(argv, **kw):
        if argv[0] == 'chainlink':
            assert kw['cwd'] == home
            if argv == ['chainlink', 'init', '-q']:
                (home / '.chainlink').mkdir()
            else:
                assert argv == ['chainlink', 'agent', 'init', 'cultivate-worklink']
                assert (home / '.chainlink').is_dir()
                (home / '.chainlink/agent.json').write_text('{"id": "cultivate-worklink"}')
            return subprocess.CompletedProcess(argv, 0)
        return original_run(argv, **kw)

    monkeypatch.setattr(subprocess, 'run', run)
    auth = ['git', '-c', 'credential.helper=', '-c', 'credential.https://github.com.helper=!f() { :; }; f']
    assert installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    assert original_run(['git', '-C', str(base), 'config', '--local', '--get', 'user.name'],
                        capture_output=True, text=True, check=True).stdout.strip() == 'trellisbot-squashmerge'
    assert original_run(['git', '-C', str(base), 'config', '--local', '--get', 'user.email'],
                        capture_output=True, text=True, check=True).stdout.strip() == 'trellisbot@example.com'
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig, BackendRegistry
    config = WorklinkConfig.load(home / 'worklink.yaml')
    BackendRegistry(config)
    assert config.repository == entry['slug']
    assert config.defaults.base_branch == entry['base_branch']
    assert config.defaults.test_command == entry['test_command']
    assert config.defaults.backend == host
    expected_env = installer.toolchain_test_env(toolchain, sccache=sccache, sccache_cache_size='30G')
    if host == 'opencode':
        assert config.backend_settings['opencode']['test_env'] == expected_env
    else:
        from mimir_cultivate.worklink.claude_factory_host import DEFAULT_ENTRYPOINT
        assert config.backend_settings == {
            'claude_code': {'model': 'sonnet', 'bash_allowlist': [
                                'git *', 'npm *',
                                *(['cargo nextest run *', 'cargo test *'] if toolchain == 'rust' else [])],
                            'pass_env': ['CLAUDE_CODE_OAUTH_TOKEN', *expected_env]},
            'feature_factory': {'host': 'claude_code', 'model': 'sonnet', 'entrypoint': DEFAULT_ENTRYPOINT},
        }
    assert config.defaults.timeout_s == 5400
    assert config.defaults.allow_autonomous_local_subprocess
    assert original_run(['git', '-C', str(base), 'status', '--porcelain'], capture_output=True,
                        text=True, check=True).stdout == ''
    assert original_run(['git', '-C', str(base), 'symbolic-ref', '--short', 'HEAD'],
                        capture_output=True, text=True, check=True).stdout.strip() == 'integration'
    assert base != checkout and not base.is_relative_to(checkout)
    from mimir_cultivate.worklink.checkout import create_isolated_checkout
    monkeypatch.setenv('MIMIR_SOURCE_DIR', str(checkout))
    monkeypatch.setenv('WORKLINK_CHECKOUT_ROOT', str(tmp_path / '.worklink'))
    monkeypatch.setattr('mimir_cultivate.worklink.checkout._cultivate_selected', lambda: False)
    events = []
    attempt = create_isolated_checkout(base, issue_id=2016, attempt=1, base='integration',
        event_logger=lambda name, **payload: events.append((name, payload)))
    assert attempt.repo == base and attempt.branch == 'issue/2016-a1'
    assert attempt.path != checkout and attempt.path != base
    assert original_run(['git', '-C', str(attempt.path), 'config', '--local', '--get', 'user.name'],
                        capture_output=True, text=True, check=True).stdout.strip() == 'trellisbot-squashmerge'
    assert original_run(['git', '-C', str(attempt.path), 'config', '--local', '--get', 'user.email'],
                        capture_output=True, text=True, check=True).stdout.strip() == 'trellisbot@example.com'
    [identity] = [p for n, p in events if n == 'worklink_checkout_identity_configured']
    assert (identity['user_name'], identity['user_email'], identity['inherited']) == (
        'trellisbot-squashmerge', 'trellisbot@example.com', True)
    origin_tip = original_run(['git', '-C', str(base), 'rev-parse', 'origin/integration'],
                              capture_output=True, text=True, check=True).stdout.strip()
    assert attempt.local_base == origin_tip
    before = ((home / '.chainlink/agent.json').read_bytes(), (home / 'worklink.yaml').read_bytes(),
               (base / '.git/config').read_bytes())
    assert not installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    assert before == ((home / '.chainlink/agent.json').read_bytes(), (home / 'worklink.yaml').read_bytes(),
                      (base / '.git/config').read_bytes())
    monkeypatch.delenv('GH_USER_NAME')
    with pytest.raises(RuntimeError, match='identity unconfigured: GH_USER_NAME'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    monkeypatch.setenv('GH_USER_NAME', 'trellisbot-squashmerge')
    (base / 'untracked').write_text('dirty')
    with pytest.raises(RuntimeError, match='dirty.*clean'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    (base / 'untracked').unlink()
    original_run(['git', '-C', str(base), 'remote', 'set-url', 'origin', str(seed)], check=True)
    with pytest.raises(RuntimeError, match='origin disagrees'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    original_run(['git', '-C', str(base), 'remote', 'set-url', 'origin', str(origin)], check=True)
    config_path = home / 'worklink.yaml'
    config_path.write_text(config_path.read_text() + '# operator note\n')
    with pytest.raises(RuntimeError, match='--force'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    assert '# operator note' in config_path.read_text()
    assert installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth, force=True)
    with pytest.raises(RuntimeError, match='overlaps'):
        installer._provision_worklink(home, entry, base=checkout, checkout=checkout, git_auth=auth)
    alias = tmp_path / 'alias'
    alias.symlink_to(base, target_is_directory=True)
    with pytest.raises(RuntimeError, match='symlink'):
        installer._provision_worklink(home, entry, base=alias, checkout=checkout, git_auth=auth)
    original_run(['git', '-C', str(base), 'checkout', '-b', 'wrong-branch'], check=True, capture_output=True)
    with pytest.raises(RuntimeError, match='not on integration'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    original_run(['git', '-C', str(base), 'checkout', 'integration'], check=True, capture_output=True)
    config_path.unlink()
    config_path.symlink_to(home / '.chainlink/agent.json')
    with pytest.raises(RuntimeError, match='regular file'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth, force=True)
    config_path.unlink()
    installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)
    agent = home / '.chainlink/agent.json'
    agent.unlink()
    agent.symlink_to(config_path)
    with pytest.raises(RuntimeError, match='regular file'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=auth)


@pytest.fixture
def worklink_script_config(tmp_path, monkeypatch):
    """Exercise real config rendering/validation without Docker or live CLIs."""
    home = tmp_path / 'home'
    (home / '.chainlink').mkdir(parents=True)
    (home / '.chainlink/agent.json').write_text('{}')
    base = tmp_path / 'base'
    subprocess.run(['git', 'init', '-b', 'main', str(base)], check=True, capture_output=True)
    subprocess.run(['git', '-C', str(base), 'remote', 'add', 'origin', 'origin'],
                   check=True, capture_output=True)
    monkeypatch.setenv('GH_USER_NAME', 'Test')
    monkeypatch.setenv('GH_USER_EMAIL', 'test@example.com')

    def provision(command='./tools/verify', **options):
        entry = {'slug': 'org/repo', 'origin': 'origin', 'base_branch': 'main',
                 'test_command': command}
        return installer._provision_worklink(
            home, entry, base=base, checkout=tmp_path / 'checkout',
            git_auth=['git', '-c', 'credential.helper=fixture'], **options)

    return home, provision


@pytest.mark.parametrize("reconcile,model_spec", [
    ("recorded", None),
    ("digestless", None),
    ("force", None),
    ("recorded", "claude-code:sonnet"),
])
def test_playwright_setup_persists_cache_only_with_provisioned_volume(
    tmp_path, monkeypatch, worklink_script_config, reconcile, model_spec,
):
    from mimir_cultivate.worklink import browser_environment

    name, path = "PLAYWRIGHT_BROWSERS_PATH", "/var/cache/mimir-playwright"
    home, provision = worklink_script_config
    config_path = home / "worklink.yaml"
    cache = tmp_path / "playwright"
    monkeypatch.setattr(browser_environment, "Path", lambda value: cache if value == path else Path(value))
    monkeypatch.setattr(browser_environment, "get_identities",
                        lambda: SimpleNamespace(worklink_uid=os.getuid()))
    overlay = yaml.safe_load(installer._PROVISION_COMPOSE)
    assert overlay["services"]["agent"]["environment"] == {name: path}
    monkeypatch.setenv(name, path)
    options = {"command": "npm test", "toolchain": "node", "model_spec": model_spec}

    def test_env():
        config = yaml.safe_load(config_path.read_text())
        return config["backends"].get("opencode", {}).get("test_env", {})

    assert provision(**options)
    assert test_env() == {}
    cache.mkdir(mode=0o700)
    monkeypatch.setenv(name, "/unrelated-cache")
    assert not provision(**options)
    assert test_env() == {}
    monkeypatch.setenv(name, path)
    if reconcile == "digestless":
        (home / ".mimir/worklink-setup.sha256").unlink()
    if reconcile == "force":
        config_path.write_text("# operator edit\n" + config_path.read_text())
    assert provision(force=reconcile == "force", **options)
    assert test_env() == {name: path}
    assert not provision(**options)


@pytest.mark.parametrize('has_digest', [False, True])
def test_worklink_job_setup_transports_without_broadening_payload_policy(worklink_script_config, has_digest):
    from mimir_cultivate.worklink.backends.base import SessionRequest
    from mimir_cultivate.worklink.daemon_sessions import session_permissions

    home, provision = worklink_script_config
    assert provision()
    path = home / 'worklink.yaml'
    expected = path.read_bytes()
    assert b'# Installed OpenCode session permission: worklink-job *\n' in expected
    config = yaml.safe_load(expected)
    policy = config['backends']['opencode']['bash_allowlist']
    assert 'worklink-job *' not in policy
    request = SessionRequest('leaf', {'providerID': 'unit', 'id': 'unit'}, 'build', tuple(policy))
    assert {'action': 'shell', 'resource': 'worklink-job *', 'effect': 'allow'} in session_permissions(
        request, jobs_enabled=True)
    # The rc9 header-less rendering remains a recognized generated deployment.
    previous = yaml.safe_dump(config, sort_keys=False).encode()
    path.write_bytes(previous)
    digest = home / '.mimir/worklink-setup.sha256'
    if has_digest:
        digest.write_text(hashlib.sha256(previous).hexdigest() + '\n')
    else:
        digest.unlink()
    assert provision()
    assert path.read_bytes() == expected
    assert not provision()


@pytest.mark.parametrize('command, expected', [
    ('./tools/verify', ['git *', './tools/verify', './tools/verify *']),
    ('./verify.sh', ['git *', './verify.sh', './verify.sh *']),
    ('./.tools/verify-v2.0', ['git *', './.tools/verify-v2.0', './.tools/verify-v2.0 *']),
    ('./tools/verify+é', ['git *', './tools/verify+é', './tools/verify+é *']),
    *[(command, ['git *', command]) for command in (
        './tools/verify --lane ratchet', 'sh scripts/x.sh', 'make test',
        'tools/verify', '/tools/verify', './../verify', './tools/../verify',
        './tools/verify; curl example.com', './tools/verify && curl example.com',
        './tools/verify$(id)', './tools/verify`id`', './tools/ver*', './tools/ver?',
        './tools/ver[ify]', './tools/verify>out', './tools/verify\t--lane',
        '"./tools/verify"', './tools/verify\\ name', './tools/verify/')],
    ('uv run pytest -q', ['git *', 'uv *']),
    ('cargo test', ['git *', 'cargo *']),
    ('npm test', ['git *', 'npm *']),
])
def test_worklink_script_allowlist(command, expected, worklink_script_config):
    home, provision = worklink_script_config
    assert provision(command)
    config = yaml.safe_load((home / 'worklink.yaml').read_text())
    assert config['backends']['opencode']['bash_allowlist'] == expected
    before = (home / 'worklink.yaml').read_bytes()
    assert not provision(command)
    assert (home / 'worklink.yaml').read_bytes() == before


@pytest.mark.parametrize('separator', [';', '&&', '||', '|'])
def test_worklink_script_allowlist_refuses_parsed_compound(separator, worklink_script_config):
    from mimir_cultivate.worklink.backends.registry import _opencode_pattern_matches

    home, provision = worklink_script_config
    provision()
    patterns = yaml.safe_load((home / 'worklink.yaml').read_text())['backends']['opencode']['bash_allowlist']
    # OpenCode checks every scanner-extracted subcommand, not just the first:
    # https://opencode.ai/docs/permissions#scanner . The registry helper models
    # glob matching of ONE parsed command, not shell parsing. Tokenize these
    # simple compounds to assert that the second command still needs permission.
    command = f'./tools/verify --lane ratchet {separator} curl example.com'
    lexer = shlex.shlex(command, posix=True, punctuation_chars=';&|')
    lexer.whitespace_split = True
    tokens = list(lexer)
    boundary = tokens.index(separator)
    parsed = [' '.join(tokens[:boundary]), ' '.join(tokens[boundary + 1:])]
    assert parsed == ['./tools/verify --lane ratchet', 'curl example.com']
    allowed = [any(_opencode_pattern_matches(pattern, part) for pattern in patterns) for part in parsed]
    assert allowed == [True, False]
    assert not all(allowed)
    assert not any(_opencode_pattern_matches(pattern, './tools/verify-other --lane ratchet')
                   for pattern in patterns)


@pytest.mark.parametrize('has_digest', [False, True])
@pytest.mark.parametrize('tracker', [None, {'close_on_merge': False, 'adapters': {'linear': {}}}])
def test_worklink_script_allowlist_upgrades_exact_deployment(worklink_script_config, has_digest, tracker):
    home, provision = worklink_script_config
    provision(tracker=tracker)
    path = home / 'worklink.yaml'
    expected = path.read_bytes()
    legacy = yaml.safe_load(expected)
    legacy['backends']['opencode']['bash_allowlist'] = ['git *', './tools/verify']
    old = yaml.safe_dump(legacy, sort_keys=False).encode()
    assert old != expected
    path.write_bytes(old)
    digest = home / '.mimir/worklink-setup.sha256'
    if has_digest:
        digest.write_text(hashlib.sha256(old).hexdigest() + '\n')
    else:
        digest.unlink()
    assert provision(tracker=tracker, previous_tracker=tracker)
    assert path.read_bytes() == expected
    assert digest.read_text().strip() == hashlib.sha256(expected).hexdigest()
    assert not provision(tracker=tracker, previous_tracker=tracker)


@pytest.mark.parametrize('has_digest', [False, True])
@pytest.mark.parametrize('edit', ['comment', 'setting', 'allowlist'])
def test_worklink_script_allowlist_preserves_operator_edits(worklink_script_config, has_digest, edit):
    home, provision = worklink_script_config
    provision()
    path = home / 'worklink.yaml'
    legacy = yaml.safe_load(path.read_bytes())
    legacy['backends']['opencode']['bash_allowlist'] = ['git *', './tools/verify']
    old = yaml.safe_dump(legacy, sort_keys=False).encode()
    if edit == 'comment':
        edited = old + b'# operator note\n'
    elif edit == 'setting':
        edited = old.replace(b'max_concurrent: 2', b'max_concurrent: 7')
    else:
        edited = old.replace(b'- git *', b'- curl *')
    assert edited != old
    path.write_bytes(edited)
    digest = home / '.mimir/worklink-setup.sha256'
    if has_digest:
        digest.write_text(hashlib.sha256(old).hexdigest() + '\n')
    else:
        digest.unlink()
    with pytest.raises(RuntimeError, match='--force'):
        provision()
    assert path.read_bytes() == edited
    assert provision(force=True)
    assert yaml.safe_load(path.read_bytes())['backends']['opencode']['bash_allowlist'] == [
        'git *', './tools/verify', './tools/verify *']


def test_worklink_script_allowlist_stale_digest_is_not_bypassed(worklink_script_config):
    home, provision = worklink_script_config
    provision()
    path = home / 'worklink.yaml'
    current = path.read_bytes()
    legacy = yaml.safe_load(current)
    legacy['backends']['opencode']['bash_allowlist'] = ['git *', './tools/verify']
    path.write_text(yaml.safe_dump(legacy, sort_keys=False))
    # The file looks exactly generated, but disagrees with the recorded digest.
    with pytest.raises(RuntimeError, match='--force'):
        provision()
    assert path.read_bytes() != current


def test_worklink_script_allowlist_legacy_rendering_is_script_only(worklink_script_config):
    home, provision = worklink_script_config
    provision('sh scripts/x.sh')
    path = home / 'worklink.yaml'
    config = yaml.safe_load(path.read_bytes())
    config['backends']['opencode']['bash_allowlist'] = ['git *']
    edited = yaml.safe_dump(config, sort_keys=False).encode()
    path.write_bytes(edited)
    (home / '.mimir/worklink-setup.sha256').unlink()
    with pytest.raises(RuntimeError, match='--force'):
        provision('sh scripts/x.sh')
    assert path.read_bytes() == edited


@pytest.mark.parametrize('toolchain', ['rust', 'python', 'node', None])
@pytest.mark.parametrize('host', ['opencode', 'claude_code'])
def test_worklink_toolchain_allowlist_render(worklink_script_config, toolchain, host):
    from mimir_cultivate.worklink.backends.registry import _opencode_pattern_matches

    home, provision = worklink_script_config
    command = 'npm test' if host == 'claude_code' else './tools/verify'
    options = {'toolchain': toolchain,
               'model_spec': 'claude-code:sonnet' if host == 'claude_code' else None}
    assert provision(command, **options)
    path = home / 'worklink.yaml'
    patterns = yaml.safe_load(path.read_bytes())['backends'][host]['bash_allowlist']
    expected = ['git *', 'npm *'] if host == 'claude_code' else [
        'git *', './tools/verify', './tools/verify *']
    if toolchain == 'rust':
        expected += ['cargo nextest run *', 'cargo test *']
    assert patterns == expected
    for focused in ('cargo nextest run my_module', 'cargo test my_module'):
        assert any(_opencode_pattern_matches(pattern, focused) for pattern in patterns) == (toolchain == 'rust')
    for denied in ('cargo build', 'cargo nextest list', 'cargo testing my_module',
                   'cargo nextest runner my_module', 'sh -c cargo test my_module'):
        assert not any(_opencode_pattern_matches(pattern, denied) for pattern in patterns)
    if host == 'claude_code':
        from mimir_cultivate.claude_code import bash_rules
        rules = bash_rules(command, patterns)
        assert ('Bash(cargo nextest run:*)' in rules) == (toolchain == 'rust')
        assert ('Bash(cargo test:*)' in rules) == (toolchain == 'rust')
    before = path.read_bytes()
    assert not provision(command, **options)
    assert path.read_bytes() == before


@pytest.mark.parametrize('host, command, old_patterns', [
    ('opencode', './tools/verify', ['git *', './tools/verify', './tools/verify *']),
    ('opencode', './tools/verify', ['git *', './tools/verify']),
    ('opencode', 'cargo test', ['git *', 'cargo *']),
    ('claude_code', 'npm test', ['git *', 'npm *']),
])
@pytest.mark.parametrize('has_digest', [False, True])
@pytest.mark.parametrize('tracker', [None, {'close_on_merge': False, 'adapters': {'linear': {}}}])
def test_worklink_rust_allowlist_upgrades_rc8(
        worklink_script_config, capsys, host, command, old_patterns, has_digest, tracker):
    home, provision = worklink_script_config
    options = {'toolchain': 'rust',
               'model_spec': 'claude-code:sonnet' if host == 'claude_code' else None,
               'tracker': tracker, 'previous_tracker': tracker}
    provision(command, **options)
    path = home / 'worklink.yaml'
    expected = path.read_bytes()
    legacy = yaml.safe_load(expected)
    legacy['backends'][host]['bash_allowlist'] = old_patterns
    old = yaml.safe_dump(legacy, sort_keys=False).encode()
    assert old != expected
    path.write_bytes(old)
    digest = home / '.mimir/worklink-setup.sha256'
    if has_digest:
        digest.write_text(hashlib.sha256(old).hexdigest() + '\n')
    else:
        digest.unlink()
    assert provision(command, **options)
    assert installer._WORKLINK_EDITED not in capsys.readouterr().out
    assert path.read_bytes() == expected
    assert digest.read_text().strip() == hashlib.sha256(expected).hexdigest()
    assert not provision(command, **options)


@pytest.mark.parametrize('host', ['opencode', 'claude_code'])
@pytest.mark.parametrize('has_digest', [False, True])
@pytest.mark.parametrize('edit', ['comment', 'setting', 'allowlist'])
def test_worklink_rust_allowlist_preserves_rc8_operator_edits(
        worklink_script_config, capsys, host, has_digest, edit):
    home, provision = worklink_script_config
    command = 'npm test' if host == 'claude_code' else './tools/verify'
    options = {'toolchain': 'rust',
               'model_spec': 'claude-code:sonnet' if host == 'claude_code' else None}
    provision(command, **options)
    path = home / 'worklink.yaml'
    legacy = yaml.safe_load(path.read_bytes())
    legacy['backends'][host]['bash_allowlist'] = (
        ['git *', 'npm *'] if host == 'claude_code' else [
            'git *', './tools/verify', './tools/verify *'])
    old = yaml.safe_dump(legacy, sort_keys=False).encode()
    if edit == 'comment':
        edited = old + b'# operator note\n'
    elif edit == 'setting':
        edited = old.replace(b'max_concurrent: 2', b'max_concurrent: 7')
    else:
        edited = old.replace(b'- git *', b'- curl *')
    assert edited != old
    path.write_bytes(edited)
    digest = home / '.mimir/worklink-setup.sha256'
    if has_digest:
        digest.write_text(hashlib.sha256(old).hexdigest() + '\n')
    else:
        digest.unlink()
    with pytest.raises(RuntimeError, match='--force'):
        provision(command, **options)
    assert installer._WORKLINK_EDITED in capsys.readouterr().out
    assert path.read_bytes() == edited


def test_worklink_rust_allowlist_refuses_unwritten_legacy_combination(worklink_script_config):
    home, provision = worklink_script_config
    provision(toolchain='rust')
    path = home / 'worklink.yaml'
    config = yaml.safe_load(path.read_bytes())
    # No setup version wrote the Rust additions without the older #204 rule.
    config['backends']['opencode']['bash_allowlist'].remove('./tools/verify *')
    edited = yaml.safe_dump(config, sort_keys=False).encode()
    path.write_bytes(edited)
    (home / '.mimir/worklink-setup.sha256').unlink()
    with pytest.raises(RuntimeError, match='--force'):
        provision(toolchain='rust')
    assert path.read_bytes() == edited


@pytest.mark.parametrize('store_state', ['fresh', 'existing', 'init_failure', 'init_missing_cli', 'init_no_store',
                                         'symlink', 'dangling_symlink', 'file', 'init_symlink'])
def test_worklink_store_init_precedes_agent_and_refuses_bad_store(tmp_path, monkeypatch, store_state):
    home = tmp_path / 'home'
    home.mkdir()
    store = home / '.chainlink'
    if store_state == 'existing':
        store.mkdir()
    elif store_state in {'symlink', 'init_symlink'}:
        (tmp_path / 'target').mkdir()
        if store_state == 'symlink':
            store.symlink_to(tmp_path / 'target', target_is_directory=True)
    elif store_state == 'dangling_symlink':
        store.symlink_to(tmp_path / 'absent', target_is_directory=True)
    elif store_state == 'file':
        store.write_text('not a store')
    calls = []
    identity = {}

    def run(argv, **kw):
        if argv[0] == 'chainlink':
            calls.append((argv, kw['cwd']))
            if argv == ['chainlink', 'init', '-q']:
                if store_state == 'init_missing_cli':
                    raise FileNotFoundError('chainlink')
                if store_state == 'init_symlink':
                    store.symlink_to(tmp_path / 'target', target_is_directory=True)
                elif store_state != 'init_no_store':
                    store.mkdir()
                return subprocess.CompletedProcess(argv, 1 if store_state == 'init_failure' else 0)
            assert argv == ['chainlink', 'agent', 'init', 'cultivate-worklink']
            (store / 'agent.json').write_text('{"id":"cultivate-worklink"}')
            return subprocess.CompletedProcess(argv, 0)
        if 'clone' in argv:
            (Path(argv[-1]) / '.git').mkdir(parents=True)
        if argv[-2:] in (['--get', 'user.name'], ['--get', 'user.email']):
            key = argv[-1]
            return subprocess.CompletedProcess(argv, 0 if key in identity else 1,
                                               stdout=identity.get(key, '') + '\n')
        if len(argv) > 5 and argv[-2] in ('user.name', 'user.email'):
            identity[argv[-2]] = argv[-1]
        stdout = ('main' if 'symbolic-ref' in argv else '' if 'status' in argv else 'origin') + '\n'
        return subprocess.CompletedProcess(argv, 0, stdout=stdout)

    monkeypatch.setattr(subprocess, 'run', run)
    entry = {'slug': 'org/repo', 'origin': 'origin', 'base_branch': 'main', 'test_command': 'npm test'}
    kwargs = {'base': tmp_path / 'base', 'checkout': tmp_path / 'checkout',
              'git_auth': ['git', '-c', 'credential.helper=fixture']}
    if store_state in {'symlink', 'dangling_symlink', 'file', 'init_symlink', 'init_failure', 'init_missing_cli', 'init_no_store'}:
        message = ('must be a real directory' if store_state in {'symlink', 'dangling_symlink', 'file'} else
                   'could not run' if store_state == 'init_missing_cli' else 'Chainlink init failed')
        with pytest.raises(RuntimeError, match=message) as caught:
            installer._provision_worklink(home, entry, **kwargs)
        assert str(home) in str(caught.value)
        assert calls == ([(['chainlink', 'init', '-q'], home)] if store_state.startswith('init_') else [])
    else:
        assert installer._provision_worklink(home, entry, **kwargs)
        assert calls == ([(['chainlink', 'init', '-q'], home)] if store_state == 'fresh' else []) + [
            (['chainlink', 'agent', 'init', 'cultivate-worklink'], home)]
        before = (store / 'agent.json').read_bytes()
        assert not installer._provision_worklink(home, entry, **kwargs)
        assert (store / 'agent.json').read_bytes() == before
        assert len(calls) == (2 if store_state == 'fresh' else 1)


@pytest.mark.real_coding_cli("chainlink")
def test_worklink_provisions_fresh_home_with_real_chainlink(tmp_path, monkeypatch, real_coding_cli):
    chainlink_dir = tmp_path / 'bin'
    chainlink_dir.mkdir()
    (chainlink_dir / 'chainlink').symlink_to(real_coding_cli)
    monkeypatch.setenv('PATH', str(chainlink_dir) + os.pathsep + os.environ['PATH'])
    origin = tmp_path / 'origin.git'
    seed = tmp_path / 'seed'
    subprocess.run(['git', 'init', '--bare', str(origin)], check=True, capture_output=True)
    subprocess.run(['git', 'init', '-b', 'main', str(seed)], check=True, capture_output=True)
    (seed / 'README').write_text('seed\n')
    subprocess.run(['git', '-C', str(seed), 'add', 'README'], check=True, capture_output=True)
    subprocess.run(['git', '-C', str(seed), '-c', 'user.name=Test', '-c', 'user.email=test@example.com',
                    'commit', '-m', 'seed'], check=True, capture_output=True)
    subprocess.run(['git', '-C', str(seed), 'push', str(origin), 'HEAD:refs/heads/main'],
                   check=True, capture_output=True)
    home = tmp_path / 'home'
    home.mkdir()
    assert installer._provision_worklink(home, {
        'slug': 'org/repo', 'origin': str(origin), 'base_branch': 'main', 'test_command': 'npm test',
    }, base=tmp_path / 'base', checkout=tmp_path / 'checkout',
        git_auth=['git', '-c', 'credential.helper='])
    agent = json.loads((home / '.chainlink/agent.json').read_text())
    assert agent.get('agent_id') == 'cultivate-worklink', agent


@pytest.mark.parametrize('relation', ['equal', 'nested', 'contains', 'lease'])
def test_worklink_overlap_refused_before_side_effects(tmp_path, monkeypatch, relation):
    checkout = tmp_path / 'checkout'
    base = {'equal': checkout, 'nested': checkout / 'base',
            'contains': tmp_path, 'lease': Path('/workspace/pr-leases/base')}[relation]
    home = tmp_path / 'home'
    home.mkdir()
    before = tuple(tmp_path.iterdir())

    def unexpected(*args, **kwargs):
        pytest.fail('overlapping base reached subprocess execution')

    monkeypatch.setattr(subprocess, 'run', unexpected)
    entry = {'origin': 'https://github.com/org/repo.git', 'base_branch': 'main'}
    with pytest.raises(RuntimeError, match='overlaps the live checkout or lease root'):
        installer._provision_worklink(home, entry, base=base, checkout=checkout, git_auth=[])
    assert tuple(tmp_path.iterdir()) == before
    assert not list(home.iterdir())


def test_dedicated_base_selection_requires_declared_persistent_root(tmp_path, monkeypatch):
    from mimir.plugins.manager import load_plugins
    from mimir_cultivate.repository import RepositoryInventory, dedicated_worklink_base
    from mimir_cultivate.worklink.merge_closure import resolve_completion_repository, ClosureReadError

    home = tmp_path / 'home'
    home.mkdir()
    checkout = tmp_path / 'repo'
    # Deliberately not the conventional worklink/base/<name> path: trust
    # follows the explicit field, not a directory-naming convention.
    base = tmp_path / 'worklink/declared-base'
    conventional = tmp_path / 'worklink/base/repo'
    monkeypatch.delenv('MIMIR_WORKLINK_REPO', raising=False)
    (home / 'worklink.yaml').write_text('repository: org/repo\n')
    inventory = home / 'repositories.yaml'
    entry = {'slug': 'org/repo', 'root': str(checkout), 'mode': 'rw',
             'origin': 'https://github.com/org/repo.git', 'base_branch': 'main',
             'worklink_base': str(base)}
    inventory.write_text(yaml.safe_dump({'repositories': [entry],
        'allowed_roots': [{'root': str(tmp_path / 'worklink'), 'mode': 'rw'}]}))
    declaration = RepositoryInventory.load(inventory)
    assert dedicated_worklink_base(declaration, declaration.repository('org/repo')) == base
    selection = load_plugins(enable='cultivate').policy.policy_consumer_hooks.repository_selection
    monkeypatch.setenv('WORKLINK_REPO', str(base))
    selection(home, declaration)
    base.mkdir(parents=True)

    def git(argv):
        assert argv[:3] == ['git', '-C', str(base)]
        return subprocess.CompletedProcess(argv, 0, stdout=(
            str(base) if argv[-1] == '--show-toplevel' else 'https://github.com/org/repo.git') + '\n')

    assert resolve_completion_repository(home, runner=git).root == base.resolve()
    monkeypatch.setenv('MIMIR_WORKLINK_REPO', str(checkout))
    with pytest.raises(ClosureReadError, match='declared root'):
        resolve_completion_repository(home, runner=git)
    monkeypatch.delenv('MIMIR_WORKLINK_REPO')
    monkeypatch.setenv('WORKLINK_REPO', str(checkout))
    selection(home, declaration)
    monkeypatch.setenv('WORKLINK_REPO', str(tmp_path / 'other'))
    with pytest.raises(RuntimeError, match='disagrees'):
        selection(home, declaration)
    monkeypatch.setenv('WORKLINK_REPO', str(conventional))
    with pytest.raises(RuntimeError, match='disagrees'):
        selection(home, declaration)
    for roots in ([], [{'root': str(tmp_path / 'worklink'), 'mode': 'ro'}],
                  [{'root': str(tmp_path / 'elsewhere'), 'mode': 'rw'}]):
        inventory.write_text(yaml.safe_dump({'repositories': [entry], 'allowed_roots': roots}))
        refused = RepositoryInventory.load(inventory)
        monkeypatch.setenv('WORKLINK_REPO', str(base))
        assert dedicated_worklink_base(refused, refused.repository('org/repo')) is None
        with pytest.raises(RuntimeError, match='disagrees'):
            selection(home, refused)
        with pytest.raises(ClosureReadError, match='declared root'):
            resolve_completion_repository(home, runner=git)
    # No field preserves legacy selection, even if the conventional rw root exists.
    entry.pop('worklink_base')
    inventory.write_text(yaml.safe_dump({'repositories': [entry], 'allowed_roots': [
        {'root': str(tmp_path / 'worklink'), 'mode': 'rw'}]}))
    legacy = RepositoryInventory.load(inventory)
    assert legacy.repository('org/repo').worklink_base is None
    assert dedicated_worklink_base(legacy, legacy.repository('org/repo')) is None
    for target in (base, conventional):
        monkeypatch.setenv('WORKLINK_REPO', str(target))
        with pytest.raises(RuntimeError, match='disagrees'):
            selection(home, legacy)
    monkeypatch.setenv('WORKLINK_REPO', str(checkout))
    selection(home, legacy)


@pytest.mark.parametrize('value', [None, 123, '', 'relative/base', '/base/../other', '~/base'])
def test_worklink_base_field_requires_absolute_path(tmp_path, value):
    from mimir_cultivate.repository import RepositoryInventory
    inventory = tmp_path / 'repositories.yaml'
    inventory.write_text(yaml.safe_dump({'repositories': [{
        'slug': 'org/repo', 'root': str(tmp_path / 'repo'), 'mode': 'rw',
        'origin': 'https://github.com/org/repo.git', 'base_branch': 'main',
        'worklink_base': value,
    }]}))
    with pytest.raises(ValueError, match='worklink_base'):
        RepositoryInventory.load(inventory)


@pytest.mark.parametrize("spec,embedding,llm,provider,dim,key", [
    ("openai:gpt-5.4-nano", "local", "openai_compat", "local", 1024, None),
    ("anthropic:claude-haiku-5-5", "openai:text-embedding-3-small", "anthropic", "openai", 1536, "OPENAI_API_KEY"),
    ("openai:gpt-5.4-nano", "voyage:voyage-4-lite", "openai_compat", "voyage", 1024, "VOYAGE_API_KEY"),
    ("codex-plus:gpt-5.6-luna", "local", "codex_plus", "local", 1024, None),
])
def test_saga_provisioning(tmp_path, spec, embedding, llm, provider, dim, key):
    fetched = []
    assert installer._provision_saga(tmp_path, spec, embedding, prefetch=lambda: fetched.append(True))
    text = (tmp_path / "saga.toml").read_text()
    parsed = tomllib.loads(text)
    assert parsed["llm"]["provider"] == llm
    assert parsed["llm"].get("api_key_env") == (None if spec.startswith("codex-plus:") else spec.split(":")[0].upper() + "_API_KEY")
    assert parsed["llm"]["sampling"] == "default"
    if parsed["llm"]["model"] == installer.DEFAULT_SAGA_MODELS[spec.split(":")[0]]:
        assert parsed["llm"]["reasoning_effort"] == "low"
    else:
        assert "reasoning_effort" not in parsed["llm"]
    assert parsed["embedding"]["provider"] == provider
    if embedding == "local":
        assert parsed["embedding"]["model"] == "voyageai/voyage-4-nano"
    assert parsed["embedding"]["dimensions"] == dim
    assert parsed["embedding"].get("api_key_env") == key
    assert parsed["embedding"].get("send_input_type") == (True if provider == "voyage" else None)
    assert fetched == ([True] if embedding == "local" else [])
    before = (tmp_path / "saga.toml").read_bytes()
    assert not installer._provision_saga(tmp_path, spec, embedding, prefetch=lambda: None)
    assert (tmp_path / "saga.toml").read_bytes() == before
    (tmp_path / "saga.toml").write_text(text.replace(parsed["llm"]["model"], "operator-model"))
    with pytest.raises(RuntimeError, match=r"\[llm\] conflicts"):
        installer._provision_saga(tmp_path, spec, embedding, prefetch=lambda: None)
    assert "operator-model" in (tmp_path / "saga.toml").read_text()


def test_local_prefetch_and_agent_share_persistent_cache(tmp_path, monkeypatch):
    """Execute the provision preamble and its Saga step with real prefetch, without a model download."""
    from mimir.scaffold_docker import render_compose_yml
    from mimir.saga.embeddings import LocalProvider, REMOTE_CODE_REVISIONS

    compose = installer.render_compose(
        render_compose_yml(service_name="agent", web_port=8123, mode="pypi"),
        "image:sha", "python", "repo",
    )
    agent = yaml.safe_load(compose)["services"]["agent"]
    assert "cache:/home/mimir/.cache" in agent["volumes"]
    assert "FASTEMBED_CACHE_PATH" not in agent["environment"]

    container_home = tmp_path / "home-mimir"
    (container_home / "agent").mkdir(parents=True)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"saga_model_spec": "openai:gpt-5.4-nano",
                                    "embedding": "local", "reembed": False}))
    prefetches = []
    resolutions = []

    class LocalEntryNotFoundError(Exception):
        pass

    def snapshot_download(model_name, *, revision, local_files_only):
        cache = Path(os.environ["XDG_CACHE_HOME"]) / "huggingface"
        snapshot = cache / "hub" / ("models--" + model_name.replace("/", "--")) / "snapshots" / revision
        resolutions.append((model_name, revision, local_files_only, cache))
        if not snapshot.is_dir():
            raise LocalEntryNotFoundError("cold cache")
        return str(snapshot)

    def load(model_name, **kwargs):
        cache = Path(os.environ["XDG_CACHE_HOME"]) / "huggingface"
        if model_name == installer.LOCAL_MODEL:
            snapshot = cache / "hub" / ("models--" + model_name.replace("/", "--")) / "snapshots" / kwargs["revision"]
            snapshot.mkdir(parents=True, exist_ok=True)
        else:
            assert Path(model_name).is_dir()
        prefetches.append((model_name, kwargs, cache))
        return object()

    monkeypatch.setitem(sys.modules, "huggingface_hub", SimpleNamespace(snapshot_download=snapshot_download))
    monkeypatch.setitem(sys.modules, "huggingface_hub.errors", SimpleNamespace(LocalEntryNotFoundError=LocalEntryNotFoundError))
    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(SentenceTransformer=load))
    monkeypatch.delenv("FASTEMBED_CACHE_PATH", raising=False)
    monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
    # Only the prefetch portion of the actual provision program is needed.
    saga = installer._PROVISION[installer._PROVISION.index("saga = home / 'saga.toml'"):]
    script = ((installer._PROVISION.split("repo = Path('/workspace')", 1)[0]
               + saga[:saga.index("for skill, state in skills:")])
              .replace("/opt/cultivate-manifest.json", str(manifest))
              .replace("/home/mimir", str(container_home)))
    exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})

    cache = container_home / ".cache" / "huggingface"
    assert cache.is_dir()
    expected = (installer.LOCAL_MODEL,
                {"device": "cpu", "trust_remote_code": True,
                 "revision": REMOTE_CODE_REVISIONS[installer.LOCAL_MODEL]},
                cache)
    assert prefetches == [expected]
    # Match the agent's generated environment as well as the provision preamble.
    monkeypatch.setenv("XDG_CACHE_HOME", agent["environment"]["XDG_CACHE_HOME"].replace(
        "/home/mimir", str(container_home)))
    runtime = LocalProvider(model_name=installer.LOCAL_MODEL, dimensions=1024)
    runtime._load_model()
    revision = REMOTE_CODE_REVISIONS[installer.LOCAL_MODEL]
    snapshot = cache / "hub" / "models--voyageai--voyage-4-nano" / "snapshots" / revision
    assert prefetches == [expected, (str(snapshot), {"device": "cpu", "trust_remote_code": True}, cache)]
    assert resolutions == [(installer.LOCAL_MODEL, revision, True, cache)] * 2


def test_existing_vectors_require_explicit_reembed(tmp_path):
    installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    with pytest.raises(RuntimeError, match="--reembed"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "voyage:voyage-4-lite")
    (tmp_path / ".mimir").mkdir()
    (tmp_path / ".mimir/saga.db").touch()
    with pytest.raises(RuntimeError, match="--reembed"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "voyage:voyage-4-lite")
    assert tomllib.loads((tmp_path / "saga.toml").read_text())["embedding"]["provider"] == "local"
    updated = []
    assert installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "voyage:voyage-4-lite",
                                    reembed=True, repair=lambda path, **kw: updated.append((path, kw)) or {},
                                    prefetch=lambda: None)
    assert updated[0][1]["force"] is True
    assert tomllib.loads((tmp_path / "saga.toml").read_text())["embedding"]["provider"] == "voyage"


def test_operator_embedding_edit_is_never_replaced_even_with_reembed(tmp_path):
    installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    path = tmp_path / "saga.toml"
    path.write_text(path.read_text().replace("dimensions = 1024", "dimensions = 768"))
    original = path.read_bytes()
    with pytest.raises(RuntimeError, match="conflicts"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "voyage:voyage-4-lite",
                                reembed=True)
    assert path.read_bytes() == original


def test_subscription_upgrade_reconciles_only_previous_managed_saga_llm(tmp_path):
    old = 'openai:gpt-6-luna:low'
    new = 'codex-plus:gpt-5.6-luna:low'
    installer._provision_saga(tmp_path, old, 'local', prefetch=lambda: None)
    assert installer._provision_saga(tmp_path, new, 'local', previous_spec=old, prefetch=lambda: None)
    llm = tomllib.loads((tmp_path / 'saga.toml').read_text())['llm']
    assert llm == installer._saga_settings(new, 'local')['llm']
    assert 'api_key_env' not in llm and llm['provider'] == 'codex_plus'
    assert not installer._provision_saga(tmp_path, new, 'local', previous_spec=new, prefetch=lambda: None)
    path = tmp_path / 'saga.toml'
    path.write_text(path.read_text().replace('gpt-5.6-luna', 'operator-model'))
    with pytest.raises(RuntimeError, match='conflicts'):
        installer._provision_saga(tmp_path, old, 'local', previous_spec=new, prefetch=lambda: None)


def test_existing_database_without_embedding_config_requires_reembed(tmp_path):
    (tmp_path / ".mimir").mkdir()
    (tmp_path / ".mimir/saga.db").touch()
    with pytest.raises(RuntimeError, match="--reembed"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    assert not (tmp_path / "saga.toml").exists()


def test_incomplete_reembed_prevents_provisioning_success(tmp_path):
    installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    (tmp_path / ".mimir").mkdir()
    (tmp_path / ".mimir/saga.db").touch()
    with pytest.raises(RuntimeError, match="Saga re-embed incomplete"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "voyage:voyage-4-lite",
                                reembed=True, repair=lambda *a, **kw: {"sessions_unrepaired": 1})


def test_core_scaffold_is_only_unmarked_config_replaced(tmp_path):
    from mimir.commands.setup import _default_saga_toml
    path = tmp_path / "saga.toml"
    scaffold = _default_saga_toml(tmp_path)
    path.write_text(scaffold + "\n# operator note\n")
    with pytest.raises(RuntimeError, match="conflicts"):
        installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    assert path.read_text() == scaffold + "\n# operator note\n"
    path.write_text(scaffold)
    assert installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local", prefetch=lambda: None)
    result = tomllib.loads(path.read_text())
    assert result["llm"]["provider"] == "openai_compat"
    assert result["embedding"]["provider"] == "local"


def test_provision_prefetches_pinned_nano_before_publishing_config(tmp_path, monkeypatch):
    from mimir.saga import embeddings

    calls = []

    def load(provider):
        assert not (tmp_path / "saga.toml").exists()
        calls.append((provider.model_id, provider.dimensions()))

    monkeypatch.setattr(embeddings.LocalProvider, "_load_model", load)
    installer._provision_saga(tmp_path, "openai:gpt-5.4-nano", "local")
    assert calls == [("voyageai/voyage-4-nano", 1024)]


def test_image_installers_select_locked_cpu_torch_for_local_extra():
    root = Path(__file__).resolve().parents[3]
    lock = tomllib.loads((root / "uv.lock").read_text())
    cpu = next(p for p in lock["package"] if p["name"] == "torch" and p["version"].endswith("+cpu"))
    assert cpu["source"]["registry"] == "https://download.pytorch.org/whl/cpu"
    assert not any(p["name"].startswith("nvidia-") for p in lock["package"])
    for path in ("Dockerfile", "plugins/cultivate/mimir_cultivate/docker/controller.sh"):
        text = (root / path).read_text()
        assert "*,local-embeddings,*" in text
        assert "torch==" + cpu["version"] in text
        assert "--extra-index-url https://download.pytorch.org/whl/cpu" in text


def test_prompts_recommend_fast_model_and_reuse_embedding_key(monkeypatch, capsys):
    args = argparse.Namespace(model_spec="openai:flagship", saga_model_spec=None, embedding=None)
    monkeypatch.setattr(installer.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _: "")
    assert installer._field(args, "saga_model_spec", "Frequent short calls: faster, cheaper; agent openai:flagship is an alternative",
                             default="openai:" + installer.DEFAULT_SAGA_MODELS["openai"] + ":low") == "openai:gpt-6-luna:low"
    assert "faster, cheaper" in capsys.readouterr().out


def test_default_saga_anthropic_model():
    assert installer.DEFAULT_SAGA_MODELS["openai"] == "gpt-6-luna"
    assert installer.DEFAULT_SAGA_MODELS["anthropic"] == "claude-haiku-5-5"


@pytest.mark.parametrize("provider,model", list(installer.DEFAULT_SAGA_MODELS.items()))
def test_recommended_saga_spec_writes_effort_and_sampling(tmp_path, provider, model):
    for spec in (f"{provider}:{model}", f"{provider}:{model}:low"):
        home = tmp_path / ("suffix" if spec.endswith(":low") else "bare")
        home.mkdir()
        installer._provision_saga(home, spec, "local", prefetch=lambda: None)
        llm = tomllib.loads((home / "saga.toml").read_text())["llm"]
        assert llm["model"] == model
        assert llm["reasoning_effort"] == "low"
        assert llm["sampling"] == "default"


@pytest.mark.parametrize("spec,effort", [
    ("openai:other", None), ("openai:other:high", "high"),
    ("anthropic:other", None), ("anthropic:other:xhigh", "xhigh"),
])
def test_saga_spec_optional_effort(spec, effort):
    assert installer.validate("saga_model_spec", spec) == spec
    llm = installer._saga_settings(spec, "local")["llm"]
    assert llm.get("reasoning_effort") == effort
    assert llm["sampling"] == "default"


@pytest.mark.parametrize("spec", ["anthropic:claude-opus-5-5", "openai:non-default-reasoning-model"])
def test_non_default_saga_model_without_effort_uses_default_sampling(tmp_path, spec):
    assert installer._provision_saga(tmp_path, spec, "local", prefetch=lambda: None)
    llm = tomllib.loads((tmp_path / "saga.toml").read_text())["llm"]
    assert llm["model"] == spec.split(":")[1]
    assert llm["sampling"] == "default"
    assert "reasoning_effort" not in llm


@pytest.mark.parametrize("spec", ["openai:gpt-6-luna:none", "anthropic:claude-haiku-5-5:minimal", "openai:m:", "openai:m:low:high"])
def test_invalid_saga_effort_rejected_before_provision(spec, monkeypatch):
    with pytest.raises(installer.SetupError, match="saga model spec"):
        installer.validate("saga_model_spec", spec)


def test_invalid_saga_effort_stops_setup_before_build(tmp_path, monkeypatch):
    monkeypatch.setattr(installer, "_license_gate", lambda args: None)
    monkeypatch.setattr(installer, "validate_token", lambda *a, **kw: None)
    monkeypatch.setenv("MIMIR_CULTIVATE_GITHUB_TOKEN", "test-only")
    monkeypatch.setenv("MIMIR_CULTIVATE_MODEL_KEY", "test-only")
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    deploy = tmp_path / "deploy"
    args = parser.parse_args([
        "cultivate", "setup", "--repo", "org/repo", "--bot-login", "bot",
        "--bot-email", "bot@example.com", "--owner", "owner", "--display-name", "Owner",
        "--owner-email", "owner@example.com", "--model-spec", "openai:agent",
        "--saga-model-spec", "openai:gpt-6-luna:none", "--deploy", str(deploy),
    ])
    with pytest.raises(installer.SetupError, match="not valid for provider 'openai'"):
        installer.setup(args, request=lambda *a: pytest.fail("requested remote before spec validation"),
                        run=lambda *a, **kw: pytest.fail("built before spec validation"))
    assert not deploy.exists()


def test_embedding_key_distinction():
    assert installer.EMBEDDING_MODELS["openai"][3] == "OPENAI_API_KEY"
    assert installer.EMBEDDING_MODELS["voyage"][3] != "OPENAI_API_KEY"


@pytest.mark.parametrize(("push_ok", "probe_stderr", "expected_marker"), [
    pytest.param(True, b"", None, id="success"),
    pytest.param(False, b"The requested URL returned error: 403", installer._PUSH_PROBE_FAILED, id="403"),
    pytest.param(False, b"The requested URL returned error: 401", installer._PUSH_PROBE_FAILED, id="401"),
    pytest.param(False, b"Authentication failed", installer._PUSH_PROBE_FAILED, id="authentication"),
    pytest.param(False, b"Permission to org/repo.git denied to bot.", installer._PUSH_PROBE_FAILED, id="permission"),
    pytest.param(False, b"could not read Username for 'https://github.com'", installer._PUSH_PROBE_FAILED, id="username"),
    pytest.param(False, b"Could not resolve host: github.com", installer._PUSH_PROBE_UNREACHABLE, id="dns"),
    pytest.param(False, b"Recv failure: Connection reset by peer", installer._PUSH_PROBE_UNREACHABLE, id="reset"),
    pytest.param(False, b"Could not resolve proxy: proxy.example", installer._PUSH_PROBE_UNREACHABLE, id="proxy"),
    pytest.param(False, b"The requested URL returned error: 503", installer._PUSH_PROBE_UNREACHABLE, id="github-503"),
    pytest.param(False, b"unknown failure \\xff", installer._PUSH_PROBE_UNREACHABLE, id="unknown"),
])
@pytest.mark.parametrize("existing_checkout", [False, True], ids=["fresh", "rerun"])
def test_push_probe_controls_agent_start(tmp_path, monkeypatch, capsys, push_ok, probe_stderr, expected_marker, existing_checkout):
    """Exercise setup's run boundary and the actual provision program, offline."""
    from mimir.saga.embeddings import LocalProvider

    monkeypatch.setattr(LocalProvider, "_load_model", lambda self: None)
    _provision_env(monkeypatch, tmp_path)
    monkeypatch.setattr(installer, "_installed_license", lambda: (b"license", "1.0"))
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    deploy = tmp_path / "deploy"
    monkeypatch.setenv("MIMIR_CULTIVATE_GITHUB_TOKEN", "fixture-token")
    monkeypatch.setenv("MIMIR_CULTIVATE_MODEL_KEY", "fixture-model-key")
    args = parser.parse_args([
        "cultivate", "setup", "--accept-license", "--repo", "org/repo", "--bot-login", "bot",
        "--bot-email", "bot@example.com", "--owner", "owner", "--display-name", "Owner",
        "--owner-email", "owner@example.com", "--model-spec", "openai:gpt-test",
        "--saga-model-spec", "openai:gpt-5.4-nano", "--embedding", "local",
        "--deploy", str(deploy), "--port", "8123",
    ])

    def request(url, token):
        assert token == "fixture-token"
        response = snapshot_response(url)
        if response is not None:
            return response
        if url.endswith("/user"):
            return 200, {"login": "bot"}
        if url.endswith("/repos/org/repo"):
            return 200, {"permissions": {"push": True}}  # collaborator role, not PAT write access
        if "/git/ref/" in url:
            return 200, {"object": {"sha": SHA}}
        if "package.json" in url:
            return 200, {"encoding": "base64", "content": base64.b64encode(
                b'{"engines":{"node":"22.16.0"}}').decode()}
        if "/contents/" in url:
            return 404, {}
        if "/git/trees/" in url:
            return 200, {"tree": []}
        return 200, {}

    import mimir.plugins.skills as skills
    monkeypatch.setattr(skills, "resolve_skill", lambda name, core_names: SimpleNamespace(dirname=name.split(":")[1]))
    monkeypatch.setattr(skills, "install_skill", lambda home, skill: ((home / "skills" / skill.dirname).mkdir(parents=True), None))
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    if existing_checkout:
        (repo / ".git").mkdir(parents=True)
    git_calls = []
    docker_calls = []

    def subprocess_run(argv, **kwargs):
        if argv[0] == 'chainlink':
            if argv[1:] == ['init', '-q']:
                (home / '.chainlink').mkdir()
            else:
                assert argv[1:] == ['agent', 'init', 'cultivate-worklink']
                (home / '.chainlink/agent.json').write_text('{"id":"cultivate-worklink"}')
            return subprocess.CompletedProcess(argv, 0)
        if argv[0] == "git":
            git_calls.append(argv)
            if "clone" in argv:
                (Path(argv[-1]) / ".git").mkdir(parents=True)
            if "push" in argv:
                return subprocess.CompletedProcess(argv, 0 if push_ok else 128,
                                                   stdout=b"secret remote output fixture-token",
                                                   stderr=probe_stderr + b" remote secret fixture-token")
            if 'symbolic-ref' in argv:
                return subprocess.CompletedProcess(argv, 0, stdout='main\n')
            if 'status' in argv:
                return subprocess.CompletedProcess(argv, 0, stdout='')
            return subprocess.CompletedProcess(argv, 0, stdout="https://github.com/org/repo.git\n")
        if argv[:2] == ["docker", "exec"]:
            kwargs["stdout"].write(b"owner-key\n")
            return subprocess.CompletedProcess(argv, 0)
        docker_calls.append(argv)
        if argv[-1] == installer._OPENCODE_DAEMON_PROBE:
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps({'ok': True, 'daemon_enabled': True}), stderr='')
        if "compose.provision.yml" in argv:
            home.mkdir(exist_ok=True)
            manifest = deploy / "manifest.json"
            script = _provision_script((deploy / "provision.py").read_text(), manifest, home)
            output = io.StringIO()
            with redirect_stdout(output):
                try:
                    exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
                except SystemExit as exc:
                    assert exc.code == 1
                    assert output.getvalue().splitlines() == [expected_marker]
                    return subprocess.CompletedProcess(argv, exc.code, stdout=output.getvalue(), stderr="remote secret fixture-token")
            return subprocess.CompletedProcess(argv, 0, stdout=output.getvalue(), stderr="")
        if argv[-3:] == ["ps", "-q", "agent"]:
            return subprocess.CompletedProcess(argv, 0, stdout="b" * 64, stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr(installer.subprocess, "run", subprocess_run)
    monkeypatch.setattr(installer, "_run_image_build", subprocess_run)
    verified = []
    if push_ok:
        installer.setup(args, request=request, verify=lambda *a: verified.append(a))
        assert verified and any(argv[-3:] == ["up", "-d", "agent"] for argv in docker_calls)
    else:
        with pytest.raises(installer.SetupError) as caught:
            installer.setup(args, request=request, verify=lambda *a: verified.append(a))
        message = str(caught.value)
        if expected_marker == installer._PUSH_PROBE_FAILED:
            assert message == installer._PUSH_PROBE_HELP
            assert "resource owner = the repository owner" in message
            assert "organization" in message and "Contents: Read and write" in message
            assert "approval" in message
        else:
            assert message == "Push probe could not reach the remote (network or GitHub error); retry setup."
            assert "Token" not in message and "PAT" not in message
        assert probe_stderr.decode("utf-8", errors="replace") not in message
        assert "fixture-token" not in message and "remote secret" not in message
        assert not verified and not any(argv[-3:] == ["up", "-d", "agent"] for argv in docker_calls)
        assert not (home / "repositories.yaml").exists()
    assert len([argv for argv in git_calls if "push" in argv]) == 1
    assert len([argv for argv in git_calls if "clone" in argv]) == (1 if push_ok else 0) + (0 if existing_checkout else 1)
    assert all("fixture-token" not in " ".join(argv) for argv in git_calls + docker_calls)
    captured = capsys.readouterr()
    assert "fixture-token" not in captured.out + captured.err
    assert "secret remote output" not in captured.out + captured.err


def test_digestless_deployment_adds_tracker_after_failed_provision_then_reruns_without_force(tmp_path, monkeypatch):
    """A failed tracker-adding run leaves the saved selection ahead of a tracker-less worklink.yaml."""
    from mimir.saga.embeddings import LocalProvider

    monkeypatch.setattr(LocalProvider, "_load_model", lambda self: None)
    _provision_env(monkeypatch, tmp_path)
    monkeypatch.setattr(installer, "_installed_license", lambda: (b"license", "1.0"))
    monkeypatch.setenv("MIMIR_CULTIVATE_GITHUB_TOKEN", "fixture-token")
    monkeypatch.setenv("MIMIR_CULTIVATE_MODEL_KEY", "fixture-model-key")
    monkeypatch.setenv("MIMIR_CULTIVATE_LINEAR_API_KEY", "lin-secret-value")
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers(dest="command"))
    deploy = tmp_path / "deploy"
    base_argv = [
        "cultivate", "setup", "--accept-license", "--repo", "org/repo", "--bot-login", "bot",
        "--bot-email", "bot@example.com", "--owner", "owner", "--display-name", "Owner",
        "--owner-email", "owner@example.com", "--model-spec", "openai:gpt-test",
        "--saga-model-spec", "openai:gpt-5.4-nano", "--embedding", "local",
        "--deploy", str(deploy), "--port", "8123",
    ]

    def request(url, token):
        response = snapshot_response(url)
        if response is not None:
            return response
        if url.endswith("/user"):
            return 200, {"login": "bot"}
        if url.endswith("/repos/org/repo"):
            return 200, {"permissions": {"push": True}}
        if "/git/ref/" in url:
            return 200, {"object": {"sha": SHA}}
        if "package.json" in url:
            return 200, {"encoding": "base64", "content": base64.b64encode(
                b'{"engines":{"node":"22.16.0"}}').decode()}
        if "/contents/" in url:
            return 404, {}
        if "/git/trees/" in url:
            return 200, {"tree": []}
        return 200, {}

    import mimir.plugins.skills as skills
    monkeypatch.setattr(skills, "resolve_skill", lambda name, core_names: SimpleNamespace(dirname=name.split(":")[1]))
    monkeypatch.setattr(skills, "skill_state", lambda home, skill: "current")
    monkeypatch.setattr(skills, "install_skill", lambda home, skill: ((home / "skills" / skill.dirname).mkdir(parents=True, exist_ok=True), None))
    home = tmp_path / "home"
    repo = tmp_path / "repo"
    push = {"ok": True}

    def subprocess_run(argv, **kwargs):
        if argv[-1] == installer._OPENCODE_DAEMON_PROBE:
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps({'ok': True, 'daemon_enabled': True}), stderr='')
        if argv[0] == 'chainlink':
            if argv[1:] == ['init', '-q']:
                (home / '.chainlink').mkdir()
            else:
                (home / '.chainlink/agent.json').write_text('{"id":"cultivate-worklink"}')
            return subprocess.CompletedProcess(argv, 0)
        if argv[0] == "git":
            if "clone" in argv:
                (Path(argv[-1]) / ".git").mkdir(parents=True)
            if "push" in argv:
                return subprocess.CompletedProcess(argv, 0 if push["ok"] else 128, stdout=b"",
                                                   stderr=b"The requested URL returned error: 403")
            if 'symbolic-ref' in argv:
                return subprocess.CompletedProcess(argv, 0, stdout='main\n')
            if 'status' in argv:
                return subprocess.CompletedProcess(argv, 0, stdout='')
            return subprocess.CompletedProcess(argv, 0, stdout="https://github.com/org/repo.git\n")
        if argv[:2] == ["docker", "exec"]:
            kwargs["stdout"].write(b"owner-key\n")
            return subprocess.CompletedProcess(argv, 0)
        if "compose.provision.yml" in argv:
            home.mkdir(exist_ok=True)
            script = _provision_script((deploy / "provision.py").read_text(), deploy / "manifest.json", home)
            output = io.StringIO()
            with redirect_stdout(output):
                try:
                    exec(compile(script, "provision.py", "exec"), {"__name__": "__main__"})
                except SystemExit as exc:
                    return subprocess.CompletedProcess(argv, exc.code, stdout=output.getvalue(), stderr="")
            return subprocess.CompletedProcess(argv, 0, stdout=output.getvalue(), stderr="")
        if argv[-3:] == ["ps", "-q", "agent"]:
            return subprocess.CompletedProcess(argv, 0, stdout="" if (deploy / "owner-web-key").exists() else "b" * 64, stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr(installer.subprocess, "run", subprocess_run)
    monkeypatch.setattr(installer, "_run_image_build", subprocess_run)

    def setup(*extra):
        installer.setup(parser.parse_args(base_argv + list(extra)), request=request, verify=lambda *a, **kw: None)

    setup()
    path = home / "worklink.yaml"
    plain = path.read_bytes()
    assert b"tracker" not in plain
    (home / ".mimir/worklink-setup.sha256").unlink()
    push["ok"] = False
    with pytest.raises(installer.SetupError) as caught:
        setup("--tracker", "linear")
    assert str(caught.value) == installer._PUSH_PROBE_HELP
    assert path.read_bytes() == plain
    push["ok"] = True
    setup("--tracker", "linear")
    assert b"tracker" in path.read_bytes()
    digest = (home / ".mimir/worklink-setup.sha256").read_text().strip()
    assert digest == hashlib.sha256(path.read_bytes()).hexdigest()


_REAL_SECRET = installer._secret
_TRACKER_SECRETS = {"linear_api_key", "jira_email", "jira_api_token"}
_JIRA_FLAGS = {"jira_site": "example.atlassian.net", "jira_account_id": "5b10ac8d82e05b22cc7d4ef5",
               "jira_projects": ["PROJ"], "jira_trusted_groups": ["engineering"]}


def _tracker_secret_files(tmp_path, monkeypatch, **values):
    """Real tracker secret loading; every other secret stays the fixture's stub."""
    for name, value in values.items():
        path = tmp_path / (name + ".secret")
        path.write_text(value + "\n")
        path.chmod(0o600)
        yield name, str(path)
    monkeypatch.setattr(installer, "_secret", lambda args, name, *a, **kw: (
        _REAL_SECRET(args, name, *a, **kw) if name in _TRACKER_SECRETS else "secret"))


def _use_tracker_secrets(args, tmp_path, monkeypatch, **values):
    for name, path in _tracker_secret_files(tmp_path, monkeypatch, **values):
        setattr(args, name + "_file", path)


def _compose_env(deploy):
    return dict(line.split("=", 1) for line in (deploy / "compose.env").read_text().splitlines() if "=" in line)


def test_setup_help_names_tracker_flags_jira_endpoints_and_linear_identity():
    parser = argparse.ArgumentParser()
    installer.add_argparse(parser.add_subparsers())
    sub = parser._subparsers._group_actions[0].choices["cultivate"]._subparsers._group_actions[0].choices["setup"]
    text = " ".join(sub.format_help().split())
    for required in (
        "--tracker", "github-issues", "--linear-api-key-file", "--jira-email-file", "--jira-api-token-stdin",
        "actor=app", "app:assignable", "delegate", "Browse Projects", "Add Comments", "Transition Issues",
        "GET /rest/api/3/user", "GET /rest/api/3/user/groups", "GET /rest/api/3/project/{key}/role",
        "GET /rest/api/3/project/{key}/role/{id}", "POST /rest/api/3/search/jql",
        "GET /rest/api/3/issue/{key}", "POST /rest/api/3/issue/{key}/comment",
        "GET/POST /rest/api/3/issue/{key}/transitions", "Browse users and groups",
        "returns 200", "fails closed", "http_403", "--force",
    ):
        assert required in text, required


def test_setup_without_tracker_is_unchanged(upgrade_setup):
    deploy, args, state, calls, invoke = upgrade_setup
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["trackers"] == [] and manifest["tracker_config"] is None
    assert not {"LINEAR_API_KEY", "JIRA_SITE", "JIRA_EMAIL", "JIRA_API_TOKEN"} & set(_compose_env(deploy))
    assert state["verified"] and all(len(call) == 8 for call in state["verified"])


def test_tracker_flags_persist_override_and_clear(upgrade_setup, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = upgrade_setup
    _use_tracker_secrets(args, tmp_path, monkeypatch, linear_api_key="lin-secret-value")
    args.tracker = ["linear", "github-issues", "linear"]
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["trackers"] == ["github-issues", "linear"]
    assert manifest["tracker_config"] == {"close_on_merge": False,
                                          "adapters": {"github_issues": {}, "linear": {}}}
    assert _compose_env(deploy)["LINEAR_API_KEY"] == "lin-secret-value"
    assert state["verified"][-1][-1] == {"trackers": ("github-issues", "linear")}
    args.tracker = None
    args.linear_api_key_file = None
    state["sha"] = "c" * 40
    invoke()
    assert json.loads((deploy / "manifest.json").read_text())["trackers"] == ["github-issues", "linear"]
    args.tracker = ["jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_email="bot@example.com", jira_api_token="jira-token-value")
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["trackers"] == ["jira"]
    assert manifest["tracker_config"]["adapters"] == {"jira": {
        "account_id": _JIRA_FLAGS["jira_account_id"], "projects": ["PROJ"], "trusted_groups": ["engineering"]}}
    env = _compose_env(deploy)
    assert (env["JIRA_SITE"], env["JIRA_EMAIL"], env["JIRA_API_TOKEN"]) == (
        "example.atlassian.net", "bot@example.com", "jira-token-value")
    args.tracker = None
    for key in _JIRA_FLAGS:
        setattr(args, key, None)
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["trackers"] == ["jira"] and manifest["tracker_settings"]["jira_projects"] == ["PROJ"]
    args.tracker = ["none"]
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["trackers"] == [] and manifest["tracker_config"] is None
    args.tracker = ["none", "linear"]
    with pytest.raises(installer.SetupError, match="cannot be combined"):
        invoke()


def test_tracker_secrets_never_reach_argv_output_or_logs(setup_environment, tmp_path, monkeypatch, capsys, caplog):
    deploy, args, state, calls, invoke = setup_environment
    secrets_ = {"linear_api_key": "lin-secret-value", "jira_email": "svc-secret@example.com",
                "jira_api_token": "jira-token-value"}
    _use_tracker_secrets(args, tmp_path, monkeypatch, **secrets_)
    args.tracker = ["linear", "jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    caplog.set_level(logging.DEBUG)
    invoke()
    captured = capsys.readouterr()
    haystack = captured.out + captured.err + caplog.text + " ".join(" ".join(c) for c in calls)
    haystack += json.dumps(state["verified"], default=str) + (deploy / "manifest.json").read_text()
    for value in secrets_.values():
        assert value not in haystack
    assert (deploy / "compose.env").stat().st_mode & 0o777 == 0o600


def test_tracker_secret_conflicts_with_differing_compose_env(upgrade_setup, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = upgrade_setup
    _use_tracker_secrets(args, tmp_path, monkeypatch, linear_api_key="lin-secret-value")
    args.tracker = ["linear"]
    invoke()
    args.linear_api_key_file = str(tmp_path / "other.secret")
    (tmp_path / "other.secret").write_text("different\n")
    (tmp_path / "other.secret").chmod(0o600)
    before = (deploy / "compose.env").read_text()
    with pytest.raises(installer.SetupError, match="conflicts on LINEAR_API_KEY"):
        invoke()
    assert (deploy / "compose.env").read_text() == before
    args.jira_site = None
    args.tracker = ["jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    args.jira_site = "other.atlassian.net"
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_email="bot@example.com", jira_api_token="jira-token-value")
    invoke()
    args.jira_site = "changed.atlassian.net"
    with pytest.raises(installer.SetupError, match="conflicts on JIRA_SITE"):
        invoke()


@pytest.mark.parametrize("overrides, message", [
    ({"jira_site": "https://example.atlassian.net"}, "Invalid Jira site"),
    ({"jira_site": None}, "Invalid Jira site"),
    ({"jira_account_id": None}, "Invalid Jira account id"),
    ({"jira_projects": []}, "Invalid Jira projects"),
    ({"jira_projects": ["proj"]}, "Invalid Jira projects"),
    ({"jira_trusted_groups": []}, "Invalid Jira trust settings"),
    ({"jira_site": "a" * 250 + ".net"}, "Invalid Jira site"),
    ({"jira_account_id": "acct.with.dots"}, "Invalid Jira account id"),
    ({"jira_account_id": "a" * 129}, "Invalid Jira account id"),
    ({"jira_account_id": "acct with space"}, "Invalid Jira account id"),
])
def test_invalid_jira_settings_fail_before_any_file_is_written(setup_environment, overrides, message):
    deploy, args, state, calls, invoke = setup_environment
    args.tracker = ["jira"]
    for key, value in {**_JIRA_FLAGS, **overrides}.items():
        setattr(args, key, value)
    with pytest.raises(installer.SetupError, match=message):
        invoke()
    assert not deploy.exists() and not calls


def test_jira_site_is_lowercased_to_the_adapter_format(setup_environment, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_email="bot@example.com", jira_api_token="jira-token-value")
    args.tracker = ["jira"]
    for key, value in {**_JIRA_FLAGS, "jira_site": "Example.Atlassian.NET"}.items():
        setattr(args, key, value)
    invoke()
    assert _compose_env(deploy)["JIRA_SITE"] == "example.atlassian.net"
    assert json.loads((deploy / "manifest.json").read_text())["tracker_settings"]["jira_site"] == "example.atlassian.net"


def test_tracker_skill_is_installed_only_when_selected(provisioned_skills, monkeypatch):
    home, manifest, defaults, run = provisioned_skills
    seen = []
    monkeypatch.setattr(installer, "_provision_worklink", lambda *a, **kw: seen.append((kw.get("tracker"), kw.get("previous_tracker"))) or False)
    run()
    assert not (home / "skills/cultivate-tracker-poller").exists()
    assert (home / "skills/cultivate-github-poller").is_dir()
    assert seen == [(None, None)]
    config = {"close_on_merge": False, "adapters": {"linear": {}}}
    data = json.loads(manifest.read_text())
    previous = {"close_on_merge": False, "adapters": {"jira": {}}}
    manifest.write_text(json.dumps({**data, "trackers": ["linear"], "tracker_config": config,
                                    "previous_tracker_config": previous}))
    run()
    assert (home / "skills/cultivate-tracker-poller/SKILL.md").is_file()
    assert seen[-1] == (config, previous)


def test_worklink_yaml_gets_tracker_section_only_when_selected(tmp_path, monkeypatch, capsys):
    original_run = subprocess.run
    origin = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    original_run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)
    original_run(["git", "init", "-b", "integration", str(seed)], check=True, capture_output=True)
    (seed / "README").write_text("seed\n")
    original_run(["git", "-C", str(seed), "add", "README"], check=True, capture_output=True)
    original_run(["git", "-C", str(seed), "-c", "user.name=Test", "-c", "user.email=test@example.com",
                  "commit", "-m", "seed"], check=True, capture_output=True)
    original_run(["git", "-C", str(seed), "push", str(origin), "HEAD:refs/heads/integration"],
                 check=True, capture_output=True)
    home = tmp_path / "home"
    home.mkdir()
    base = tmp_path / "worklink/base/repo"
    entry = {"slug": "org/repo", "origin": str(origin), "base_branch": "integration", "test_command": "./tools/verify"}

    def run(argv, **kw):
        if argv[0] == "chainlink":
            if argv == ["chainlink", "init", "-q"]:
                (home / ".chainlink").mkdir()
            else:
                (home / ".chainlink/agent.json").write_text("{}")
            return subprocess.CompletedProcess(argv, 0)
        return original_run(argv, **kw)

    monkeypatch.setattr(subprocess, "run", run)
    auth = ["git", "-c", "credential.helper=", "-c", "credential.https://github.com.helper=!f() { :; }; f"]
    kwargs = dict(base=base, checkout=tmp_path / "repo", git_auth=auth)
    path = home / "worklink.yaml"
    installer._provision_worklink(home, entry, **kwargs)
    plain = path.read_bytes()
    assert b"tracker" not in plain
    tracker = {"close_on_merge": False, "adapters": {"jira": {
        "account_id": "abc", "projects": ["PROJ"], "trusted_groups": ["eng"]}, "linear": {}}}
    assert installer._provision_worklink(home, entry, tracker=tracker, **kwargs)
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig
    loaded = WorklinkConfig.load(path)
    assert set(loaded.tracker.adapters) == {"jira", "linear"}
    assert loaded.tracker.adapters["jira"].projects == ("PROJ",)
    assert not installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=tracker, **kwargs)
    switched = {"close_on_merge": False, "adapters": {"jira": {
        "account_id": "abc", "projects": ["OTHER"], "trusted_groups": ["eng"]}}}
    assert installer._provision_worklink(home, entry, tracker=switched, previous_tracker=tracker, **kwargs)
    assert WorklinkConfig.load(path).tracker.adapters["jira"].projects == ("OTHER",)
    assert installer._provision_worklink(home, entry, tracker=None, previous_tracker=switched, **kwargs)
    assert path.read_bytes() == plain
    installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=None, **kwargs)
    digest = home / ".mimir/worklink-setup.sha256"
    assert digest.read_text().strip() == hashlib.sha256(path.read_bytes()).hexdigest()
    written = path.read_bytes()
    # A rerun after provisioning failed before this step: the saved manifest
    # already names the new selection, so only the recorded digest proves the
    # file is still what setup wrote.
    assert installer._provision_worklink(home, entry, tracker=None, previous_tracker=None, **kwargs)
    assert path.read_bytes() == plain
    assert installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=tracker, **kwargs)
    assert path.read_bytes() == written
    # A deployment that predates the digest reconciles from the previous rendering.
    digest.unlink()
    assert installer._provision_worklink(home, entry, tracker=None, previous_tracker=tracker, **kwargs)
    assert path.read_bytes() == plain
    assert digest.read_text().strip() == hashlib.sha256(plain).hexdigest()
    # A digest-less deployment holds the tracker-less file; a failed run has
    # already saved the new selection as the previous one.
    digest.unlink()
    assert path.read_bytes() == plain
    assert installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=tracker, **kwargs)
    assert path.read_bytes() == written
    assert digest.read_text().strip() == hashlib.sha256(written).hexdigest()
    for edited in (plain.replace(b"max_concurrent: 2", b"max_concurrent: 7"),
                   plain + b"# hand edit\n",
                   written.replace(b"PROJ", b"HAND")):
        path.write_bytes(edited)
        digest.unlink(missing_ok=True)
        with pytest.raises(RuntimeError, match="--force"):
            installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=tracker, **kwargs)
        assert path.read_bytes() == edited
    installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=None, force=True, **kwargs)
    for edited in (path.read_bytes().replace(b"PROJ", b"HAND"), path.read_bytes().replace(b"max_concurrent: 2", b"max_concurrent: 7")):
        assert edited != path.read_bytes()
        good = path.read_bytes()
        path.write_bytes(edited)
        capsys.readouterr()
        with pytest.raises(RuntimeError, match="--force"):
            installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=tracker, **kwargs)
        assert installer._WORKLINK_EDITED in capsys.readouterr().out.splitlines()
        with pytest.raises(RuntimeError, match="--force"):
            installer._provision_worklink(home, entry, tracker=None, previous_tracker=tracker, **kwargs)
        assert path.read_bytes() == edited
        assert installer._provision_worklink(home, entry, tracker=tracker, previous_tracker=None, force=True, **kwargs)
        assert path.read_bytes() == good
    assert installer._provision_worklink(home, entry, tracker=None, previous_tracker=tracker, force=True, **kwargs)
    assert path.read_bytes() == plain


def test_setup_relays_the_worklink_edited_error_to_the_operator(setup_environment):
    deploy, args, state, calls, invoke = setup_environment
    state["provision_failure"] = installer._WORKLINK_EDITED_HELP
    with pytest.raises(installer.SetupError) as caught:
        invoke()
    assert "worklink.yaml" in str(caught.value) and "--force" in str(caught.value)


def test_hand_edited_worklink_refusal_names_the_file_and_force(monkeypatch):
    marker = installer._WORKLINK_EDITED
    result = subprocess.CompletedProcess(["docker"], 1, stdout=marker + "\n", stderr="")
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(installer.SetupError, match=r"worklink\.yaml.*--force"):
        installer._run(["docker", "exec"])


def test_setup_persists_previous_tracker_config_in_manifest(upgrade_setup, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = upgrade_setup
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["previous_tracker_config"] is None
    _use_tracker_secrets(args, tmp_path, monkeypatch, linear_api_key="lin-secret-value")
    args.tracker = ["linear"]
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["previous_tracker_config"] is None and manifest["tracker_config"]["adapters"] == {"linear": {}}
    args.tracker = ["none"]
    invoke()
    manifest = json.loads((deploy / "manifest.json").read_text())
    assert manifest["previous_tracker_config"] == {"close_on_merge": False, "adapters": {"linear": {}}}
    assert manifest["tracker_config"] is None


def test_jira_trusted_roles_land_sorted_and_satisfy_trust(setup_environment, tmp_path, monkeypatch):
    from mimir_cultivate.worklink.backends.registry import WorklinkConfig
    deploy, args, state, calls, invoke = setup_environment
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_email="bot@example.com", jira_api_token="jira-token-value")
    args.tracker = ["jira"]
    for key, value in {**_JIRA_FLAGS, "jira_trusted_groups": None, "jira_trusted_roles": ["Maintainer", "Developer"]}.items():
        setattr(args, key, value)
    invoke()
    adapter = json.loads((deploy / "manifest.json").read_text())["tracker_config"]["adapters"]["jira"]
    assert adapter["trusted_project_roles"] == ["Developer", "Maintainer"] and "trusted_groups" not in adapter
    path = tmp_path / "worklink.yaml"
    path.write_text(yaml.safe_dump({"repository": "org/repo", "defaults": {"backend": "opencode"},
                                    "tracker": {"close_on_merge": False, "adapters": {"jira": adapter}}}))
    assert WorklinkConfig.load(path).tracker.adapters["jira"].trusted_project_roles == ("Developer", "Maintainer")
    args.jira_trusted_groups = ["engineering"]
    invoke()
    adapter = json.loads((deploy / "manifest.json").read_text())["tracker_config"]["adapters"]["jira"]
    assert adapter["trusted_groups"] == ["engineering"]
    assert adapter["trusted_project_roles"] == ["Developer", "Maintainer"]


def test_plain_jira_email_flag_is_validated_and_kept_out_of_output(setup_environment, tmp_path, monkeypatch, capsys, caplog):
    deploy, args, state, calls, invoke = setup_environment
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_api_token="jira-token-value")
    args.tracker = ["jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    args.jira_email = "not-an-email"
    with pytest.raises(installer.SetupError, match="Invalid jira email"):
        invoke()
    assert not deploy.exists()
    args.jira_email = "svc-plain@example.com"
    caplog.set_level(logging.DEBUG)
    invoke()
    assert _compose_env(deploy)["JIRA_EMAIL"] == "svc-plain@example.com"
    captured = capsys.readouterr()
    haystack = captured.out + captured.err + caplog.text + json.dumps(state["verified"], default=str)
    haystack += (deploy / "manifest.json").read_text()
    assert "svc-plain@example.com" not in haystack


@pytest.mark.parametrize("other", [{"jira_email_file": "x.secret"}, {"jira_email_stdin": True}])
def test_plain_jira_email_is_exclusive_with_file_and_stdin(setup_environment, tmp_path, monkeypatch, other):
    deploy, args, state, calls, invoke = setup_environment
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_api_token="jira-token-value")
    args.tracker = ["jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    args.jira_email = "svc-plain@example.com"
    for key, value in other.items():
        setattr(args, key, value)
    with pytest.raises(installer.SetupError, match="Choose only one source for jira email"):
        invoke()
    assert not deploy.exists()


def test_plain_jira_email_is_stripped(setup_environment, tmp_path, monkeypatch):
    deploy, args, state, calls, invoke = setup_environment
    _use_tracker_secrets(args, tmp_path, monkeypatch, jira_api_token="jira-token-value")
    args.tracker = ["jira"]
    for key, value in _JIRA_FLAGS.items():
        setattr(args, key, value)
    args.jira_email = "  svc-plain@example.com \n"
    invoke()
    assert _compose_env(deploy)["JIRA_EMAIL"] == "svc-plain@example.com"


def test_setup_base_image_is_the_root_dockerfiles_pinned_base() -> None:
    # #2121: setup once pinned Debian 12 while the root image moved to 13, so
    # saved Debian package names (and wheel glibc tags) stopped matching.
    from mimir.scaffold_docker import DEFAULT_BASE_IMAGE, DEFAULT_BASE_IMAGE_GLIBC
    from mimir_cultivate.release_resolver import _target_tags

    dockerfile = (Path(__file__).resolve().parents[3] / 'Dockerfile').read_text()
    declared = re.findall(r'^ARG BASE_IMAGE=(.+)$', dockerfile, re.M)
    assert declared == [installer._PYTHON_BASE_IMAGE] == [DEFAULT_BASE_IMAGE]
    assert re.search(r'-slim-[a-z]+$', installer._PYTHON_BASE_IMAGE), 'pin the Debian codename'
    assert installer._PYTHON_BASE_IMAGE.endswith('-trixie') and DEFAULT_BASE_IMAGE_GLIBC == (2, 41)
    newest = max(int(tag.platform.split('_')[2]) for tag in _target_tags('aarch64')
                 if tag.platform.startswith('manylinux_2_'))
    assert newest == DEFAULT_BASE_IMAGE_GLIBC[1]


@pytest.mark.parametrize('offset', [257, 280, 290, 299])
def test_redacted_tail_never_leaks_a_secret_crossing_the_line_limit(offset):
    # #2121: redact the complete line before bounding it; a known secret cut at
    # the limit would no longer match its value and its prefix would print.
    known = 'Zq8vN3pLw0XcT7rB2mKs9YdHf4GjA6uE1oWiRtQyPnM'  # opaque, unprefixed, 43 chars
    token = 'ghp_' + 'a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8'
    output = '\n'.join([
        'x' * offset + known + ' trailing',
        'y' * offset + 'GH=' + token,
        'z' * (offset - 1) + ' ' + token,
    ])
    text = installer._redacted_tail(output, [known])
    for secret in (known, token):
        for start in range(0, len(secret) - 4):
            assert secret[start:start + 5] not in text, (secret[:4], start)
    assert all(len(line) <= 300 for line in text.splitlines())
