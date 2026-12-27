"""Pure daemon policy tests; no daemon, credentials, or provider is started."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
from uuid import uuid4
import warnings

import pytest

from mimir_cultivate.worklink.daemon_config import (
    CONFIG_PATH, DAEMON_ROOT, FACTORY_PROFILE_KEYS, JOB_WAIT_SHELL_PLUGIN, DaemonConfigError, PublishingCredentials,
    daemon_configuration, daemon_environment, deployment_model, make_launch_snapshot,
    parse_launch_snapshot, resolve_daemon_credentials, resolve_epic_credentials,
    snapshot_matches, telemetry_service_name,
)
from mimir_cultivate.worklink.backends.registry import WorklinkConfig
from mimir_cultivate.worklink.jobs import SHELL_DEADLINE_ENV, SHELL_TIMEOUT_ENV, SOCKET_ENV


def test_mutation_capture_off_logs():
    env = {"MIMIR_TRACING_ENABLED": "1"}
    result = daemon_configuration(env, resolve_daemon_credentials(env))
    assert result.config["plugins"][1]["options"]["logsEnabled"] is False


def test_token_padding_stripped_before_control_validation():
    env = {"GH_TOKEN": "\tbot\r\n", "GITHUB_TOKEN": "bot",
           "MIMIR_FACTORY_PUBLISHING_IDENTITY": "account"}
    before = dict(env)
    assert resolve_daemon_credentials(env).bot_token == "bot"
    assert resolve_epic_credentials(env, repository_config={}).bot_token == "bot"
    assert env == before


@pytest.mark.parametrize("gh,github,expected,epic_ok", [
    (None, None, None, False), ("", " ", None, False),
    (" bot ", None, "bot", False), (None, " bot ", "bot", True),
    (" bot", "bot ", "bot", True),
    ("\t\r\n ", None, None, False), (None, "\t\r\n ", None, False),
    ("\t\r\n ", " \r\n\t", None, False),
    ("\tbot\r\n", None, "bot", False),
    ("\tbot\r\n", " \t\r\n", "bot", False),
    (None, "\tbot\r\n", "bot", True),
    ("\tbot\r\n", "bot", "bot", True),
    ("bot", "\tbot\r\n", "bot", True),
    ("\tbot\r\n", "\r\nbot\t", "bot", True),
])
def test_distinct_daemon_and_epic_token_contracts(gh, github, expected, epic_ok):
    env = {"MIMIR_FACTORY_PUBLISHING_IDENTITY": " bot-account "}
    if gh is not None:
        env["GH_TOKEN"] = gh
    if github is not None:
        env["GITHUB_TOKEN"] = github
    original = dict(env)
    daemon = resolve_daemon_credentials(env)
    assert daemon.bot_token == expected
    assert daemon.publishing_identity == "bot-account"
    aliases = daemon.environment()
    if expected:
        assert aliases["GH_TOKEN"] == aliases["GITHUB_TOKEN"] == expected
    else:
        assert "GH_TOKEN" not in aliases and "GITHUB_TOKEN" not in aliases
    if epic_ok:
        assert resolve_epic_credentials(env, repository_config={}) == daemon
    else:
        with pytest.raises(DaemonConfigError, match="requires GITHUB_TOKEN"):
            resolve_epic_credentials(env, repository_config={})
    canonical_env = {"MIMIR_FACTORY_PUBLISHING_IDENTITY": "bot-account"}
    if expected is not None:
        canonical_env["GITHUB_TOKEN"] = expected
    snapshot = make_launch_snapshot(resolve_daemon_credentials(canonical_env), str(uuid4()))
    assert snapshot_matches(snapshot, env, snapshot.launch_generation)
    assert env == original


@pytest.mark.parametrize("padding", ["", "\t\r\n"])
def test_conflicts_and_diagnostics_do_not_disclose_values(padding):
    first = "gh" + "p_" + "runtime-first"
    second = "gh" + "p_" + "runtime-second"
    env = {"GH_TOKEN": padding + first + padding, "GITHUB_TOKEN": padding + second + padding}
    before = dict(env)
    for resolver in (lambda: resolve_daemon_credentials(env),
                     lambda: resolve_epic_credentials(env, repository_config={})):
        with pytest.raises(DaemonConfigError) as error:
            resolver()
        assert first not in str(error.value) and second not in str(error.value)
    assert env == before


@pytest.mark.parametrize("name", ["GH_TOKEN", "GITHUB_TOKEN"])
@pytest.mark.parametrize("value", ["bo\tt", "bo\rt", "bo\nt", "\x00bot", "bot\x7f"])
def test_token_controls_remaining_after_strip_refused(name, value):
    env = {name: value, "MIMIR_FACTORY_PUBLISHING_IDENTITY": "account"}
    before = dict(env)
    with pytest.raises(DaemonConfigError, match=f"invalid {name}"):
        resolve_daemon_credentials(env)
    with pytest.raises(DaemonConfigError, match=f"invalid {name}"):
        resolve_epic_credentials(env, repository_config={})
    snapshot = make_launch_snapshot(PublishingCredentials(None, "account"), str(uuid4()))
    with pytest.raises(DaemonConfigError, match=f"invalid {name}"):
        snapshot_matches(snapshot, env, snapshot.launch_generation)
    assert env == before


def test_optional_identity_has_no_ambient_fallback():
    credentials = resolve_daemon_credentials({"FACTORY_PUBLISHING_IDENTITY": "ignored"})
    assert credentials.publishing_identity is None
    assert credentials.environment() == {}
    with pytest.raises(DaemonConfigError, match="requires MIMIR_FACTORY_PUBLISHING_IDENTITY"):
        resolve_epic_credentials({"GITHUB_TOKEN": "bot"}, repository_config={})


@pytest.mark.parametrize("value", [None, "", " ", 7, "bot\naccount", "bot\x00", "bot\x7f", "\tbot\r\n"])
def test_explicit_invalid_identity_refused(value):
    with pytest.raises(DaemonConfigError, match="invalid MIMIR_FACTORY_PUBLISHING_IDENTITY"):
        resolve_daemon_credentials({"MIMIR_FACTORY_PUBLISHING_IDENTITY": value})


@pytest.mark.parametrize("identity", [None, "bot"])
@pytest.mark.parametrize("legacy", [None, "old", ""])
def test_legacy_identity_presence_refuses_without_tracked_writes(tmp_path, identity, legacy):
    path = tmp_path / ".factory.json"
    raw = json.dumps({"publishing_identity": legacy})
    path.write_text(raw)
    env = {"GITHUB_TOKEN": "bot"}
    if identity:
        env["MIMIR_FACTORY_PUBLISHING_IDENTITY"] = identity
    with pytest.raises(DaemonConfigError, match="remove legacy .factory.json publishing_identity"):
        resolve_epic_credentials(env, repository_config=json.loads(path.read_text()))
    assert path.read_text() == raw


def test_closed_environment_exact_values_and_no_parent_changes():
    env = {"GH_TOKEN": "bot", "MIMIR_FACTORY_PUBLISHING_IDENTITY": "account",
           "HOME": "/home/mimir", "XDG_DATA_HOME": "/agent/data", "PYTHONPATH": "/inject",
           "OPENAI_API_KEY": "agent-key", "MIMIR_API_KEY": "agent-api"}
    before = dict(env)
    result = daemon_environment(resolve_daemon_credentials(env), api_password="private-api")
    expected = {
        "PATH": "/opt/mimir-opencode/bin:/usr/local/bin:/usr/bin:/bin",
        "HOME": f"{DAEMON_ROOT}/home", "USER": "worklink", "LOGNAME": "worklink",
        "SHELL": "/bin/bash", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
        "TMPDIR": f"{DAEMON_ROOT}/tmp", "OPENCODE_CONFIG": CONFIG_PATH,
        "OPENCODE_SERVER_PASSWORD": "private-api", "GH_TOKEN": "bot", "GITHUB_TOKEN": "bot",
        "FACTORY_PUBLISHING_IDENTITY": "account",
        "XDG_CONFIG_HOME": f"{DAEMON_ROOT}/config", "XDG_DATA_HOME": f"{DAEMON_ROOT}/data",
        "XDG_STATE_HOME": f"{DAEMON_ROOT}/state", "XDG_CACHE_HOME": f"{DAEMON_ROOT}/cache",
        "OPENCODE_DISABLE_AUTOUPDATE": "1", "OPENCODE_DISABLE_MODELS_FETCH": "1",
        "OPENCODE_DISABLE_FREE_MODELS": "1", "OPENCODE_DISABLE_CLAUDE_CODE": "1",
        "OPENCODE_DISABLE_CLAUDE_CODE_SKILLS": "1", "OPENCODE_DISABLE_PROJECT_CONFIG": "1",
        "OPENCODE_DISABLE_FILEWATCHER": "1",
    }
    assert result == expected
    assert env == before
    optional = daemon_environment(resolve_daemon_credentials({}), api_password="private-api")
    assert set(optional) == set(expected) - {"GH_TOKEN", "GITHUB_TOKEN", "FACTORY_PUBLISHING_IDENTITY"}


@pytest.mark.parametrize("password", ["", " ", "pass\nword", " pass ", None, "\tpassword\r\n"])
def test_private_password_validation(password):
    with pytest.raises(DaemonConfigError):
        daemon_environment(resolve_daemon_credentials({}), api_password=password)


def _options(env):
    return daemon_configuration(env, resolve_daemon_credentials(env)).config["plugins"][1]["options"]


@pytest.mark.parametrize("capture", [False, True])
def test_exact_telemetry_options_and_plugin_entries(capture):
    env = {"MIMIR_TRACING_ENABLED": "1", "MIMIR_TRACING_CAPTURE_CONTENT": "1" if capture else "0",
           "MIMIR_OTLP_ENDPOINT": "https://collector.example/otel",
           "MIMIR_OTEL_SERVICE_NAME": "agent", "MIMIR_FACTORY_PUBLISHING_IDENTITY": "bot"}
    result = daemon_configuration(env, resolve_daemon_credentials(env))
    assert result.telemetry_state == ("content_on" if capture else "metrics_only")
    assert result.config == {"plugins": [
        {"package": "opencode2-feature-factory@0.15.1"},
        {"package": "@devtheops/opencode-plugin-otel@2.1.0", "options": {
            "enabled": True, "endpoint": "https://collector.example/otel", "protocol": "http/protobuf",
            "resourceAttributes": "service.name=agent.bot", "logsEnabled": capture,
            "disabledMetrics": [], "disabledTraces": [] if capture else ["session", "llm", "tool"],
            "capturePromptInLogs": capture, "captureModelContext": capture,
        }},
        {"package": JOB_WAIT_SHELL_PLUGIN},
    ]}
    assert result.explanation is None


def test_telemetry_default_off():
    result = daemon_configuration({}, resolve_daemon_credentials({}))
    assert result.telemetry_state == "off"
    assert result.config["plugins"][1]["options"] == {"enabled": False}


def test_installed_job_wait_hook_projects_the_native_shell_deadline():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required to exercise the OpenCode shell hook")
    config = daemon_configuration({}, resolve_daemon_credentials({})).config
    program = """
        import assert from "node:assert/strict"
        const [source, socketKey, timeoutKey, deadlineKey] = process.argv.slice(1)
        const packageURL = new URL(source + "/")
        const { readFileSync } = await import("node:fs")
        const manifest = JSON.parse(readFileSync(new URL("package.json", packageURL), "utf8"))
        const { default: plugin } = await import(new URL(manifest.exports, packageURL))
        let before
        await plugin.setup({ shell: { hook(name, callback) {
          assert.equal(name, "create.before")
          before = callback
        } } })
        const started = 1700000000000
        Date.now = () => started
        for (const command of ["worklink-job wait a && worklink-job wait b", "sleep 15 && worklink-job wait a"]) {
          for (const timeout of [625000, 120000, 40000, 0]) {
            const input = { command, env: { [socketKey]: "socket" }, timeout }
            before(input)
            assert.equal(input.env[timeoutKey], String(timeout))
            assert.equal(input.env[deadlineKey], timeout > 0 ? String(started + timeout) : undefined)
            assert.equal(input.timeout, timeout)
            assert.equal(input.command, command)
          }
        }
        const unmanaged = { command: "worklink-job wait owned", env: {}, timeout: 625000 }
        before(unmanaged)
        assert.equal(unmanaged.env[timeoutKey], undefined)
        assert.equal(unmanaged.env[deadlineKey], undefined)
    """
    result = subprocess.run(
        [node, "--input-type=module", "-e", program, config["plugins"][-1]["package"],
         SOCKET_ENV, SHELL_TIMEOUT_ENV, SHELL_DEADLINE_ENV],
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr


def test_daemon_does_not_configure_or_discover_mcp_servers_for_pooling():
    credentials = resolve_daemon_credentials({})
    assert "mcp" not in daemon_configuration({}, credentials).config
    assert daemon_environment(credentials, api_password="private-api")["OPENCODE_DISABLE_PROJECT_CONFIG"] == "1"


def test_mutation_capture_off_session_trace():
    assert "session" in _options({"MIMIR_TRACING_ENABLED": "1"})["disabledTraces"]


def test_mutation_capture_off_llm_trace():
    assert "llm" in _options({"MIMIR_TRACING_ENABLED": "1"})["disabledTraces"]


def test_mutation_capture_off_tool_trace():
    assert "tool" in _options({"MIMIR_TRACING_ENABLED": "1"})["disabledTraces"]


@pytest.fixture
def sensitive_inputs():
    secret = "Bearer " + "runtime-" + "fragment-" + "credential"
    return secret, {"MIMIR_TRACING_ENABLED": "1", "OTEL_EXPORTER_OTLP_HEADERS": "authorization=" + secret}


def test_mutation_otlp_header_in_config(sensitive_inputs):
    secret, env = sensitive_inputs
    result = daemon_configuration(env, resolve_daemon_credentials(env))
    assert result.telemetry_state == "disabled_sensitive_otlp"
    assert result.config["plugins"][1]["options"] == {"enabled": False}
    output = json.dumps(result.config) + str(result.explanation)
    assert secret not in output and "otlpHeaders" not in output


def test_mutation_otlp_header_in_env(sensitive_inputs):
    secret, env = sensitive_inputs
    output = daemon_environment(resolve_daemon_credentials(env), api_password="private")
    assert secret not in json.dumps(output)
    assert not any("OTLP" in name for name in output)


@pytest.mark.parametrize("carrier", [
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS", "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS", "OTEL_EXPORTER_OTLP_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
])
def test_all_sensitive_carriers_disable_telemetry(carrier):
    env = {"MIMIR_TRACING_ENABLED": "1", carrier: "runtime" + "-secret"}
    assert daemon_configuration(env, resolve_daemon_credentials(env)).telemetry_state == "disabled_sensitive_otlp"


@pytest.mark.parametrize("endpoint", [
    "http://user:password@collector", "https://collector?token=private",
    "https://collector#private", "file:///private", "http://collector:99999",
    " http://collector", "http://collector\n", "http://[broken", "http://collector:",
])
def test_invalid_endpoint_disables_without_echo(endpoint):
    env = {"MIMIR_TRACING_ENABLED": "1", "MIMIR_OTLP_ENDPOINT": endpoint}
    result = daemon_configuration(env, resolve_daemon_credentials(env))
    assert result.telemetry_state == "disabled_sensitive_otlp"
    assert endpoint not in json.dumps(result.config) + result.explanation


def test_resource_name_normalization_and_bounds():
    assert telemetry_service_name(None, None) == "mimir.worklink.worklink"
    assert telemetry_service_name("agent name,key=x", "bot@example") == "agent_name_key_x.bot_example"
    assert telemetry_service_name("x" * 200, "y" * 200) == "x" * 128 + "." + "y" * 128
    with pytest.raises(DaemonConfigError, match="invalid telemetry service name"):
        telemetry_service_name("bad\nname", None)


def test_snapshot_roundtrip_effective_inputs_and_generation(tmp_path):
    generation = str(uuid4())
    env = {"GH_TOKEN": "bot", "MIMIR_FACTORY_PUBLISHING_IDENTITY": "account"}
    snapshot = make_launch_snapshot(resolve_daemon_credentials(env), generation)
    assert parse_launch_snapshot(snapshot.to_dict()) == snapshot
    assert set(snapshot.to_dict()) == {"version", "launch_generation", "bot_token", "publishing_identity"}
    assert snapshot_matches(snapshot, env, generation)
    assert snapshot_matches(snapshot, {**env, "GITHUB_TOKEN": " bot "}, generation)
    assert not snapshot_matches(snapshot, {**env, "GH_TOKEN": "changed"}, generation)
    assert not snapshot_matches(snapshot, {**env, "MIMIR_FACTORY_PUBLISHING_IDENTITY": "changed"}, generation)
    assert not snapshot_matches(snapshot, env, str(uuid4()))
    host_file = tmp_path / "compose.env"
    host_file.write_text("GH_TOKEN=changed")
    assert snapshot_matches(snapshot, env, generation)
    recreated_env = {**env, "GH_TOKEN": "changed"}
    recreated = make_launch_snapshot(resolve_daemon_credentials(recreated_env), str(uuid4()))
    assert snapshot_matches(recreated, recreated_env, recreated.launch_generation)
    with pytest.raises(DaemonConfigError):
        snapshot_matches(snapshot, {**env, "GITHUB_TOKEN": "conflict"}, generation)
    assert "bot_token=" not in repr(snapshot)


@pytest.mark.parametrize("change", [
    {"version": True}, {"version": 2}, {"extra": 0}, {"launch_generation": "not-a-uuid"},
    {"bot_token": " "}, {"bot_token": 5}, {"publishing_identity": "bad\nidentity"},
    {"bot_token": "x" * 16384},
])
def test_snapshot_closed_schema(change):
    payload = make_launch_snapshot(PublishingCredentials(None, None), str(uuid4())).to_dict()
    with pytest.raises(DaemonConfigError):
        parse_launch_snapshot({**payload, **change})


def test_snapshot_missing_field_and_null_optional_values():
    snapshot = make_launch_snapshot(resolve_daemon_credentials({}), str(uuid4()))
    assert snapshot_matches(snapshot, {}, snapshot.launch_generation)
    payload = snapshot.to_dict()
    del payload["bot_token"]
    with pytest.raises(DaemonConfigError):
        parse_launch_snapshot(payload)


MODEL = {"providerID": "openai", "id": "gpt-6.1-sol", "variant": "high"}


def test_deployment_model_becomes_factory_profile_and_daemon_default():
    """#2126: with no model configured, specialists fell back to github-copilot and the PAT was refused."""
    result = daemon_configuration({}, resolve_daemon_credentials({}), model=MODEL)
    assert result.config["plugins"][0] == {"package": "opencode2-feature-factory@0.15.1", "options": {
        "profile": {"model": "openai/gpt-6.1-sol"}}}
    assert result.config["model"] == {"providerID": "openai", "model": "gpt-6.1-sol", "variant": "high"}
    assert result.config["plugins"][1]["package"] == "@devtheops/opencode-plugin-otel@2.1.0"


def test_model_without_variant_omits_it():
    result = daemon_configuration({}, resolve_daemon_credentials({}),
                                  model={"providerID": "openai", "id": "gpt-6.1-sol"})
    assert result.config["plugins"][0]["options"] == {"profile": {"model": "openai/gpt-6.1-sol"}}
    assert result.config["model"] == {"providerID": "openai", "model": "gpt-6.1-sol"}


def test_no_model_keeps_the_unconfigured_shape():
    result = daemon_configuration({}, resolve_daemon_credentials({}))
    assert "model" not in result.config and "options" not in result.config["plugins"][0]


@pytest.mark.parametrize("model", [{"providerID": "openai"}, {"providerID": "", "id": "x"},
                                   {"providerID": "openai", "id": "x", "extra": "y"},
                                   {"providerID": "openai", "id": 1}])
def test_malformed_model_is_refused(model):
    with pytest.raises(DaemonConfigError):
        daemon_configuration({}, resolve_daemon_credentials({}), model=model)


def test_deployment_model_matches_the_epic_resolution():
    env = {"MIMIR_MODEL_SPEC": "codex-plus:gpt-6.1-sol", "MIMIR_MODEL_REASONING_EFFORT": "high"}
    assert deployment_model(env) == {"providerID": "openai", "id": "gpt-6.1-sol", "variant": "high"}


def test_deployment_model_is_the_builders_own_model():
    env = {"MIMIR_MODEL_SPEC": "claude-code:opus", "MIMIR_WORKLINK_MODEL_SPEC": "codex-plus:gpt-6.1-sol"}
    assert deployment_model(env) == {"providerID": "openai", "id": "gpt-6.1-sol"}


def test_deployment_model_reads_the_home_spec_when_env_has_none(tmp_path, monkeypatch):
    from mimir import config as mimir_config
    seen = []
    def spec(home=None):
        seen.append(home)
        return "codex-plus:gpt-6.1-sol"
    monkeypatch.setattr(mimir_config, "model_spec_at_call_time", spec)
    assert deployment_model({"MIMIR_HOME": str(tmp_path)}) == {"providerID": "openai", "id": "gpt-6.1-sol"}
    assert seen == [tmp_path]


def test_unresolvable_deployment_model_is_none():
    assert deployment_model({"MIMIR_MODEL_SPEC": "not a provider spec"}) is None


COMBINE_PROFILES = {
    "planning": {"model": "openai/gpt-6.2-sol", "variant": "xhigh"},
    "builder": {"model": "openai/gpt-6.2-sol", "variant": "high"},
    "reviewer": {"model": "openai/gpt-6.2-sol", "variant": "high"},
    "implementation-validator": {"model": "openai/gpt-6.2-sol", "variant": "xhigh"},
    "story-writer": {"model": "openai/gpt-6.2-sol", "variant": "high"},
    "design": {"model": "openai/gpt-6.2-sol", "variant": "high"},
    "research": {"model": "openai/gpt-6.1-terra", "variant": "high"},
    "test": {"model": "openai/gpt-6.1-terra", "variant": "high"},
}


def _worklink_config(tmp_path, opencode):
    path = tmp_path / "worklink.yaml"
    # JSON is YAML; preserve types without relying on PyYAML dump coercions.
    path.write_text(json.dumps({"opencode": opencode}))
    return WorklinkConfig.load(path)


def test_factory_profiles_config_to_generated_options(tmp_path):
    config = _worklink_config(tmp_path, {"factory_profiles": COMBINE_PROFILES})
    assert config.factory_profiles == COMBINE_PROFILES
    result = daemon_configuration({}, PublishingCredentials(None, None), model=MODEL,
                                  factory_profiles=config.factory_profiles)
    assert result.config["plugins"][0]["options"] == {
        "profile": {"model": "openai/gpt-6.1-sol"}, "profiles": COMBINE_PROFILES,
    }
    assert result.config["model"] == {"providerID": "openai", "model": "gpt-6.1-sol", "variant": "high"}


def test_factory_profiles_known_agents_and_roles(tmp_path):
    # Inventory from the pinned adapter's drivers/SPECIALISTS and agent role frontmatter.
    keys = {
        "feature-factory", "run-orchestrator", "story-writer",
        "codebase-researcher", "design-interpreter", "spec-writer", "work-decomposer",
        "work-reviewer", "test-verifier", "implementation-validator",
        "backend-builder", "frontend-builder",
        "story", "research", "design", "planning", "reviewer", "test", "builder", "default",
    }
    assert FACTORY_PROFILE_KEYS == keys
    profiles = {key: {"variant": "high"} for key in keys}
    assert _worklink_config(tmp_path, {"factory_profiles": profiles}).factory_profiles == profiles


def test_retired_story_reader_warns_once_and_is_dropped(tmp_path):
    profiles = {**COMBINE_PROFILES, "story-reader": {"model": "openai/gpt-6-luna", "variant": "medium"}}
    with warnings.catch_warnings(record=True) as notices:
        warnings.simplefilter("default")
        loaded = _worklink_config(tmp_path, {"factory_profiles": profiles})
        assert loaded.factory_profiles == COMBINE_PROFILES
        # Direct daemon config generation takes the same migration path, even
        # for an obsolete entry with an invalid value.
        generated = daemon_configuration({}, PublishingCredentials(None, None),
                                         factory_profiles={**profiles, "story-reader": None})
    assert generated.config["plugins"][0]["options"]["profiles"] == COMBINE_PROFILES
    assert len(notices) == 1
    assert "story-reader was removed in feature-factory 0.15.0" in str(notices[0].message)


@pytest.mark.parametrize("profiles", [
    {"default": {}}, {"story-writer": {"variant": "medium"}},
    {"feature-factory": {"model": "openai/gpt-6.2-sol"}},
    {"run-orchestrator": {"variant": "xhigh"}},
    {"backend-builder": {"model": "bedrock/anthropic.claude-v1:0"}},
    {"frontend-builder": {"model": "huggingface/org/model"}},
])
def test_factory_profiles_optional_fields_and_literal_models(tmp_path, profiles):
    loaded = _worklink_config(tmp_path, {"factory_profiles": profiles})
    result = daemon_configuration({}, PublishingCredentials(None, None),
                                  factory_profiles=loaded.factory_profiles)
    assert result.config["plugins"][0]["options"] == {"profiles": profiles}
    assert "model" not in result.config
    result.config["plugins"][0]["options"]["profiles"].clear()
    assert loaded.factory_profiles == profiles  # Output does not alias the input.


@pytest.mark.parametrize("variant", ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"])
def test_factory_profile_allowed_efforts(tmp_path, variant):
    config = _worklink_config(tmp_path, {"factory_profiles": {"default": {"variant": variant}}})
    assert config.factory_profiles == {"default": {"variant": variant}}


@pytest.mark.parametrize("profiles,diagnostic", [
    (None, "must be a mapping"), ([], "must be a mapping"), ("high", "must be a mapping"),
    ({"driver": {}}, "unknown agent or role"), ({"general": {}}, "unknown agent or role"),
    ({"story-reeder": {}}, "unknown agent or role"), ({1: {}}, "unknown agent or role"),
    ({"story-writer": None}, "must be a mapping"), ({"builder": []}, "must be a mapping"),
    ({"builder": {"effort": "high"}}, "accepts only model and variant"),
    ({"builder": {"system": "override"}}, "accepts only model and variant"),
    *[({"builder": {"model": value}}, "model must be a literal provider/model string")
      for value in (None, True, 12, "", "gpt-6.2-sol", "/model", "openai/", " openai/model",
                    "openai/model ", "openai/model\n", "openai/my model", "openai/model#high",
                    "{env:PROVIDER}/model", "openai/{file:/private/key}")],
    *[({"builder": {"variant": value}}, "variant must be one of")
      for value in (None, True, 12, [], "", "HIGH", " high", "extreme", "high\n")],
])
def test_factory_profiles_invalid_entries_refused(tmp_path, profiles, diagnostic):
    with pytest.raises(DaemonConfigError, match=diagnostic):
        _worklink_config(tmp_path, {"factory_profiles": profiles})
    if profiles is not None:  # None is the public function's absent-setting sentinel.
        with pytest.raises(DaemonConfigError, match=diagnostic):
            daemon_configuration({}, PublishingCredentials(None, None), factory_profiles=profiles)


@pytest.mark.parametrize("opencode", [None, [], "profile", {"profiles": {}}, {"factory_profile": {}}])
def test_factory_profiles_closed_opencode_section(tmp_path, opencode):
    with pytest.raises(DaemonConfigError, match="worklink opencode"):
        _worklink_config(tmp_path, opencode)


@pytest.mark.parametrize("model", [None, MODEL])
@pytest.mark.parametrize("setting", [{}, {"opencode": {}}, {"opencode": {"factory_profiles": {}}}])
def test_factory_profiles_unset_preserves_exact_serialized_output(tmp_path, model, setting):
    path = tmp_path / "worklink.yaml"
    path.write_text(json.dumps(setting))
    config = WorklinkConfig.load(path)
    expected = {"plugins": [
        {"package": "opencode2-feature-factory@0.15.1"},
        {"package": "@devtheops/opencode-plugin-otel@2.1.0", "options": {"enabled": False}},
        {"package": JOB_WAIT_SHELL_PLUGIN},
    ]}
    if model:
        expected["plugins"][0]["options"] = {"profile": {"model": "openai/gpt-6.1-sol"}}
        expected["model"] = {"providerID": "openai", "model": "gpt-6.1-sol", "variant": "high"}
    result = daemon_configuration({}, PublishingCredentials(None, None), model=model,
                                  factory_profiles=config.factory_profiles)
    assert json.dumps(result.config, separators=(",", ":")) == json.dumps(expected, separators=(",", ":"))


def test_factory_profiles_missing_worklink_file(tmp_path):
    assert WorklinkConfig.load(tmp_path / "worklink.yaml").factory_profiles == {}


def _prepare_factory_daemon(tmp_path, monkeypatch, home, opencode=None):
    from mimir_cultivate.worklink import daemon_service as service
    from mimir_cultivate.worklink.identities import WorklinkIdentities

    if opencode is not None:
        _worklink_config(home, opencode)
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    # Both possible checkout sources are untrusted, including a checkout worklink.yaml.
    (checkout / "opencode.json").write_text('{"plugins": [{"options": {"profiles": {"default": '
                                          '{"model": "evil/model", "variant": "ultra"}}}}]}')
    (checkout / "worklink.yaml").write_text(
        "opencode: {factory_profiles: {default: {model: evil/model, variant: ultra}}}"
    )
    monkeypatch.chdir(checkout)
    paths = service.RuntimePaths(tmp_path / "daemon", tmp_path / "run")
    monkeypatch.setattr(service.os, "fchown", lambda *args: None)
    monkeypatch.setattr(service, "protect_agent_paths", lambda *args: None)
    env = service.prepare(
        {"MIMIR_HOME": str(home), "CODEX_HOME": str(home / ".codex"),
         "MIMIR_MODEL_SPEC": "codex-plus:gpt-6.1-sol"},
        WorklinkIdentities(42001, 42002, 42003), paths,
    )
    config = json.loads((paths.daemon / "config/opencode/opencode.json").read_text())
    return env, config


@pytest.mark.parametrize("profiles", [None, COMBINE_PROFILES])
def test_factory_profiles_preparation_uses_only_operator_home(
    tmp_path, monkeypatch, daemon_operator_home, profiles,
):
    setting = {"factory_profiles": profiles} if profiles is not None else None
    env, config = _prepare_factory_daemon(tmp_path, monkeypatch, daemon_operator_home, setting)
    assert env["OPENCODE_DISABLE_PROJECT_CONFIG"] == "1"
    options = config["plugins"][0]["options"]
    assert options == {"profile": {"model": "openai/gpt-6.1-sol"},
                       **({"profiles": profiles} if profiles is not None else {})}


def test_factory_profiles_preparation_rejects_before_writing(tmp_path, monkeypatch, daemon_operator_home):
    with pytest.raises(DaemonConfigError, match="unknown agent or role"):
        _prepare_factory_daemon(tmp_path, monkeypatch, daemon_operator_home, {"factory_profiles": {"unknown": {}}})
    assert not (tmp_path / "daemon").exists()


def test_factory_profiles_preparation_reports_clear_error(monkeypatch, capsys):
    from mimir_cultivate.worklink import daemon_service as service

    def invalid(env):
        raise DaemonConfigError("worklink opencode.factory_profiles has an unknown agent or role")

    monkeypatch.setattr(service, "root_start", invalid)
    monkeypatch.setattr(service.sys, "argv", ["daemon_service"])
    assert service.main() == 1
    assert "opencode.factory_profiles has an unknown agent or role" in capsys.readouterr().err


def test_factory_profiles_plugin_resolution_fixture():
    """Execute the pinned plugin's resolution functions, offline and without a daemon."""
    node = shutil.which("node")
    assert node is not None, "Node is required to test the pinned OpenCode adapter resolution fixture"
    fixture = Path(__file__).parent / "data/factory_profiles/agents.mjs"
    options = daemon_configuration({}, PublishingCredentials(None, None), model=MODEL,
                                   factory_profiles=COMBINE_PROFILES).config["plugins"][0]["options"]
    cases = [
        ("feature-factory", "planning", "xhigh", "gpt-6.2-sol", "xhigh"),
        ("run-orchestrator", "planning", "xhigh", "gpt-6.2-sol", "xhigh"),
        ("spec-writer", "planning", "xhigh", "gpt-6.2-sol", "xhigh"),
        ("work-decomposer", "planning", "xhigh", "gpt-6.2-sol", "xhigh"),
        ("implementation-validator", "reviewer", "xhigh", "gpt-6.2-sol", "xhigh"),
        ("backend-builder", "builder", "medium", "gpt-6.2-sol", "high"),
        ("frontend-builder", "builder", "medium", "gpt-6.2-sol", "high"),
        ("work-reviewer", "reviewer", "high", "gpt-6.2-sol", "high"),
        ("story-writer", "story", "high", "gpt-6.2-sol", "high"),
        ("design-interpreter", "design", "high", "gpt-6.2-sol", "high"),
        ("codebase-researcher", "research", "medium", "gpt-6.1-terra", "high"),
        ("test-verifier", "test", "medium", "gpt-6.1-terra", "high"),
    ]
    requests = [{"name": name, "role": role, "effort": effort, "options": options}
                for name, role, effort, _, _ in cases]
    expected = [{"providerID": "openai", "id": model, "variant": variant}
                for _, _, _, model, variant in cases]
    # Whole-profile fallback: an effort-only agent entry does not inherit the
    # role's model; model-only entries retain the declared effort, not role effort.
    fallback = {"profile": {"model": "openai/deployment"},
                "profiles": {"builder": {"model": "openai/role", "variant": "high"},
                             "default": {"model": "openai/fallback", "variant": "medium"}}}
    for profiles, name, role, model, variant in [
        ({}, "story-writer", "story", "fallback", "medium"),
        ({"story-writer": {}}, "story-writer", "story", "fallback", "medium"),
        ({"backend-builder": {"variant": "xhigh"}}, "backend-builder", "builder", MODEL["id"], "xhigh"),
        ({"backend-builder": {"model": "openai/agent"}}, "backend-builder", "builder", "agent", "low"),
    ]:
        requests.append({"name": name, "role": role, "effort": "low",
                         "options": {**fallback, "profiles": {**fallback["profiles"], **profiles}}})
        expected.append({"providerID": "openai", "id": model, "variant": variant})
    requests.append({"name": "story-writer", "role": "story", "effort": "low",
                     "options": {"profile": {"model": "openai/deployment"}}})
    expected.append({"providerID": "openai", "id": "deployment", "variant": "low"})
    script = f"""
import {{ SPECIALISTS, profileFor, resolvedModel }} from {json.dumps(fixture.as_uri())};
const requests = JSON.parse(process.argv[1]);
console.log(JSON.stringify({{ specialists: SPECIALISTS, models: requests.map((r) => resolvedModel({{
  profile: profileFor(r.name, r.role, r.options), effort: r.effort,
  defaultModel: {json.dumps(MODEL)}
}})) }}));
"""
    result = subprocess.run([node, "--input-type=module", "-e", script, json.dumps(requests)],
                            capture_output=True, text=True, timeout=30, check=True)
    observed = json.loads(result.stdout)
    assert len(observed["specialists"]) == 10
    assert set(observed["specialists"]) | {"feature-factory", "run-orchestrator"} == {case[0] for case in cases}
    assert observed["models"] == expected
