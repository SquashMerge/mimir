from __future__ import annotations

from pathlib import Path
from importlib.metadata import PackageNotFoundError, version
import json
import hashlib
import re

import pytest

pytest.importorskip("mimir_cultivate", reason="Worklink tool pins belong to Cultivate")

from mimir_cultivate.worklink.backends.feature_factory import FACTORY_VERSION
from mimir_cultivate.worklink.tool_pins import (
    OPENCODE_VERSION,
    default_tool_pins,
)
from mimir.plugin_dockerfile import cultivate_scripts, select_plugins
from mimir.scaffold_docker import render_dockerfile
from mimir.scaffold_docker import merge_opencode_config
from mimir.plugins.discovery import PluginDiscoveryError


OPENCODE_PIN_SITES = {
    "plugins/cultivate/mimir_cultivate/worklink/tool_pins.py": r'OPENCODE_VERSION = "([^"]+)"',
    "plugins/cultivate/mimir_cultivate/docker/base.sh": r"@opencode/cli@([0-9.]+)",
    "plugins/cultivate/mimir_cultivate/defaults/skills/worklink-tool-pins/SKILL.md": r'(?s)name: opencode\b.*?pin: "([0-9.]+)"',
    "docs/internal/WORKLINK.md": r'(?s)(?:image pins OpenCode \*\*|name: opencode\b.*?pin: ")([0-9.]+)',
    "docs/configuration.md": r'pin: "([0-9.]+)"',
    "docs/plugins.md": r"OpenCode ([0-9.]+) daemon",
    "docs/credentials.md": r"(?:pinned |OpenCode )([0-9.]+)(?: `auth export`|'s no-refresh)",
}


FACTORY_PIN_SITES = {
    "Dockerfile": (r"ARG FACTORY_VERSION=([\d.]+)", 1),
    "mimir/scaffold_docker.py": (r'"opencode2-feature-factory@([\d.]+)"', 2),
    "plugins/cultivate/mimir_cultivate/docker/base.sh": (
        r'# factory-version: ([\d.]+)|"(?:claude-code-)?feature-factory", "([\d.]+)"\]', 3,
    ),
    "plugins/cultivate/mimir_cultivate/setup.py": (r'"(?:claude-code-)?feature-factory": "([\d.]+)"', 2),
    "plugins/cultivate/mimir_cultivate/worklink/backends/feature_factory.py": (r'FACTORY_VERSION = "([\d.]+)"', 1),
    "plugins/cultivate/mimir_cultivate/worklink/claude_factory_host.py": (r'FACTORY_VERSION = "([\d.]+)"', 1),
    "plugins/cultivate/mimir_cultivate/worklink/daemon_config.py": (r'"opencode2-feature-factory@([\d.]+)"', 1),
    "plugins/cultivate/mimir_cultivate/worklink/tool_pins.py": (
        r'name="(?:feature-factory|opencode2-feature-factory|claude-code-feature-factory)",(?:(?!ToolPin\().)*?pin="([\d.]+)"',
        3,
    ),
}


def _assert_opencode_sites(sources):
    for path, pattern in OPENCODE_PIN_SITES.items():
        versions = re.findall(pattern, sources[path])
        assert versions and all(v == "2.5.1" for v in versions), path


def test_every_opencode_pin_site_and_packaged_skill_bytes():
    root = Path(__file__).resolve().parents[1]
    _assert_opencode_sites({p: (root / p).read_text() for p in OPENCODE_PIN_SITES})
    defaults = root / "plugins/cultivate/mimir_cultivate/defaults"
    releases = json.loads((defaults / "skill_releases.json").read_text())
    recorded = releases["2415-opencode-2.5.1"]["worklink-tool-pins"]
    for path, digest in recorded.items():
        assert hashlib.sha256((defaults / "skills/worklink-tool-pins" / path).read_bytes()).hexdigest() == digest


@pytest.mark.parametrize("path", OPENCODE_PIN_SITES)
def test_single_stale_opencode_pin_site_mutation_is_detected(path):
    root = Path(__file__).resolve().parents[1]
    sources = {p: (root / p).read_text() for p in OPENCODE_PIN_SITES}
    _assert_opencode_sites(sources)
    # Exercise the same assertion used above with each occurrence independently
    # stale (configuration.md has two), not just an all-sites version change.
    for match in re.finditer(OPENCODE_PIN_SITES[path], sources[path]):
        stale = sources[path][:match.start(1)] + "2.4.3" + sources[path][match.end(1):]
        with pytest.raises(AssertionError, match=re.escape(path)):
            _assert_opencode_sites({**sources, path: stale})


@pytest.mark.parametrize("path", FACTORY_PIN_SITES)
def test_each_factory_pin_and_its_stale_mutation(path):
    root = Path(__file__).resolve().parents[1]
    pattern, count = FACTORY_PIN_SITES[path]
    source = (root / path).read_text()

    def matches(text):
        return list(re.finditer(pattern, text, flags=re.DOTALL))

    def assert_pins(text):
        versions = [match.group(match.lastindex) for match in matches(text)]
        assert versions == ["0.15.1"] * count, path

    assert_pins(source)
    for match in matches(source):
        start, end = match.span(match.lastindex)
        with pytest.raises(AssertionError, match=re.escape(path)):
            assert_pins(source[:start] + "0.15.0" + source[end:])


def test_daemon_health_uses_canonical_pin_not_another_literal():
    from mimir_cultivate.worklink import daemon_health
    assert daemon_health.OPENCODE_VERSION == OPENCODE_VERSION == "2.5.1"
    source = Path(daemon_health.__file__).read_text()
    assert 'version != OPENCODE_VERSION' in source
    assert 'version == OPENCODE_VERSION' in source


def test_shipped_skill_example_matches_canonical_opencode_inventory() -> None:
    import yaml

    root = Path(__file__).resolve().parents[1]
    skill = (root / "plugins/cultivate/mimir_cultivate/defaults/skills/worklink-tool-pins/SKILL.md").read_text()
    example = yaml.safe_load(skill.split("```yaml\n", 1)[1].split("```", 1)[0])
    entry = next(row for row in example["tool_pins"] if row["name"] == "opencode")
    pin = next(pin for pin in default_tool_pins() if pin.name == "opencode")
    assert entry["pin"] == pin.pin == "2.5.1"
    assert entry["package"] == pin.package == "@opencode/cli"
    assert entry["smoke"] == pin.smoke == "opencode --version"
    assert "opencode-ai" not in skill
    assert "1.19.4" not in skill


def test_default_tool_pin_inventory_covers_distinct_executable_risk_surfaces() -> None:
    pins = {pin.name: pin for pin in default_tool_pins()}
    assert pins["opencode"].pin == "2.5.1"

    expected = {
        "chainlink", "mermaid-cli", "osv-scanner", "gogcli",
        "opencode", "codex", "feature-factory", "opencode2-feature-factory", "opencode-plugin-otel",
        "claude-code", "claude-code-feature-factory",
    }
    assert set(pins) == expected
    assert pins["chainlink"].category == "issue-cli"
    assert pins["mermaid-cli"].category == "renderer"
    assert pins["gogcli"].category == "integration-cli"
    assert pins["osv-scanner"].category == "security-scanner"
    assert pins["opencode"].category == "coding-cli"
    assert pins["opencode"].pin == OPENCODE_VERSION
    assert pins["claude-code"].pin == "2.1.326"
    assert pins["claude-code"].package == "@anthropic-ai/claude-code"
    assert pins["claude-code-feature-factory"].pin == FACTORY_VERSION
    assert pins["feature-factory"].pin == FACTORY_VERSION
    assert pins["opencode2-feature-factory"].pin == FACTORY_VERSION
    assert pins["opencode2-feature-factory"].category == "coding-plugin"
    assert pins["opencode-plugin-otel"].category == "coding-plugin"
    assert pins["opencode-plugin-otel"].pin == "2.1.0"
    assert pins["opencode-plugin-otel"].package == "@devtheops/opencode-plugin-otel"
    for pin in pins.values():
        assert pin.pin
        assert pin.smoke
        assert pin.source
        assert pin.install
        assert pin.risk


def test_worklink_docs_describe_current_tool_pin_inventory() -> None:
    root = Path(__file__).resolve().parents[1]
    docs = (root / "docs/internal/WORKLINK.md").read_text(encoding="utf-8")
    inventory_summary = docs.split(
        "The seed covers pinned external executables", 1
    )[1].split("Each entry records", 1)[0]

    for expected in (
        "chainlink",
        "mermaid-cli",
        "osv-scanner",
        "gogcli",
        "OpenCode CLI and plugins",
    ):
        assert expected in inventory_summary
    assert "Codex CLI" in inventory_summary

    tool_pins_example = docs.split("```yaml\ntool_pins:", 1)[1].split("```", 1)[0]
    assert "name: opencode" in tool_pins_example
    assert 'smoke: "opencode --version"' in tool_pins_example
    assert 'package: "@opencode/cli"' in tool_pins_example
    assert "name: codex" in tool_pins_example
    assert 'smoke: "codex --version"' in tool_pins_example
    assert 'package: "@openai/codex"' in tool_pins_example


def test_default_tool_pin_inventory_matches_shipped_installs() -> None:
    pins = {pin.name: pin for pin in default_tool_pins()}
    root = Path(__file__).resolve().parents[1]
    install_paths = (
        "Dockerfile",
        "plugins/cultivate/mimir_cultivate/docker/base.sh",
        "mimir/scaffold_docker.py",
        "mimir/skills/chainlink/dockerfile.fragment",
        "mimir/optional-skills/gmail-poller/dockerfile.fragment",
        "mimir/optional-skills/dependency-advisory-watch/dockerfile.fragment",
    )
    install_sources = {
        relpath: (root / relpath).read_text(encoding="utf-8")
        for relpath in install_paths
    }
    install_text = "\n".join(install_sources.values())

    assert f"--tag {pins['chainlink'].pin}" in install_text
    assert f"@mermaid-js/mermaid-cli@{pins['mermaid-cli'].pin}" in install_text
    assert f"github.com/steipete/gogcli/cmd/gog@{pins['gogcli'].pin}" in install_text
    assert pins["osv-scanner"].pin in install_text
    assert f"@opencode/cli@{pins['opencode'].pin}" in install_text
    assert f"@anthropic-ai/claude-code@{pins['claude-code'].pin}" in install_text
    assert '"claude-code-feature-factory@${FACTORY_VERSION}"' in install_text
    assert pins["codex"].source == "npm"
    assert pins["codex"].package == "@openai/codex"
    assert f"{pins['codex'].package}@{pins['codex'].pin}" in install_text
    assert pins["feature-factory"].pin == pins["opencode2-feature-factory"].pin
    dockerfile = install_sources["Dockerfile"]
    factory_arg = re.search(r"(?m)^ARG FACTORY_VERSION=([^\s]+)$", dockerfile)
    assert factory_arg is not None
    assert FACTORY_VERSION == pins["feature-factory"].pin == factory_arg.group(1)
    assert FACTORY_VERSION == "0.15.1"
    cultivate = install_sources["plugins/cultivate/mimir_cultivate/docker/base.sh"]
    assert cultivate.splitlines()[1] == f"# factory-version: {FACTORY_VERSION}"
    assert "feature-factory@${FACTORY_VERSION}" in cultivate
    assert "opencode2-feature-factory@${FACTORY_VERSION}" in cultivate
    try:
        version("mimir-cultivate")
    except PackageNotFoundError:
        with pytest.raises(PluginDiscoveryError, match=r"missing plugin\(s\): cultivate"):
            select_plugins(enable="cultivate")
        selected = ()
    else:
        selected = select_plugins(enable="cultivate")
        assert len(selected) == 1
        assert selected[0].name == "cultivate"
        fragment = cultivate_scripts(selected[0])["base.sh"]
        assert fragment.splitlines()[1] == f"# factory-version: {pins['feature-factory'].pin}"
        assert f"@opencode/cli@{pins['opencode'].pin}" in fragment
        for package in ("feature-factory", "opencode2-feature-factory"):
            assert f"{package}@${{FACTORY_VERSION}}" in fragment
    for mode in ("workspace", "pypi"):
        if selected:
            if mode == "pypi":
                with pytest.raises(ValueError, match="mimir cultivate setup"):
                    render_dockerfile([], mode=mode, plugins=selected)
            else:
                scaffold = render_dockerfile([], mode=mode, plugins=selected)
                assert f"ARG FACTORY_VERSION={pins['feature-factory'].pin}" in scaffold
                assert "COPY .mimir-scaffold/cultivate-docker/ /opt/cultivate-docker/" in scaffold
                assert 'FACTORY_VERSION="$FACTORY_VERSION" sh /opt/cultivate-docker/base.sh' in scaffold
        unselected = render_dockerfile([], mode=mode)
        assert "cultivate-docker" not in unselected
        assert "@opencode/cli@" not in unselected
        assert "feature-factory@" not in unselected
    assert f"{pins['opencode-plugin-otel'].package}@{pins['opencode-plugin-otel'].pin}" in install_text
    for retired in ("opencode-ai@", "opencode-feature-factory@", "opencode-project-memory@",
                    "opencode-openai-codex-auth@", "opencode-anthropic-auth@"):
        assert retired not in install_text


def test_factory_daemon_scaffold_and_fixture_pins_match_installs(tmp_path: Path) -> None:
    from mimir_cultivate.worklink.daemon_config import (
        daemon_configuration,
        resolve_daemon_credentials,
    )
    from tests.opencode_fixtures import seed_factory_install

    pins = {pin.name: pin.pin for pin in default_tool_pins()}
    assert pins["feature-factory"] == pins["opencode2-feature-factory"] == FACTORY_VERSION == "0.15.1"
    expected = {"package": f"opencode2-feature-factory@{FACTORY_VERSION}"}
    daemon = daemon_configuration({}, resolve_daemon_credentials({})).config
    assert daemon["plugins"][0] == expected
    # Creation and convergence use separate declarations; both must stay pinned.
    for existing in (None, '{"plugins": [{"package": "opencode2-feature-factory@0.13.0"}]}'):
        merged, _ = merge_opencode_config(existing)
        assert json.loads(merged)["plugins"][0] == expected
    entrypoint = seed_factory_install(tmp_path)
    for package in ("feature-factory", "opencode2-feature-factory"):
        manifest = json.loads((entrypoint.parents[2] / package / "package.json").read_text())
        assert manifest["version"] == pins[package]
        if package == "opencode2-feature-factory":
            assert manifest["dependencies"]["feature-factory"] == FACTORY_VERSION


def test_claude_setup_and_install_metadata_pins_match_inventory() -> None:
    from mimir_cultivate.setup import _agent_toolchain, _worklink_toolchain
    from mimir_cultivate.worklink.claude_factory_host import FACTORY_VERSION as CLAUDE_FACTORY_VERSION

    pins = {pin.name: pin.pin for pin in default_tool_pins()}
    assert pins["claude-code-feature-factory"] == CLAUDE_FACTORY_VERSION == FACTORY_VERSION == "0.15.1"
    assert _agent_toolchain() == {"packages": {"@anthropic-ai/claude-code": pins["claude-code"]}}
    assert _worklink_toolchain() == {"host": "claude_code", "packages": {
        "@anthropic-ai/claude-code": pins["claude-code"],
        "claude-code-feature-factory": FACTORY_VERSION,
        "feature-factory": FACTORY_VERSION,
    }}
    root = Path(__file__).resolve().parents[1]
    fragment = (root / "plugins/cultivate/mimir_cultivate/docker/base.sh").read_text()
    assert re.findall(r"@anthropic-ai/claude-code@([\d.]+)", fragment) == [pins["claude-code"]] * 2
    for package in ("claude-code-feature-factory", "claude-code-feature-factory/vendor/feature-factory"):
        name = package.rsplit("/", 1)[-1]
        assert f'["{package}", "{name}", "{FACTORY_VERSION}"]' in fragment
