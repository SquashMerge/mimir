"""Capture the pinned OpenCode API and generated Worklink plugin configuration."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import runpy
import sys
import time

from mimir_cultivate.worklink.daemon_config import daemon_configuration, resolve_daemon_credentials

HERE = Path(__file__).resolve().parent
HISTORICAL = HERE.parent / "opencode_2_3_0"


def registration(probe, binary, config):
    wanted = {"feature-factory", "devtheops.otel"}
    with probe["server"](binary, configuration=config) as (request, _, result, _):
        def rows(name):
            response = request(f"/api/{name}")
            assert response["status"] == 200, response
            return json.loads(response["body"])["data"]

        for _ in range(150):
            plugins = [row for row in rows("plugin") if row["id"] in wanted]
            active = {row["id"] for row in plugins
                      if row["state"]["status"] == "active" and row["features"]["server"]}
            if active == wanted:
                break
            time.sleep(.2)
        else:
            raise AssertionError(plugins)
        captured = {
            "active": {row["id"]: row["source"]["target"] for row in sorted(plugins, key=lambda p: p["id"])},
            "agents": sorted(a["id"] for a in rows("agent")),
            "skills": sorted(s["id"] for s in rows("skill")),
            "commands": sorted(c["name"] for c in rows("command")),
            "mcp_servers": sorted(row["id"] for row in rows("mcp")),
        }
    return {**captured, "server_awaited": result["server_awaited"], "server_exit": result["server_exit"]}


def capture(binary: Path, factory: Path, scratch: Path) -> None:
    probe = runpy.run_path(str(HISTORICAL / "probe.py"))
    probe["capture_api"].__globals__.update(VERSION="2.5.1", ROOT=scratch, SCRATCH_ROOT=scratch)
    probe["capture_api"](binary)

    def load(name):
        return json.loads((scratch / name).read_text())

    def write(name, value):
        (HERE / name).write_text(json.dumps(value, indent=2) + "\n")

    wire = load("probe-result.json")
    wire["responses"] = {k: v for k, v in wire["responses"].items() if k not in {"/health", "/api/config"}}
    write("probe-result.json", json.loads(json.dumps(wire).replace(str(scratch), "/fixture")))
    write("auth-import-result.json", load("auth-import-result.json"))

    compare = runpy.run_path(str(HISTORICAL / "compare-contract.py"))
    previous = json.loads((HISTORICAL / "openapi.json").read_text())
    old, new = compare["contract"](previous), compare["contract"](load("openapi.json"))
    selected = [name for name in new["schemas"] if name.startswith(("Session.Inbox.", "Credential."))]
    raw = binary.read_bytes()
    stale = re.search(rb"\w+=\(\w+,\w+,\w+=\w+\(5\)\)=>\w+\.expires!==0&&\w+\.expires<=\w+\+\w+\(\w+\)", raw)
    assert stale is not None
    resolve = re.search(rb"if\(!\w+\|\|!" + stale.group().split(b"=", 1)[0] + rb"\([^;]+;return yield\*[^}]+", raw)
    assert resolve is not None
    write("contract-review.json", {
        "binary_version": "2.5.1",
        "binary_sha256": hashlib.sha256(raw).hexdigest(),
        "openapi_sha256": hashlib.sha256((scratch / "openapi.json").read_bytes()).hexdigest(),
        "operations_checked": sorted(new["operations"]),
        "schemas_checked": len(new["schemas"]),
        "changed_paths": [d["path"] for d in compare["differences"](old, new)],
        "schemas": {name: new["schemas"][name] for name in sorted(selected)},
        "oauth_stale": {"offset": stale.start(), "source": stale.group().decode()},
        "oauth_resolve": {"offset": resolve.start(), "source": resolve.group().decode()},
    })

    config = daemon_configuration({}, resolve_daemon_credentials({})).config
    # This historical capture verifies the published packages, including a
    # strict policy for their package names; local Worklink hooks have their own tests.
    config["plugins"] = [entry for entry in config["plugins"] if not entry["package"].startswith("file:")]
    production = registration(probe, binary, config)
    policy = [{"action": "plugin.use", "resource": resource, "effect": effect}
              for resource, effect in [
                  ("*", "deny"), ("opencode2-feature-factory", "allow"),
                  ("@devtheops/opencode-plugin-otel", "allow"),
              ]]
    strict = registration(probe, binary, {**config, "policies": policy})
    assert production["active"] == strict["active"]
    metadata = json.loads((factory / "package.json").read_text())
    write("factory-result.json", {
        "binary_version": "2.5.1", "config_plugins": config["plugins"],
        "package": {k: metadata[k] for k in ("name", "version", "engines", "dependencies", "peerDependencies")},
        **production, "strict_policy": policy, "strict_active": strict["active"],
        "strict_server_awaited": strict["server_awaited"],
    })


if __name__ == "__main__":
    capture(*(Path(arg).resolve() for arg in sys.argv[1:]))
