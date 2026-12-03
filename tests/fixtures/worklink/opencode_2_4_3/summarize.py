"""Retain the small, credential-free compatibility evidence from probe.py.

Usage: uv run python tests/fixtures/worklink/opencode_2_4_3/summarize.py SCRATCH BINARY
The large, unmodified OpenAPI document stays in SCRATCH.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import runpy
import sys

ROOT = Path(__file__).resolve().parent


def summarize(scratch: Path, binary: Path) -> None:
    def load(name):
        return json.loads((scratch / name).read_text())

    def write(name, value):
        (ROOT / name).write_text(json.dumps(value, indent=2) + "\n")

    compare = runpy.run_path(str(ROOT.parent / "opencode_2_3_0/compare-contract.py"))
    previous = json.loads((ROOT.parent / "opencode_2_3_0/openapi.json").read_text())
    current = load("openapi.json")
    old, new = compare["contract"](previous), compare["contract"](current)
    selected = [name for name in new["schemas"]
                if name.startswith("Session.Inbox.") or name.startswith("Credential.")]
    raw = binary.read_bytes()
    stale = re.search(rb"\w+=\(c,s,m=\w+\(5\)\)=>c\.expires!==0&&c\.expires<=s\+\w+\(m\)", raw)
    assert stale is not None
    resolve = re.search(rb"if\(!\w+\|\|!" + stale.group().split(b"=", 1)[0] + rb"\([^;]+;return yield\*[^}]+", raw)
    assert resolve is not None
    write("contract-review.json", {
        "binary_version": "2.4.3",
        "binary_sha256": hashlib.sha256(raw).hexdigest(),
        "openapi_sha256": hashlib.sha256((scratch / "openapi.json").read_bytes()).hexdigest(),
        "operations_checked": sorted(new["operations"]),
        "schemas_checked": len(new["schemas"]),
        "changed_paths": [d["path"] for d in compare["differences"](old, new)],
        "schemas": {name: new["schemas"][name] for name in sorted(selected)},
        "oauth_stale": {"offset": stale.start(), "source": stale.group().decode()},
        "oauth_resolve": {"offset": resolve.start(), "source": resolve.group().decode()},
    })
    probe = load("probe-result.json")
    # Retain observed wire bytes, except the unrelated HTML/config pages.
    probe["responses"] = {k: v for k, v in probe["responses"].items()
                          if k not in {"/health", "/api/config"}}
    write("probe-result.json", probe)
    write("auth-import-result.json", load("auth-import-result.json"))
    factory = load("factory-result.json")
    write("factory-result.json", {
        "binary_version": factory["binary_version"], "server_awaited": factory["server_awaited"],
        "server_exit": factory["server_exit"], "package": factory["package"],
        "active": [p["id"] for p in factory["plugins"]
                   if p["id"] == "feature-factory" and p["state"]["status"] == "active"],
        "agents": [a["id"] for a in factory["agents"]],
        "skills": factory["skills"], "commands": factory["commands"],
    })


if __name__ == "__main__":
    summarize(Path(sys.argv[1]), Path(sys.argv[2]))
