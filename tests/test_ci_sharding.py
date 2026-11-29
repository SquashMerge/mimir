"""Executable contracts for the sharded workflow and its fail-closed aggregates."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import xml.etree.ElementTree as ET

import pytest
import yaml

from scripts import ci_shard_parity as ci


ROOT = Path(__file__).resolve().parents[1]


def _jobs() -> dict:
    return yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text())["jobs"]


@pytest.mark.parametrize("leg,aggregate,core", [
    ("shadow", "pytest-312", "pytest-core"),
    ("enforced", "pytest-enforced", "pytest-enforced-core"),
])
def test_sharded_workflow_preserves_selection_and_aggregate_contract(leg, aggregate, core) -> None:
    jobs = _jobs()
    shard_id = f"pytest-cultivate-{leg}"
    shard, gate = jobs[shard_id], jobs[aggregate]
    assert shard["needs"] == jobs[core]["needs"] == "skill-conformance"
    assert gate["needs"] == [core, shard_id]
    assert gate["if"] == "${{ always() }}"
    assert gate.get("name", aggregate) == {
        "shadow": "pytest (3.12)", "enforced": "pytest-enforced",
    }[leg]
    assert gate["env"] == {"CORE_JOB": core, "SHARD_JOB": shard_id, "CULTIVATE_LEG": leg}
    assert not gate.get("continue-on-error")
    assert shard["strategy"] == {"fail-fast": False, "matrix": {"shard": [1, 2, 3, 4]}}
    assert shard["env"]["UV_PYTHON"] == "3.12"
    assert shard["env"]["MIMIR_PLUGINS"] == "cultivate"
    assert shard["env"]["MIMIR_REQUIRE_OPENCODE_RESUME"] == "1"
    assert shard["env"]["CULTIVATE_LEG"] == leg
    assert "MIMIR_MODEL_SPEC" not in shard["env"]
    if leg == "enforced":
        assert shard["env"]["MIMIR_ACCESS_CONTROL_ENFORCED"] == "1"
        assert jobs[core]["env"]["MIMIR_ACCESS_CONTROL_ENFORCED"] == "1"
    else:
        assert "MIMIR_ACCESS_CONTROL_ENFORCED" not in shard["env"]
    steps = shard["steps"]
    run = next(step for step in steps if step.get("name") == "Run selected Cultivate shard")
    assert 'if [ "$CULTIVATE_LEG" = shadow ]; then\n  unset MIMIR_ACCESS_CONTROL_ENFORCED\nfi' in run["run"]
    assert "python -m pytest" in run["run"]
    assert "-p scripts.ci_shard_parity" in run["run"]
    assert "tests plugins/cultivate/tests" in run["run"]
    assert "--ci-shard ${{ matrix.shard }} --ci-shards 4" in run["run"]
    assert '--ci-shard-manifests "$RUNNER_TEMP/shard-manifests"' in run["run"]
    assert '--basetemp "$PYTEST_EVIDENCE_ROOT/cultivate-$CULTIVATE_LEG-${{ matrix.shard }}"' in run["run"]
    assert "uv run --locked --all-packages --extra dev --extra bench" in run["run"]
    assert not run.get("if")
    assert not run.get("continue-on-error")
    install = next(step for step in steps if step.get("run") == "npm install --global opencode-ai@1.19.4")
    assert not install.get("if")
    assert steps.index(install) < steps.index(run)
    for step in jobs[core]["steps"]:
        assert "Run selected Cultivate" not in step.get("name", "")
    upload = next(step for step in steps if step.get("name") == "Upload shard collection manifests")
    assert upload["with"]["if-no-files-found"] == "error"
    assert upload["with"]["overwrite"] is True
    assert "${{ matrix.shard }}" in upload["with"]["name"]
    assert "${{ env.CULTIVATE_LEG }}" in upload["with"]["name"]
    gate_steps = gate["steps"]
    guard = next(step for step in gate_steps if step.get("name") == "Require every core and shard job to succeed")
    assert guard["env"]["NEEDS_JSON"] == "${{ toJSON(needs) }}"
    assert guard["run"] == 'python3 scripts/ci_shard_parity.py needs --core-job "$CORE_JOB" --shard-job "$SHARD_JOB"'
    download = next(step for step in gate_steps if step.get("uses", "").startswith("actions/download-artifact@"))
    assert download["with"] == {
        "pattern": "cultivate-parity-${{ env.CULTIVATE_LEG }}-*-${{ github.run_id }}",
        "path": "shard-manifests", "merge-multiple": True,
    }
    parity = gate_steps[-1]
    assert parity["run"] == "python3 scripts/ci_shard_parity.py parity shard-manifests --shards 4"
    assert gate_steps.index(guard) < gate_steps.index(download) < gate_steps.index(parity)
    assert all(not step.get("continue-on-error") and not step.get("if") for step in gate_steps)


def _manifests(directory: Path) -> list[str]:
    # Enough independent files to populate every shard, including parameters.
    full = sorted(f"tests/test_{i}.py::test_case[{param}]" for i in range(40) for param in range(2))
    for shard in range(1, 5):
        data = {"shard": shard, "shards": 4, "full": full,
                "selected": [nodeid for nodeid in full if ci.shard_for(nodeid, 4) == shard]}
        for worker in ("gw0", "gw1"):
            (directory / f"shard-{shard}-{worker}.json").write_text(json.dumps(data))
    return full


def test_exact_id_parity_accepts_identical_workers(tmp_path) -> None:
    full = _manifests(tmp_path)
    total, counts = ci.check_parity(tmp_path, 4)
    assert total == len(full)
    assert sum(counts) == total
    for nodeid in full:
        assert ci.shard_for(nodeid, 4) == ci.shard_for(nodeid.split("::")[0] + "::another_test", 4)
    result = subprocess.run(
        [sys.executable, "-S", str(ROOT / "scripts/ci_shard_parity.py"), "parity", str(tmp_path), "--shards", "4"],
        env={**os.environ, "GITHUB_STEP_SUMMARY": str(tmp_path / "summary")},
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "80 unique test IDs" in (tmp_path / "summary").read_text()


def test_parity_rejects_missing_manifest_when_missing_shard_would_be_empty(tmp_path) -> None:
    # Isolate manifest presence from union and empty-selection checks: every
    # collected ID belongs to a present shard, and each present shard is nonempty.
    candidates = [f"tests/test_{index}.py::test_case" for index in range(40)]
    full = sorted(
        next(nodeid for nodeid in candidates if ci.shard_for(nodeid, 4) == shard)
        for shard in (1, 2, 3)
    )
    selections = {
        shard: [nodeid for nodeid in full if ci.shard_for(nodeid, 4) == shard]
        for shard in (1, 2, 3)
    }
    assert all(selections.values())
    assert all(ci.shard_for(nodeid, 4) != 4 for nodeid in full)
    assert sorted(nodeid for selected in selections.values() for nodeid in selected) == full
    for shard, selected in selections.items():
        (tmp_path / f"shard-{shard}-gw0.json").write_text(json.dumps({
            "shard": shard, "shards": 4, "full": full, "selected": selected,
        }))

    with pytest.raises(ValueError, match="missing shard manifests"):
        ci.check_parity(tmp_path, 4)


@pytest.mark.parametrize("damage", [
    "dropped-shard", "missing-id", "duplicate-id", "count-preserving-substitution",
    "full-drift", "worker-drift", "bad-index", "bad-count", "empty-full", "duplicate-full",
    "wrong-partition",
])
def test_parity_fails_closed(tmp_path, damage) -> None:
    _manifests(tmp_path)
    for path in sorted(tmp_path.glob("*.json")):
        data = json.loads(path.read_text())
        if damage == "dropped-shard" and data["shard"] == 4:
            path.unlink()
            continue
        if damage == "missing-id" and data["shard"] == 4:
            data["selected"].pop()
        elif damage == "duplicate-id" and data["shard"] == 4:
            data["selected"].append(data["selected"][0])
        elif damage == "count-preserving-substitution" and data["shard"] == 4:
            data["selected"][-1] = data["selected"][0]
        elif damage == "full-drift" and data["shard"] == 4:
            data["full"].pop()
        elif damage == "worker-drift" and path.name == "shard-4-gw0.json":
            data["selected"].pop()
        elif damage == "bad-index":
            data["shard"] = 0
        elif damage == "bad-count":
            data["shards"] = 3
        elif damage == "empty-full":
            data["full"] = data["selected"] = []
        elif damage == "duplicate-full":
            data["full"].append(data["full"][0])
            if ci.shard_for(data["full"][0], 4) == data["shard"]:
                data["selected"].append(data["full"][0])
        elif damage == "wrong-partition":
            # Preserve the exact union but rotate the file partitions.
            data["selected"] = [
                nodeid for nodeid in data["full"]
                if ci.shard_for(nodeid, 4) == data["shard"] % 4 + 1
            ]
        path.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        ci.check_parity(tmp_path, 4)


@pytest.mark.parametrize("status", ["failure", "cancelled", "skipped", None, ""])
@pytest.mark.parametrize("job", ["core", "shards"])
def test_aggregate_rejects_every_non_success(status, job) -> None:
    needs = {"core": {"result": "success"}, "shards": {"result": "success"}}
    ci.check_needs(needs, "core", "shards")
    needs[job]["result"] = status
    with pytest.raises(ValueError, match="must succeed"):
        ci.check_needs(needs, "core", "shards")


@pytest.mark.parametrize("needs", [{}, {"core": {"result": "success"}},
                                  {"core": {"result": "success"}, "wrong": {"result": "success"}}])
def test_aggregate_rejects_missing_dependencies(needs) -> None:
    with pytest.raises(ValueError, match="prerequisite"):
        ci.check_needs(needs, "core", "shards")


@pytest.mark.parametrize("status,code", [("success", 0), ("failure", 1), ("cancelled", 1), ("skipped", 1)])
def test_stdlib_only_aggregate_cli(status, code) -> None:
    result = subprocess.run(
        [sys.executable, "-S", str(ROOT / "scripts/ci_shard_parity.py"), "needs",
         "--core-job", "core", "--shard-job", "shards"],
        env={**os.environ, "NEEDS_JSON": json.dumps({
            "core": {"result": "success"}, "shards": {"result": status},
        })},
        capture_output=True, text=True,
    )
    assert result.returncode == code, result.stderr


def test_worker_manifest_is_written_after_other_selection_hooks(tmp_path) -> None:
    registered = []
    options = {"--ci-shard": 1, "--ci-shards": 4, "--ci-shard-manifests": tmp_path}
    config = SimpleNamespace(
        getoption=options.__getitem__,
        pluginmanager=SimpleNamespace(register=lambda plugin, name: registered.append(plugin)),
        hook=SimpleNamespace(pytest_deselected=lambda items: None),
        workerinput={"workerid": "gw7"},
    )
    ci.pytest_configure(config)
    items = [SimpleNamespace(nodeid=f"tests/test_{index}.py::test_case") for index in range(40)]
    hook = registered[0].pytest_collection_modifyitems(None, config, items)
    next(hook)
    # Simulate another hook deselecting an item before the outer wrapper resumes.
    items.pop()
    full = sorted(item.nodeid for item in items)
    with pytest.raises(StopIteration):
        hook.send(None)
    manifest = json.loads((tmp_path / "shard-1-gw7.json").read_text())
    assert manifest["full"] == full
    assert manifest["selected"] == sorted(item.nodeid for item in items)
    assert manifest["selected"] == [nodeid for nodeid in full if ci.shard_for(nodeid, 4) == 1]


@pytest.mark.parametrize("guard,alternative,probe", [
    ('if set(needs) != {core_job, shard_job}:', 'if False:', "needs-keys"),
    ('if any(job.get("result") != "success" for job in needs.values()):',
     'if False:', "needs-status"),
    ('or manifest["shards"] != shards:', ':', "bad-count"),
    ('if collected != full:', 'if False:', "full-drift"),
    ('if shard in selections and selections[shard] != selected:',
     'if False:', "worker-drift"),
    ('if not full or len(full) != len(set(full)):', 'if not full:', "duplicate-full"),
    ('if Counter(combined) != Counter(full):', 'if False:', "count-preserving-substitution"),
    ('if not selected or any(shard_for(nodeid, shards) != shard for nodeid in selected):',
     'if not selected:', "wrong-partition"),
])
def test_fail_closed_guard_mutations_are_detected(tmp_path, monkeypatch, guard, alternative, probe) -> None:
    # Compile one permissive mutation in isolation, run its existing negative
    # acceptance test, and require that test to FAIL. Never alter the on-disk
    # guard; monkeypatch restores the live function after each probe.
    source = (ROOT / "scripts/ci_shard_parity.py").read_text()
    assert source.count(guard) == 1
    namespace = {"__name__": "ci_shard_mutant"}
    exec(compile(source.replace(guard, alternative), "<ci-shard-mutant>", "exec"), namespace)
    function = "check_needs" if probe.startswith("needs-") else "check_parity"
    monkeypatch.setattr(ci, function, namespace[function])
    with pytest.raises(pytest.fail.Exception, match="DID NOT RAISE"):
        if probe == "needs-keys":
            test_aggregate_rejects_missing_dependencies({"core": {"result": "success"}})
        elif probe == "needs-status":
            test_aggregate_rejects_every_non_success("skipped", "shards")
        else:
            test_parity_fails_closed(tmp_path, probe)


def test_real_pytest_partition_records_full_and_executed_ids(tmp_path) -> None:
    suite = tmp_path / "suite"
    suite.mkdir()
    for index in range(40):
        (suite / f"test_{index}.py").write_text(
            "import pytest\n"
            "@pytest.mark.parametrize('value', [0, 1])\n"
            "def test_case(value):\n"
            "    assert value in (0, 1)\n"
        )
    manifests = tmp_path / "manifests"
    for shard in range(1, 5):
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-o", "addopts=", "-q",
             "-p", "scripts.ci_shard_parity", "--ci-shard", str(shard), "--ci-shards", "4",
             "--ci-shard-manifests", str(manifests), "--rootdir", str(suite), str(suite),
             "--junitxml", str(tmp_path / f"shard-{shard}.xml")],
            cwd=ROOT, env={**os.environ, "PYTEST_ADDOPTS": "", "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"},
            capture_output=True, text=True, timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        manifest = json.loads((manifests / f"shard-{shard}-master.json").read_text())
        cases = list(ET.parse(tmp_path / f"shard-{shard}.xml").iter("testcase"))
        assert sorted(f"{case.get('classname')}.py::{case.get('name')}" for case in cases) == manifest["selected"]
    assert ci.check_parity(manifests, 4)[0] == 80
