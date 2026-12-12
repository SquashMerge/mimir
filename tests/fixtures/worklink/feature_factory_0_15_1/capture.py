"""Use the published factory CLIs against disposable offline repositories."""
from __future__ import annotations

import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent


def capture_step5(root: Path, cli: Path, outcome: str, *, previous: Path | None = None) -> dict:
    repo = root / "repo"
    repo.mkdir()
    env = {
        "HOME": str(root), "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
        "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_NAME": "Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
        "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
    }

    def run(args, cwd=repo, *, check=True):
        process = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True, timeout=30)
        if check and process.returncode:
            raise RuntimeError(f"{args}: {process.stderr}")
        return process

    run_id = "step5"
    sandbox = repo / ".factory-sandboxes" / run_id
    plane = sandbox / ".factory" / run_id
    selected_cli = previous or cli

    def control(*args, cwd=sandbox, check=True):
        result = run(["node", str(selected_cli), args[0], run_id, *args[1:], "--repo", str(cwd), "--json"],
                     cwd, check=check)
        if check:
            return json.loads(result.stdout)
        return {"exit": result.returncode, "stderr": result.stderr, "output": json.loads(result.stdout or "null")}

    run(["git", "init", "-b", "main"])
    run(["git", "remote", "add", "origin", str(repo)])
    (repo / ".gitignore").write_text(".factory/\n.factory-sandboxes/\n")
    (repo / "README.md").write_text("Base\n")
    marker = root / "verify-count"
    command = f'printf x >> "{marker}"; '
    command += {
        "green": "exit 0", "red": "exit 1", "ci_unavailable": "exit 75",
        "timeout": "exec node -e 'setTimeout(() => {}, 5000)'",
    }[outcome]
    config = {"resolve": "true", "verify": command, "verify_scope": "integration",
              "verify_unavailable_exit": 75, "verify_timeout_ms": 500}
    (repo / ".factory.json").write_text(json.dumps(config))
    run(["git", "add", "."])
    run(["git", "commit", "-m", "Seed offline factory verification fixture"])
    control("init", "--pr-base", "main", "--mode", "autonomous", "--publishing-identity", "fixture-bot", cwd=repo)
    owner = "ses_fixture"
    control("lock", "claim", "--session", owner)
    (plane / "plan/slices.json").write_text(json.dumps({"slices": [{
        "id": "docs", "stack": "other", "paths": ["README.md"], "test_plan": ["git --version"],
    }]}))
    for gate in ("story", "brief"):
        control("gate", gate, "pending")
        control("gate", gate, "approved")
    control("slices-seed")
    run(["git", "switch", "-c", "slice"], sandbox)
    (sandbox / "README.md").write_text("Slice\n")
    run(["git", "commit", "-am", "Build slice"], sandbox)
    slice_head = run(["git", "rev-parse", "HEAD"], sandbox).stdout.strip()
    base = control("slice", "docs", "running", "--worktree", ".", "--branch", "slice")["base_ref"]
    control("observe", "docs", "--worktree", ".", "--base", base, "--attempt", "1", "--test-cmd", "git --version")
    (plane / "reviews/docs.json").write_text(json.dumps({
        "subject": "docs", "reviewer": "work-reviewer", "verdict": "APPROVE", "attempt": 1,
        "reviewed_commit": slice_head, "findings": [], "required_fixes": [], "checked_against": ["brief"],
    }))
    control("slice", "docs", "review", "--review-ref", "reviews/docs.json", "--evidence-ref", "evidence/docs.json")
    branch = f"feature/{run_id}"
    run(["git", "switch", branch], sandbox)
    run(["git", "merge", "--no-ff", "slice", "-m", "Merge last slice"], sandbox)
    merge_commit = run(["git", "rev-parse", "HEAD"], sandbox).stdout.strip()
    for _ in range(2):  # Initial record and idempotent replay.
        control("slice", "docs", "merged", "--merge-commit", merge_commit)
        if previous:
            assert marker.read_text() == "x"
        else:
            assert not marker.exists()
            assert not (plane / "evidence/test-verifier.json").exists()
    after_merge = control("status")
    assert after_merge["slices"][0]["status"] == "merged"

    (sandbox / "acceptance.md").write_text("Step 5 acceptance changes\n")
    run(["git", "add", "acceptance.md"], sandbox)
    run(["git", "commit", "-m", "Record acceptance coverage"], sandbox)
    head = run(["git", "rev-parse", "HEAD"], sandbox).stdout.strip()
    decision = None
    parked = None
    gate_refusal = None
    if previous:
        control("observe", "test-verifier", "--worktree", ".", "--base", base, "--test-cmd", "git --version")
        control("gate", "pre_pr", "pending")
        control("terminal", "needs-human", "--reason", "Park for the upgrade")
        control("snapshot", cwd=repo)
        control("lock", "release", "--session", owner)
        parked = control("status")
        assert parked["next"] == "gate:pre_pr" and parked["park_snapshot"]
        selected_cli = cli
        assert control("status") == parked
        new_owner = "ses_fixture_new"
        control("lock", "claim", "--session", new_owner)
        decision = control("decide", "--session", new_owner, "--text", "Refresh Step 5 before approving.")
        control("snapshot", cwd=repo)
        control("resume", "--session", new_owner)
        gate_refusal = control("gate", "pre_pr", "approved", check=False)
        assert "records no passing configured verify" in gate_refusal["stderr"]

    observed = control("observe", "test-verifier", "--worktree", ".", "--base", base,
                       "--test-cmd", "git --version", check=False)
    assert marker.read_text() == ("xx" if previous else "x")
    evidence = json.loads((plane / "evidence/test-verifier.json").read_text())
    assert evidence["commit"] == head != merge_commit
    assert evidence["repository_verify"]["exit"] == {
        "green": 0, "red": 1, "ci_unavailable": 75, "timeout": None,
    }[outcome]
    evidence = {key: evidence[key] for key in (
        "run_id", "subject", "attempt", "branch", "worktree", "commit", "status", "observed_by",
        "diff_observed", "worktree_clean", "review_ready", "tests", "repository_verify",
    )}
    manifest = json.loads((plane / "run.json").read_text())
    result = {"config": config, "merge_commit": merge_commit, "head": head,
              "merge_verify_runs": int(previous is not None), "step5_verify_runs": 1,
              "evidence": evidence, "manifest": {key: manifest[key] for key in ("run_id", "branch", "worktree")},
              "observation": observed}
    if outcome == "green":
        assert observed["exit"] == 0 and evidence["review_ready"]
        control("gate", "pre_pr", "pending")
        control("gate", "pre_pr", "approved")
        result["pr"] = control("pr", "--url", "https://example.invalid/pull/1")
        if previous:
            result.update(parked=parked, decision=decision, gate_refusal=gate_refusal)
    else:
        remediation = control("remediate", "--finding", "evidence/test-verifier.json", "--path", "README.md",
                              "--reason", "Repository verify failed", "--session", owner, check=False)
        result["remediation"] = remediation
        if outcome == "red":
            assert observed["exit"] == remediation["exit"] == 0 and not evidence["review_ready"]
        else:
            assert observed["exit"] != 0 and remediation["exit"] != 0
            assert "was unavailable for test-verifier attempt 1" in observed["stderr"]
    return json.loads(json.dumps(result).replace(str(root), "/fixture"))


def main(old: Path, new: Path, scratch: Path) -> None:
    def write(name, data):
        (HERE / name).write_text(json.dumps(data, indent=2) + "\n")

    resume = runpy.run_path(str(HERE.parent / "feature_factory_0_14_3/capture.py"))["capture"]
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        write("resume.json", resume(Path(tmp), old, new, old_version="0.15.0"))
    outcomes = {}
    for outcome in ("green", "red", "ci_unavailable", "timeout"):
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            outcomes[outcome] = capture_step5(Path(tmp), new, outcome)
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        outcomes["upgrade_pre_pr"] = capture_step5(Path(tmp), new, "green", previous=old)
    write("step5.json", outcomes)


if __name__ == "__main__":
    main(*(Path(arg).resolve() for arg in sys.argv[1:]))
