"""Capture an offline 0.14.3 -> 0.15.0 upgrade with published packages."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from mimir_cultivate.worklink.backends.feature_factory import FeatureFactoryBackend


def capture(root: Path, old_cli: Path, new_cli: Path, *, old_version: str = "0.14.3") -> dict:
    repo, home = root / "repo", root / "home"
    repo.mkdir()
    home.mkdir()
    env = {
        "HOME": str(home), "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
        "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_NAME": "Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
        "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
    }

    def run(command):
        result = subprocess.run(command, cwd=repo, env=env, capture_output=True, timeout=30)
        if result.returncode:
            raise RuntimeError(f"{command}: {result.stderr.decode()}")
        return result

    run(["git", "init", "-b", "main"])
    (repo / ".gitignore").write_text(".factory/\n.factory-sandboxes/\n")
    (repo / "README.md").write_text("Upgrade fixture\n")
    run(["git", "add", "."])
    run(["git", "commit", "-m", "Seed offline factory fixture"])
    assert json.loads((old_cli.parent.parent / "package.json").read_text())["version"] == old_version

    # Use the controller's real launcher admission, argv and status parser, with
    # only subprocess environment replaced by the isolated scratch environment.
    backend = FeatureFactoryBackend(runner=lambda args, **kwargs: run(args))
    old_owner, new_owner = "ses_fixture_old", "ses_fixture_new"
    captures = {}
    for stage in ("story", "brief", "slice"):
        run_id = f"upgrade-{stage}"
        sandbox = repo / ".factory-sandboxes" / run_id
        plane = sandbox / ".factory" / run_id

        def control(cli, command, *args, worktree=sandbox):
            return json.loads(run(["node", str(cli), command, run_id, *args,
                                   "--repo", str(worktree), "--json"]).stdout)

        control(old_cli, "init", "--pr-base", "main", "--mode", "autonomous",
                "--publishing-identity", "fixture-bot", worktree=repo)
        control(old_cli, "lock", "claim", "--session", old_owner)
        (plane / "artifacts").mkdir(exist_ok=True)
        (plane / "artifacts/story.md").write_text("# Upgrade fixture\n")
        control(old_cli, "gate", "story", "pending", "--artifact", "artifacts/story.md")
        if stage != "story":
            control(old_cli, "gate", "story", "approved")
            (plane / "plan").mkdir(exist_ok=True)
            (plane / "plan/slices.json").write_text(json.dumps({"slices": [{
                "id": "docs", "stack": "other", "paths": ["README.md"], "test_plan": [],
            }]}))
            control(old_cli, "gate", "brief", "pending", "--artifact", "plan/slices.json")
            if stage == "slice":
                control(old_cli, "gate", "brief", "approved")
                control(old_cli, "slices-seed")
        control(old_cli, "terminal", "needs-human", "--reason", f"Paused at {stage}")
        control(old_cli, "snapshot", worktree=repo)
        control(old_cli, "lock", "release", "--session", old_owner)
        manifest = json.loads((plane / "run.json").read_text())
        old_status = control(old_cli, "status")

        require = {"sandbox": sandbox, "launcher": new_cli}
        parked = backend.status(run_id, **require)
        assert parked.valid and parked.is_parked and parked.park_snapshot and parked.lock == "absent"
        assert control(new_cli, "status") == old_status
        backend.lock(run_id, "claim", session=new_owner, **require)
        claimed = backend.status(run_id, **require)
        assert claimed.lock == "fresh" and claimed.lock_session == new_owner
        assert claimed.park_snapshot == parked.park_snapshot
        decision = control(new_cli, "decide", "--session", new_owner, "--text", "Continue the existing run.")
        recorded = decision["operator_decision"]
        artifact = (plane / recorded["artifact"]).read_bytes()
        assert b"Continue the existing run." in artifact
        assert recorded["digest"] == f"sha256:{hashlib.sha256(artifact).hexdigest()}"
        decided = control(new_cli, "status")
        assert decided["status"] == "needs-human" and decided["operator_decision"] == recorded
        assert decided["park_snapshot"] is None
        published = control(new_cli, "snapshot", worktree=repo)
        assert backend.status(run_id, **require).park_snapshot == parked.park_snapshot
        resumed = backend.resume(run_id, session=new_owner, **require)
        assert resumed.status == "running" and resumed.lock_session == new_owner
        assert resumed.next == parked.next and resumed.terminal_result == parked.terminal_result
        assert resumed.gates == parked.gates and resumed.slices == parked.slices
        assert (plane / "WORKFLOW.md").read_bytes() == (new_cli.parent.parent / "WORKFLOW.md").read_bytes()
        updated = json.loads((plane / "run.json").read_text())
        assert updated.pop("operator_decision") == recorded
        assert updated == {**manifest, "status": "running", "updated_at": updated["updated_at"]}
        captures[stage] = {
            "manifest": manifest, "status": old_status,
            "decision": decision, "snapshot": published,
            "resumed": control(new_cli, "status"),
        }
    # Normalize the temporary repository prefix only.
    return json.loads(json.dumps(captures).replace(str(repo), "/fixture/repo"))


if __name__ == "__main__":
    old, new, scratch = (Path(arg).resolve() for arg in sys.argv[1:])
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        print(json.dumps(capture(Path(tmp), old, new), indent=2))
