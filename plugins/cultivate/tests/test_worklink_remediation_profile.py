from __future__ import annotations

import os
import subprocess
import sys

import pytest

from mimir_cultivate.worklink.remediation_profile import open_null
from scripts.run_pr_remediation_acceptance import DAEMON, POLLER, PYTEST, RECOVERY, ROOT, SAFE_GIT


@pytest.mark.remediation_real_profile
@pytest.mark.real_worklink_identities
def test_actual_profile_compatibility_probe():
    env = dict(os.environ)
    env.pop("MIMIR_REMEDIATION_EVIDENCE", None)
    result = subprocess.run(
        [sys.executable, "-m", "scripts.probe_pr_remediation_profile"],
        cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=270, check=False,
    )
    assert result.returncode == 0, result.stdout
    for selector in (SAFE_GIT, POLLER, DAEMON, RECOVERY):
        assert "+ " + " ".join((*PYTEST, selector)) in result.stdout
    assert "null read/write and DEVNULL subprocess" in result.stdout


@pytest.mark.remediation_real_profile
@pytest.mark.parametrize("kind", ["regular"])
def test_device_validation(tmp_path, kind):
    (tmp_path / "null").write_bytes(b"fixture")
    dev = os.open(tmp_path, os.O_PATH | os.O_DIRECTORY)
    try:
        with pytest.raises(ValueError, match="requires /dev/null character device 1:3"):
            open_null(dev)
    finally:
        os.close(dev)
