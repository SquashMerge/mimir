from __future__ import annotations

from configparser import ConfigParser
from pathlib import Path

import pytest


@pytest.mark.parametrize("directive", ["StartLimitIntervalSec", "StartLimitBurst", "OnFailure"])
def test_failure_and_start_limit_directives_belong_in_unit_section(directive: str) -> None:
    path = Path(__file__).resolve().parents[1] / "deploy" / "systemd" / "mimir.service"
    unit = ConfigParser(delimiters=("=",), interpolation=None, strict=True)
    unit.optionxform = str  # systemd directive names are case-sensitive
    with path.open(encoding="utf-8") as unit_file:
        unit.read_file(unit_file)

    assert directive not in unit["Service"], f"{directive}= does not belong in [Service]"
    assert directive in unit["Unit"], f"{directive}= is required in [Unit]"
