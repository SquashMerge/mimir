"""Controller commit identity, resolved outside writable PR lease configuration."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import unicodedata

from .git_bootstrap import DEFAULT_USER_EMAIL, DEFAULT_USER_NAME


MAX_IDENTITY_LENGTH = 256


def _validated_value(value: str) -> str:
    # Validate before stripping: a trailing newline is not harmless whitespace.
    # Git also strips angle brackets from identities; refuse rather than attest a
    # different identity from the one we asked it to write.
    if (
        len(value) > MAX_IDENTITY_LENGTH
        or any(unicodedata.category(char) in {"Cc", "Cf", "Cs", "Zl", "Zp"} for char in value)
        or "<" in value or ">" in value
    ):
        raise ValueError("invalid_controller_git_identity")
    return value.strip()


def resolve_controller_git_identity(source_root: Path | None) -> tuple[str, str]:
    """Resolve each field from source Git config, then GH_USER_*, then defaults.

    The caller must supply the server-bound source root, NEVER the lease path.
    Retained scopes without a source root use the environment/defaults. Git's
    ordinary source local/global config precedence matches Worklink checkouts.
    Ambient GIT_* overrides (including config injection and alternate git dirs)
    are not authority for this lookup. Invalid configured values fail closed.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    values = []
    for key, variable, default in (
        ("user.name", "GH_USER_NAME", DEFAULT_USER_NAME),
        ("user.email", "GH_USER_EMAIL", DEFAULT_USER_EMAIL),
    ):
        value = ""
        if source_root is not None and source_root.is_dir():
            result = subprocess.run(
                ["/usr/bin/git", "-C", str(source_root), "config", "--null", "--get", key],
                env=env, capture_output=True, timeout=10, check=False,
            )
            if result.returncode == 0:
                # --null supplies a delimiter, not part of the configured value.
                raw = result.stdout.removesuffix(b"\x00").decode("utf-8")
                value = _validated_value(raw)
            elif result.returncode != 1:
                raise ValueError("controller_git_identity_config_unreadable")
        if not value:
            value = _validated_value(os.environ.get(variable, ""))
        values.append(value or default)
    return values[0], values[1]
