"""Select the deployment's Rust homes without inheriting a caller's environment."""
from __future__ import annotations

import os
from collections.abc import Mapping


RUST_HOME_NAMES = ("RUSTUP_HOME", "CARGO_HOME")


def deployment_rust_homes(
    test_env: Mapping[str, str], environ: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Prefer explicit deployment paths to exact-name process passthrough."""
    from .backends.opencode import validate_test_env
    from .compute import _validate_worker_value

    environ = os.environ if environ is None else environ
    passed = {name.strip() for name in environ.get("MIMIR_SHELL_PASS_ENV", "").split(",")}
    homes = {name: environ[name] for name in RUST_HOME_NAMES if name in passed and name in environ}
    homes.update({name: test_env[name] for name in RUST_HOME_NAMES if name in test_env})
    validate_test_env(homes)
    return {name: _validate_worker_value(name, path) for name, path in homes.items()}


def disable_rustup_auto_install(environment: dict[str, str]) -> None:
    if "RUSTUP_HOME" in environment:
        # Rustup 1.28+ resolves the checkout's channel normally but reports a
        # missing toolchain instead of trying to install it or its components.
        environment["RUSTUP_AUTO_INSTALL"] = "0"
