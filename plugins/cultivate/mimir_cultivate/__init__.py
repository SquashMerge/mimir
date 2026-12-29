"""Cultivate's Mimir provider entry point."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .registration import CultivateProvider

__all__ = ["provider"]


def __getattr__(name: str) -> CultivateProvider:
    if name == "provider":
        # Worklink subprocesses import this package without selecting the plugin.
        from .registration import provider

        return provider
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
