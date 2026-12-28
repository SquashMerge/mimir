"""Process-local session IDs for Codex prompt-cache routing."""

from __future__ import annotations

from typing import Literal
from uuid import uuid4

# The agent, quota canary and SAGA send different prompts. Keep each on
# its own route, even when the underlying chat model is rebuilt.
_SESSION_IDS = {
    "agent": str(uuid4()),
    "billing": str(uuid4()),
    "saga": str(uuid4()),
}


def codex_session_headers(caller: Literal["agent", "billing", "saga"]) -> dict[str, str]:
    return {"session-id": _SESSION_IDS[caller]}
