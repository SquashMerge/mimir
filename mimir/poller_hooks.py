"""Trusted hook profiles declared by poller manifests."""

from __future__ import annotations

import os
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Collection, Mapping

from .background_io import run_in_pool
from .models import AgentEvent

if TYPE_CHECKING:
    from .poller_recovery import RelevanceFn
    from .pollers import PollerConfig
    from .plugins.registry import PolicyRegistry


RecoveryRelevanceFactory = Callable[["PollerConfig"], "RelevanceFn"]
PruneStaleReceipts = Callable[[Collection[str]], None]
ReceiptLivenessHook = Callable[[Path, Path | None, PruneStaleReceipts], None]


@dataclass(frozen=True)
class ItemAttestation:
    """A trust attestor's verdict on one poller item.

    ``trusted`` is ``None`` when the verdict is unavailable; ``prompt`` is the
    attestor's own re-render of the item, which the host compares against the
    prompt the poller emitted before accepting it.
    """

    trusted: bool | None
    actor: str | None = None
    prompt: str | None = None


TrustAttestor = Callable[[Mapping[str, Any], Mapping[str, str]], ItemAttestation]


@dataclass(frozen=True)
class PollerHooks:
    """Resolved, server-trusted hooks for one poller declaration."""

    recovery_relevance: RecoveryRelevanceFactory | None = None
    receipt_liveness: ReceiptLivenessHook | None = None
    trust_attestor: TrustAttestor | None = None


@dataclass(frozen=True)
class PollerHookProfile:
    """A manifest-selectable hook profile and its reserved identity binding."""

    skill: str
    reserved_name: str
    hooks: PollerHooks


def _github_recovery(poller: "PollerConfig") -> "RelevanceFn":
    token = poller.env.get("GITHUB_TOKEN", "") or os.environ.get("GITHUB_TOKEN", "")
    login = poller.env.get("MIMIR_GITHUB_SELF_LOGIN", "") or os.environ.get("MIMIR_GITHUB_SELF_LOGIN", "")
    return github_recovery_relevance_check(token, login)


def github_recovery_relevance_check(token: str, self_login: str = "") -> "RelevanceFn":
    """Compatibility entry point for the GitHub skill's recovery hook."""
    from . import pollers

    cache: dict[tuple[str, int], bool | None] = {}
    reviews_cache: dict[tuple[str, int], list | None] = {}

    def submitted_after(review: dict, head: str, reviewer: str, activity: str) -> bool:
        if not isinstance(review.get("user"), dict):
            return False
        if review["user"].get("login", "").casefold() != reviewer.casefold():
            return False
        if review.get("commit_id") != head or review.get("state") not in {
            "APPROVED", "CHANGES_REQUESTED", "COMMENTED",
        }:
            return False
        try:
            submitted = datetime.fromisoformat(review["submitted_at"].replace("Z", "+00:00"))
            event_at = datetime.fromisoformat(activity.replace("Z", "+00:00"))
            return (submitted.tzinfo is not None and event_at.tzinfo is not None
                    and submitted.astimezone(timezone.utc) > event_at.astimezone(timezone.utc))
        except (KeyError, AttributeError, TypeError, ValueError):
            return False

    async def check(event: AgentEvent) -> bool | None:
        items = event.extra.get("items") if isinstance(event.extra, dict) else None
        if not isinstance(items, list) or not items:
            return None
        saw_pr = False
        saw_unknown = False
        for item in items:
            if not isinstance(item, dict):
                saw_unknown = True
                continue
            event_type = item.get("event_type")
            url = item.get("url")
            is_pr = (
                item.get("subject_type") == "pull_request"
                or event_type in pollers._GITHUB_PR_EVENT_TYPES
                or (event_type == "issue_comment" and isinstance(url, str)
                    and "/pull/" in urllib.parse.urlsplit(url).path)
            )
            if not is_pr:
                saw_unknown = True
                continue
            repo = item.get("repo")
            number = item.get("number")
            if isinstance(number, str) and number.isdigit():
                number = int(number)
            parts = repo.split("/") if isinstance(repo, str) else []
            if (len(parts) != 2 or not all(parts) or not isinstance(number, int)
                    or isinstance(number, bool) or number < 1):
                saw_unknown = True
                continue
            saw_pr = True
            key = (repo, number)
            if key not in cache:
                escaped_repo = "/".join(urllib.parse.quote(value, safe="") for value in parts)
                attestation = await run_in_pool(
                    pollers._ATTESTATION_POOL, pollers._github_api_attestation,
                    f"repos/{escaped_repo}/pulls/{number}", token,
                )
                if (attestation is None or attestation[0] != 200
                        or not isinstance(attestation[1], dict)
                        or attestation[1].get("state") not in {"open", "closed"}):
                    cache[key] = None
                else:
                    cache[key] = attestation[1]["state"] == "open"
            verdict = cache[key]
            if verdict is True:
                review_event = event_type in {
                    "pr_review_requested", "pr_synchronize",
                    *pollers._GITHUB_CI_REVIEW_FOLLOWUP_EVENTS,
                } and item.get("followup_action") != "operator_comment"
                head = item.get("head_sha") or item.get("new_head")
                reviewer = item.get("requested_reviewer") or self_login
                extra = event.extra if isinstance(event.extra, dict) else {}
                activity = item.get("review_request_at") or extra.get("recovery_event_at")
                if (review_event and isinstance(head, str) and head
                        and isinstance(reviewer, str) and reviewer
                        and isinstance(activity, str) and activity):
                    if key not in reviews_cache:
                        escaped_repo = "/".join(urllib.parse.quote(value, safe="") for value in parts)
                        result = await run_in_pool(
                            pollers._ATTESTATION_POOL, pollers._github_api_attestation,
                            f"repos/{escaped_repo}/pulls/{number}/reviews?per_page=100", token,
                        )
                        reviews_cache[key] = result[1] if (
                            result is not None and result[0] == 200
                            and isinstance(result[1], list)
                        ) else None
                    reviews = reviews_cache[key]
                    if isinstance(reviews, list) and any(
                        isinstance(review, dict) and submitted_after(review, head, reviewer, activity)
                        for review in reviews
                    ):
                        continue
                return True
            if verdict is None:
                saw_unknown = True
        if saw_unknown or not saw_pr:
            return None
        return False

    return check


_CORE_HOOK_PROFILES = {
    "github": PollerHookProfile(
        skill="github-poller",
        reserved_name="github-activity",
        hooks=PollerHooks(recovery_relevance=_github_recovery),
    ),
}


def reserved_hook_profile_for_name(name: str) -> str | None:
    """Return the hook profile expected by a reserved poller name."""
    if name == "worklink-ready-queue":
        return "worklink"
    for profile_name, profile in _CORE_HOOK_PROFILES.items():
        if profile.reserved_name == name:
            return profile_name
    return None


def reserved_skill_for_name(name: str) -> str | None:
    """Return the only skill allowed to claim a reserved poller name."""
    if name == "github-ci-watch":
        return "github-ci-watch"
    if name == "worklink-ready-queue":
        return "chainlink-orchestrator"
    profile_name = reserved_hook_profile_for_name(name)
    if profile_name is None:
        return None
    return _CORE_HOOK_PROFILES[profile_name].skill


def resolve_poller_hooks(
    raw: object, manifest_path: Path, *, policy: "PolicyRegistry | None" = None,
    plugin_owner: str | None = None,
) -> PollerHooks | None:
    """Resolve selected provider hooks without importing skill-controlled code."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError(f"unknown poller hooks profile: {raw!r}")
    if raw == "worklink":
        registered = policy.poller_hooks.get(raw) if policy is not None else None
        if (plugin_owner not in (None, "cultivate")
                or manifest_path.parent.name not in (
                    {"chainlink-orchestrator", "cultivate-chainlink-orchestrator"}
                    if plugin_owner == "cultivate" else {"chainlink-orchestrator"}
                )
                or registered is None or registered[0] != "cultivate"):
            raise ValueError(f"reserved or foreign poller hooks profile: {raw!r}")
        hooks = registered[1]()
        if not isinstance(hooks, PollerHooks):
            raise ValueError(f"invalid poller hooks profile: {raw!r}")
        return hooks
    if raw not in _CORE_HOOK_PROFILES:
        registered = policy.poller_hooks.get(raw) if policy is not None else None
        if registered is None or plugin_owner is None or registered[0] != plugin_owner:
            raise ValueError(f"unknown or foreign poller hooks profile: {raw!r}")
        hooks = registered[1]()
        if not isinstance(hooks, PollerHooks):
            raise ValueError(f"invalid poller hooks profile: {raw!r}")
        return hooks
    profile = _CORE_HOOK_PROFILES[raw]
    if plugin_owner is not None and not (
        raw == "github" and plugin_owner == "cultivate"
        and manifest_path.parent.name in {"github-poller", "cultivate-github-poller"}
    ):
        raise ValueError(f"core poller hooks profile {raw!r} is reserved")
    if manifest_path.parent.name not in (
        {profile.skill, f"cultivate-{profile.skill}"}
        if plugin_owner == "cultivate" else {profile.skill}
    ):
        raise ValueError(
            f"poller hooks profile {raw!r} may only be declared by "
            f"the {profile.skill!r} skill"
        )
    return profile.hooks
