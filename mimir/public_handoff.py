"""Server-owned Slack request and exact authority for a fresh public-action turn."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Literal

from .models import AgentEvent, AuthContext, FlowLabel, InformationFlowLabels, Integrity, SourceLabel
from .tool_descriptors import SinkCategory

TRIGGER = "public_action_handoff"
Action = Literal[
    "pr_submit_review", "pr_comment", "pr_edit_body", "pr_mark_ready", "repo_push",
    "issue_comment", "send_message", "fetch_url",
]

# Only typed effects. Shell, attachments, arbitrary tool arguments, and private
# reads are not capabilities of a public handoff.
_PR_TOOLS = frozenset({
    "repo_checkout", "repo_cleanup", "pr_metadata", "pr_diff", "pr_files", "pr_file_content", "pr_checks",
})
_PR_ACTIONS = {
    "pr_submit_review": r"\b(?:re-)?review\b",
    "pr_comment": r"\bcomment\b",
    "pr_edit_body": r"\b(?:edit|update)\b",
    "pr_mark_ready": r"\bready\b",
    "repo_push": r"\bpush\b",
}
_ACTION_WORDS = {
    **_PR_ACTIONS,
    "issue_comment": r"\bcomment\b",
    "send_message": r"\b(?:post|send)\b",
    "fetch_url": r"\b(?:fetch|open|download)\b",
}
# Match an explicit request opener, not an incidental verb in the message
# (for example, "review this PR; do not push" cannot authorize repo_push).
_REQUEST_OPENER = (
    r"^\s*(?:(?:hey\s+)?<@[UW][A-Z0-9]+>\s*[:,]?\s*)?"
    r"(?:(?:can|could|would) you\s+)?(?:please\s+)?"
)
_REPO = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}"
_NUMBER = r"[1-9][0-9]{0,9}"
_SLACK_CHANNEL = r"C[A-Z0-9]+"
_PRIVATE_SLACK_ORIGINS = {"im": r"D[A-Z0-9]+", "mpim": r"G[A-Z0-9]+", "group": r"[CG][A-Z0-9]+"}
_SLACK_TS = re.compile(r"[0-9]+\.[0-9]+")
_HTTP_URL = re.compile(r"https?://[^\s<>|]+", re.IGNORECASE)


@dataclass(frozen=True)
class PublicHandoff:
    id: str
    requesting_admin: str
    slack_author: str
    slack_channel: str
    slack_thread: str
    category: SinkCategory
    destination: str
    action: Action
    request_text: str = field(repr=False)
    repository: str | None = None
    number: int | None = None

    def matches_delivery(self, event: AgentEvent) -> bool:
        return (
            event.trigger == TRIGGER and event.source == "slack"
            and event.author == self.slack_author and event.channel_id == self.slack_channel
            and event.source_id == self.id
        )

    @property
    def tools(self) -> frozenset[str]:
        if self.action in _PR_ACTIONS:
            return _PR_TOOLS | {self.action}
        return frozenset({self.action})

    def allows(self, tool: str, args: dict) -> bool:
        if tool not in self.tools:
            return False
        if self.repository is not None:
            repository = args.get("repository")
            number = args.get("issue" if self.action == "issue_comment" else "pull_request")
            return (
                isinstance(repository, str) and repository.lower() == self.repository
                and type(number) is int and number == self.number
            )
        if tool == "send_message":
            from .bridges._directives import parse_directives

            text = args.get("text")
            return (
                args.get("channel_id") == self.destination
                and isinstance(text, str)
                and not parse_directives(text).directives
            )
        # Bind the actual URL passed to the adapter (including query and path).
        return args.get("url") == self.destination


def _requested_forge_targets(text: str, kind: str) -> set[tuple[str, int]]:
    links = re.findall(
        rf"(?<![\w/])https://github\.com/({_REPO})/{kind}/({_NUMBER})(?=$|[?#\s>|),.!:])",
        text, flags=re.IGNORECASE,
    )
    refs = re.findall(rf"(?<![\w/])({_REPO})#({_NUMBER})(?![\w/])", text)
    return {(repo.lower(), int(number)) for repo, number in (*links, *refs)}


def slack_handoff_payload_labels(
    event: AgentEvent, auth: AuthContext,
) -> tuple[InformationFlowLabels, bool]:
    """Project only the bridge-attested author's own text, not live turn labels."""
    origin = event.slack_handoff_origin
    author_released = False
    public = False
    if (
        origin is not None and event.source == "slack" and event.trigger == "user_message"
        and event.author == origin.author == auth.principal
        and event.channel_id == auth.channel_id
        and event.content == origin.text
    ):
        if origin.refusal:
            raise ValueError(origin.refusal)
        dm = origin.channel_type in ("im", "mpim")
        route = f"{'dm-slack' if dm else 'slack'}-{origin.channel_id}"
        if event.channel_id == route:
            public = origin.channel_type == "channel" and bool(re.fullmatch(_SLACK_CHANNEL, origin.channel_id))
            private_pattern = _PRIVATE_SLACK_ORIGINS.get(origin.channel_type or "")
            author_released = (
                "admin" in auth.roles and not auth.is_service
                and private_pattern is not None and bool(re.fullmatch(private_pattern, origin.channel_id))
            )
    # Preserve independent inbound labels: author release doesn't clear any
    # pre-existing private or unknown provenance supplied with the event.
    labels = (event.ifc_labels or InformationFlowLabels()).with_source(SourceLabel(
        principal=auth.canonical_principal,
        domain="channel", resource_id=auth.resource_id, bridge_instance=auth.bridge_instance,
        sensitivity=FlowLabel.PUBLIC if public or author_released else FlowLabel.PRIVATE,
        authorized_principals=frozenset({auth.canonical_principal}),
        integrity=Integrity.TRUSTED,
    ))
    return labels, author_released


def bind_public_handoff(
    event: AgentEvent, labels: InformationFlowLabels, auth: AuthContext, *,
    handoff_id: str, action: Action, destination: str,
) -> PublicHandoff:
    """Select only a bounded, unambiguous resource from the original message."""
    from .access_control import normalize_sink_destination
    from .read_policy import text_contains_secret

    # The entire payload comes from this original text and server-derived
    # selections. Never accept a summary, draft, labels, or metadata from the model.
    if labels.labels != frozenset({FlowLabel.PUBLIC}):
        raise ValueError("the original Slack request has private or unknown provenance")
    if event.attachment_names or event.extra.get("inbound_attachment_urls"):
        raise ValueError("send the public request as a standalone text message")
    if text_contains_secret(event.content):
        raise ValueError("remove credential-shaped text before requesting a public handoff")
    word = _ACTION_WORDS.get(action)
    if word is None or re.match(_REQUEST_OPENER + word, event.content, re.IGNORECASE) is None:
        raise ValueError("the action must be explicit in the original Slack request")
    thread = event.extra.get("thread_ts") or event.source_id
    if not isinstance(thread, str) or _SLACK_TS.fullmatch(thread) is None:
        raise ValueError("the requesting Slack thread could not be resolved")
    assert auth.canonical_principal and event.author and event.channel_id

    repository, number = None, None
    if action in _PR_ACTIONS or action == "issue_comment":
        category = SinkCategory.FORGE
        kind = "issues" if action == "issue_comment" else "pull"
        match = re.fullmatch(
            rf"(?:({_REPO})#|https://github\.com/({_REPO})/{kind}/)({_NUMBER})",
            destination, flags=re.IGNORECASE,
        )
        requested = _requested_forge_targets(event.content, kind)
        if match is None or requested != {((match[1] or match[2]).lower(), int(match[3]))}:
            raise ValueError("name one target as owner/repo#N or a full GitHub PR or issue URL")
        repository, number = next(iter(requested))
        resource = "issue" if kind == "issues" else "pull"
        destination = f"{repository}#{resource}/{number}"
    elif action == "send_message":
        category = SinkCategory.CROSS_CHANNEL
        channels = {
            f"slack-{channel}" for channel in re.findall(
                rf"<#({_SLACK_CHANNEL})(?:\|[^>]*)?>", event.content,
            )
        }
        if not channels and re.search(r"\b(?:here|this channel)\b", event.content, re.IGNORECASE):
            channels = {event.channel_id}
        if channels != {destination}:
            raise ValueError("mention one exact public Slack channel in the Slack request")
        destination = next(iter(channels))
    else:
        category = SinkCategory.NETWORK
        urls = {
            url for raw_url in _HTTP_URL.findall(event.content)
            if (url := normalize_sink_destination(category, raw_url)) is not None
        }
        if urls != {destination}:
            raise ValueError("name one exact URL in the Slack request")
        destination = next(iter(urls))
    return PublicHandoff(
        handoff_id, auth.canonical_principal, event.author, event.channel_id, thread,
        category, destination, action, event.content, repository, number,
    )


def handoff_prompt(handoff: PublicHandoff) -> str:
    hints = {
        "pr_submit_review": "Read the live PR diff with pr_diff before submitting a review.",
        "send_message": "Use plain text; no attachment or reaction directives.",
    }
    checkout = (
        "Call repo_checkout first for a fresh lease at the published head, "
        "and repo_cleanup when finished.\n" if handoff.action in _PR_ACTIONS else ""
    )
    return (
        f"Authorized action: {handoff.action}\n"
        f"Exact destination: {handoff.destination}\n"
        f"{checkout}{hints.get(handoff.action, '')}\n\n"
        "Original Slack request:\n"
        f"{handoff.request_text}"
    )
