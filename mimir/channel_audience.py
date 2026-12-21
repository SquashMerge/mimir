from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from .acp.session_store import SessionStore
from .identities import IdentityResolver
from .models import OwnerAttestation, _mint_owner_attestation

if TYPE_CHECKING:
    from .models import AuthContext

Audience = frozenset[str] | None


class ChannelAudienceProvider(Protocol):
    def audience_for(
        self,
        channel_id: str | None,
        *,
        principal: str | None,
    ) -> Audience: ...


def private_conversation_audience(auth_context: AuthContext | None) -> Audience:
    """Resolve a complete private audience; public and unknown have no finite ACL."""
    from .models import AuthContext

    if type(auth_context) is not AuthContext or auth_context.event_ingress is not None:
        return None
    principal = auth_context.canonical_principal or auth_context.principal
    channel = auth_context.channel_id
    if not principal or not channel or auth_context.is_service:
        return None
    if auth_context.slack_channel_type == "im":
        # Slack attests the sender and the one-to-one conversation in its
        # message event. Mimir itself is not a reader of turn output here.
        return frozenset({principal})
    if auth_context.slack_channel_type in {"channel", "unknown"}:
        return None
    if auth_context.domain_qualifier == "public":
        return None
    if auth_context.bridge_instance == "web" and auth_context.trigger == "user_message":
        from .web_channels import web_channel_for_identity

        # Web chat authenticates the principal and computes this route on
        # the server. Neither generic HTTP ingress nor shared web chat qualifies.
        if auth_context.canonical_principal and channel == web_channel_for_identity(principal):
            return frozenset({principal})
        return None
    provider = auth_context.audience_provider
    if provider is None:
        return None
    if auth_context.slack_channel_type in {"group", "mpim"} and isinstance(provider, ServerChannelAudienceProvider):
        # The built-in provider only attests DMs and ACP sessions. A
        # configured DM route is not a private channel membership list.
        return None
    try:
        audience = provider.audience_for(
            auth_context.resource_id or channel, principal=principal,
        )
    except Exception:
        return None
    if isinstance(audience, frozenset) and principal in audience:
        return audience
    return None


@dataclass(frozen=True, slots=True)
class ServerChannelAudienceProvider:
    home: Path
    identity_resolver: IdentityResolver | None = field(
        default=None, repr=False, kw_only=True
    )
    _session_store: SessionStore | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _session_audiences: dict[
        tuple[str, str], tuple[tuple[object, object], Audience]
    ] = field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    def __post_init__(self) -> None:
        if self.identity_resolver is None:
            resolver = IdentityResolver(self.home)
            resolver.reload()
            object.__setattr__(self, "identity_resolver", resolver)

    def audience_for(
        self,
        channel_id: str | None,
        *,
        principal: str | None,
    ) -> Audience:
        if not channel_id or not principal:
            return None
        try:
            if channel_id.startswith("acp:"):
                session_id = channel_id.removeprefix("acp:")
                key = (session_id, principal)
                store = self._session_store
                if store is None:
                    store = SessionStore(self.home)
                    object.__setattr__(self, "_session_store", store)
                journal, metadata = store.paths(session_id)

                def signature(path: Path) -> object:
                    try:
                        info = path.lstat()
                    except OSError:
                        return None
                    return (info.st_mtime_ns, info.st_size, info.st_mode, info.st_uid)

                signatures = (signature(metadata), signature(journal))
                cached = self._session_audiences.get(key)
                if cached is not None and cached[0] == signatures:
                    return cached[1]
                try:
                    record = store.load_owned(session_id, principal)
                    audience: Audience = frozenset({record.owner_principal})
                except Exception:
                    audience = None
                self._session_audiences[key] = (signatures, audience)
                return audience
            self.identity_resolver.reload_if_changed()
            identity = self.identity_resolver.identity(principal)
            if identity is None or channel_id not in identity.dm_channels.values():
                return None
            return frozenset({identity.canonical})
        except Exception:
            return None


def attest_owner(
    resolver: IdentityResolver | None,
    author: str | None,
    source_channel: str,
) -> OwnerAttestation | None:
    if resolver is None or not author or not source_channel:
        return None
    identity = resolver.identity(author)
    if identity is None:
        return None
    return _mint_owner_attestation(identity.canonical, author, source_channel)
