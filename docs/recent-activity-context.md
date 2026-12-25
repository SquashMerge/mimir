# Recent Activity Context

Mimir injects a bounded `## Recent activity` block into interactive turn prompts to preserve continuity within the active channel and across the initiating user's private channels. It is not a global transcript.

## Channel scoping rules

| Turn destination | Active channel | Same user's registered DM or ACP channels | Unknown, public, or group channels | Other users' channels |
|---|---|---|---|---|
| Unknown, public, guild, or group channel | Included | Excluded | Excluded | Excluded |
| Registered one-person DM or ACP session | Included | Included when audiences are compatible | Excluded | Excluded |
| Synthetic `scheduler:*` or `poller:*` channel | Excluded | Excluded | Excluded | Excluded |

- **Active channel:** includes recent messages from all authors in the conversation for local continuity.
- **Cross-channel context:** anchored strictly to messages written by the initiating user, plus any immediately following assistant replies (stopping at the next user message).
- **Audience enforcement:** ACP sessions and registered one-person DM channels carry audience `{P}`. A server-attested message authored by `P` can enter an exact `{P}` destination; adjacent assistant replies enter only when the destination audience is a subset of their source audience. Missing, empty, public, guild, and multi-user destinations receive zero cross-channel content — private DM content never leaks into group or unknown channels.

## Identity resolution

When `state/identities.yaml` maps platform aliases to one canonical identity, cross-channel pulls match across platforms (for example, the same person's Discord and Slack DMs can inform an ACP session). Protected cross-channel admission requires strict registered identities; unknown authors are omitted.

Setting `MIMIR_CROSS_PLATFORM_PULL=false` disables canonical alias matching and falls back to raw author equality for cross-channel anchors and feedback owners (strict identity lookup is still required before minting owner attestation or canonical ACLs).

## Bounds and source allowlist

| Setting | Default | Effect |
|---|---|---|
| `MIMIR_RECENT_PER_CHANNEL` | `10` | Active-channel messages rendered. |
| `MIMIR_RECENT_AUTHOR_CROSS` | `10` | Cross-channel user-message anchors (adjacent assistant replies can lengthen the rendered block). |
| `MIMIR_RECENT_CROSS_HOURS` | `24` | Lookback window in hours for cross-channel candidates. |
| `MIMIR_RECENT_MESSAGE_CHARS` | `4096` | Per-message character cap (`0` disables). |
| `MIMIR_RECENT_SOURCES` | `slack,discord,bluesky,web,stdin,acp` | Comma-separated `Message.source` allowlist (`*`/`all` allows all; `""` disables). Excludes benchmark, API, and scheduler records by default. |

Active and cross-channel streams are merged chronologically and deduplicated before rendering.

## SAGA contextual query rewriting

SAGA's optional contextual query rewrite receives **only** active-channel messages (`MessageBuffer.recent_for_channel()`). Cross-channel messages are excluded so unrelated recent conversations do not skew memory retrieval.

## Implementation references

Protected candidates are built by `MessageBuffer.assemble_recent_activity_candidates()` (`mimir/history.py`) and admitted with server-derived provenance by `Agent._select_recent_activity()` (`mimir/agent.py`).
