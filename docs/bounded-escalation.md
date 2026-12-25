# Bounded Autonomous Escalation

`operator_alert` and Cultivate's `unsupported_operation` provide an escalation-only authorization path for autonomous poller and `repo_test_complete` turns so an agent can surface blockers without needing checkout leases or write grants.

## Authorization and configuration requirements

- **Destination (`MIMIR_OPERATOR_ALERT_CHANNEL`):** `operator_alert` sends only to the single server-configured operator channel (refusal code `MIMIR_OPERATOR_ALERT_CHANNEL_unconfigured` if unset). Callers cannot choose a destination.
- **PR scope & continuation:** a typed, host-bound PR scope on the turn's `AuthContext` suffices for escalation without live checkout leases. `repo_test_complete` turns inherit the queueing turn's service identity and scope via the in-process continuation carrier; recovered jobs without that carrier gain no authority.
- **Unsupported operations:** Cultivate's `unsupported_operation` requires an exact host-bound repository and PR. A service with explicit `operator_alert` capability may alert without a PR scope. Neither tool mints new grants.
- **Per-turn bounds:** `operator_alert` enforces at most **3 alerts per turn** (`OPERATOR_ALERT_MAX_PER_TURN = 3`) and **4,000 characters** per alert (`OPERATOR_ALERT_MAX_CHARS = 4000`).

## Taint-based prose withholding

Only autonomous turns carrying **live untrusted active ingest** withhold model-authored prose (evaluating live turn taint in both shadow and enforced modes):

- **Trusted turns:** retain caller alert text, descriptions, and attempted operations under standard notification/forge IFC sink checks.
- **Tainted turns:** replace model text with fixed prose plus server-derived fields only: turn ID, trigger, bound repository/PR/head (omitted when more than one PR scope is attached to the turn), admitted completion job ID (when present), and the latest registered blocker tool and refusal code. Model arguments, exception bodies, and attempted operations are excluded.
- **Deduplication:** tainted reports key on blocker tool and refusal reason (excluding turn/job IDs) so repeated poll cycles deduplicate while distinct blockers still surface. Trusted reports key on the description.

Only this bounded-content path bypasses the general notification/forge IFC sink check. Turn taint labels remain intact, and every other tool still passes normal authorization and IFC gates.
