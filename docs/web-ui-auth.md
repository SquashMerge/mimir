# Web UI Authentication and Security

Mimir serves its React operator dashboard at `/app` (with legacy HTML compatibility routes at `/turns`, `/ops`, `/saga`, and `/state`). Browser sessions authenticate with an `HttpOnly` cookie, while programmatic clients pass `X-API-Key`.

## Browser sign-in and session lifecycle

When a user enters an API key in `/app` (or via `/app/auth.js` on legacy HTML pages), the browser exchanges it once for a same-origin session cookie:

1. **`POST /api/v1/web/session`** with header `X-API-Key: <key>` validates the key (either the master `MIMIR_API_KEY` or an authorized per-user web key) and sets the `mimir_session` cookie (`HttpOnly`, `SameSite=Strict`, `Path=/`, and `Secure` over HTTPS or `X-Forwarded-Proto: https`).
2. **`GET /api/v1/web/session`** confirms whether the current session is active.
3. **`DELETE /api/v1/web/session`** clears the `mimir_session` cookie (auth-exempt so sign-out always works).

Both `/app/auth.js` and the React app actively migrate and delete any legacy `localStorage["mimir.api_key"]` value on load so browser JavaScript no longer retains raw keys in web storage.

## Bootstrap payload (`GET /api/v1/web/bootstrap`)

`/api/v1/web/bootstrap` and the `/app` HTML shell are served with `Cache-Control: no-store` and never include raw keys.

- **Unauthenticated (when the auth gate is active):** returns only `{"version": "...", "auth": {"required": true}}`.
- **Authenticated (or keyless local dev):** returns the full operator payload — `version`, `model`, `turns_total`, `auth`, `server` bind posture, `stream_auth`, `ui` (including `default_skin`), `skins` (built-in, operator, and plugin skins), `dashboard_extensions`, and `plugin_bundles`.

## Authentication gate and role-based access control

The web auth gate activates whenever **any** of these is true:
- `MIMIR_API_KEY` is set, or
- per-user web keys are configured in `state/identities.yaml` (or were previously loaded in this process — credential removal never drops back to open mode).

Every non-exempt route checks `X-API-Key` first, then the `mimir_session` cookie. API keys in URL query parameters are always rejected.

### Auth-exempt routes

Only shell/bootstrap/health/sign-out routes are exempt: `GET /`, `GET /health`, `GET /app`, `GET /app/*`, `GET /app/auth.js`, `GET /api/v1/web/bootstrap`, `DELETE /api/v1/web/session`, and the legacy HTML shells (`GET /turns`, `/ops`, `/saga`, `/state`).

### Master key vs per-user web keys

- **Per-user web keys** (managed via `mimir identities issue-key` or **Admin → Users**) resolve to a canonical identity with `user` or `admin` role. Web chat (`POST /chat`, `GET /chat/stream`) requires a per-user identity and returns `401` without one.
- **Master `MIMIR_API_KEY`** grants `admin` access across operational/admin APIs (`GET /api/v1/whoami` reports master admin without a user identity).

### Admin-only API boundaries

Server-side middleware enforces the `admin` role on all methods under these prefixes (returning `401` when keyless or unauthenticated, and `403 {"error": "forbidden", "detail": "admin role required"}` for non-admin users):

- `/api/v1/admin`
- `/api/v1/ops` and `/api/ops`
- `/api/v1/scheduler`
- `/api/v1/chainlink-board`
- `/api/v1/saga` and `/api/saga`
- `/api/v1/memory` and `/api/memory`
- `/api/v1/wiki`

Plugin routes under `/api/v1/plugins/<owner>/` enforce their declared role (`user` or `admin`) in `add_plugin_routes()`. Admin endpoints are **never** accessible without authentication, even on a keyless loopback dev instance.

## Bind, Host-header, and CSRF protections

- **Non-loopback bind refusal:** `mimir run` refuses to start on any non-loopback host (`0.0.0.0`, `::`, or an external IP) unless `MIMIR_API_KEY` is set. Loopback binds (`127.0.0.1`, `::1`, `localhost`) are permitted without a master key for local development.
- **DNS-rebinding defense:** when bound to loopback, requests whose `Host` header is not loopback are rejected with `403 {"error": "invalid_host"}`.
- **Cross-site write defense:** state-changing methods (`POST`, `PUT`, `PATCH`, `DELETE`) are rejected with `403 {"error": "cross_site_request"}` if `Sec-Fetch-Site: cross-site` is present or if `Origin` does not match the request origin.
- **No wildcard CORS:** Mimir does not emit wildcard CORS headers for web APIs or SSE streams; browser access is same-origin.

## SSE stream authentication

- **In the browser:** same-origin `fetch()` SSE streams (`/chat/stream`, `/api/v1/live-events`) authenticate automatically via the `mimir_session` cookie (handled by `MimirAuth.fetchEventStream()` and the React API client).
- **Programmatic clients:** native `EventSource` cannot send custom headers, so use `fetch()` with `Accept: text/event-stream` and `X-API-Key: <key>`. Never pass keys in stream query strings.

## User identity and skin preferences

- `GET /api/v1/whoami` returns the authenticated caller's canonical identity and roles.
- `POST /api/v1/user/prefs` saves per-user UI preferences (such as selected dashboard skin).
