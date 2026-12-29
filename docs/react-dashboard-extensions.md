# React Dashboard Extensions

Mimir's `/app` shell discovers first-party dashboard tabs and trusted installed plugin tabs from the `dashboard_extensions` and `plugin_bundles` fields of `GET /api/v1/web/bootstrap`.

## Trust boundary

Dashboard extensions accept only **trusted first-party code** shipped with Mimir or a locally selected plugin in `MIMIR_PLUGINS`. Every manifest must declare `trusted_first_party=True`. Arbitrary remote URLs, unreviewed marketplaces, and browser sandboxing are out of scope.

## Manifest schema (`mimir/dashboard_extensions.py`)

Backend manifests serialize into the generated TypeScript `DashboardExtensionManifest` contract (`frontend/src/api/generated/contracts.ts`):

```ts
interface DashboardExtensionManifest {
  id: string;                  // kebab-case unique identifier
  route_path: string;          // absolute in-app path (under /app basename, not prefixed with /app)
  label: string;
  icon: string | null;
  nav_position: number;        // lower values sort earlier
  enabled: boolean;            // false hides tab and skips backend hook registration
  bundle: string | null;       // packaged plugin ES module path (null for built-ins)
  css: string[];               // packaged plugin stylesheet paths
  api_namespace: string | null;// key into trusted backend route hooks
  trusted_first_party: true;
  requires_role: string | null;// UX visibility gate (e.g. "admin"); real auth is server-side
  nav_hidden: boolean;         // hide from top nav while still registering routes/APIs
  plugin?: string | null;      // owning plugin name when supplied by a selected plugin
}
```

- `requires_role` controls navigation visibility only; server-side middleware (`_ADMIN_REQUIRED_PREFIXES` and `add_plugin_routes`) enforces the actual RBAC boundary (see [Web UI authentication](web-ui-auth.md)).
- `nav_hidden=True` registers a surface's routes and backend APIs without adding a top-level nav link — used by `admin-users` and `admin-mcp`, which render as sub-tabs inside `/app/admin`.

## Built-in core manifests and backend namespaces

`mimir/dashboard_extensions.py` registers 12 core manifests (`chat`, `usage`, `turns`, `ops`, `chainlink-board`, `scheduler`, `saga`, `state-memory`, `wiki`, `admin-config`, `admin-users`, and `admin-mcp`).

`web_ui.register_routes()` calls `add_backend_namespace_routes()` to mount backend handlers for enabled core namespaces:
- `ops`: `GET /api/ops`, `GET /api/v1/ops`, `GET /api/v1/ops/usage`
- `chainlink-board`: `GET /api/v1/chainlink-board`, `GET /api/v1/chainlink-board/artifact`
- `scheduler`: `GET /api/v1/scheduler`
- `admin-config`: `GET /api/v1/admin/config`
- `admin-users`: `GET /api/v1/admin/users`, `POST /api/v1/admin/users/{key,revoke,pairing/approve,pairing/reject}`
- `admin-mcp`: `GET/POST/PUT/DELETE /api/v1/admin/mcp/servers[/{server_id}]`, `PUT /api/v1/admin/mcp/tools/{tool_id}/policy`

Disabling a manifest suppresses its backend namespace routes; unknown namespaces are ignored so frontend-only manifests work cleanly.

## Plugin bundles and `window.mimirPluginHost`

Selected plugins can ship packaged React views and backend routes:

- **Backend routes (`add_plugin_routes`):** mounted after core routes under `/api/v1/plugins/<owner>/...` with automatic authentication and role enforcement (`401` unauthenticated, `403` when `declaration.role == "admin"` and caller lacks admin). Route collisions fail startup.
- **Packaged assets:** served from `GET /plugins/{plugin}/assets/{path:.+}` (confined to the plugin's packaged asset directory; symlinks are rejected).
- **Frontend host (`loadPluginBundles` in `frontend/src/dashboardExtensions.ts`):** dynamically imports each plugin's local ES module and attaches its CSS `<link>` tags, exposing `window.mimirPluginHost` (`apiMajor: 1`, `react`, `reactDOM`, `reactDOMClient`, `uiKit`, `themeTokens`, `registerRoute`, `registerNavEntry`, and `authenticatedFetch`). Each plugin can register only routes and nav entries owned by its own declared manifests.
