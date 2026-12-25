# React Dashboard UI Kit

The React dashboard UI kit lives in `frontend/src/ui`. Dashboard pages compose these shared primitives instead of defining page-local chrome, tables, badges, modals, or loading states.

For tab registration and plugin frontend bundles, see [React dashboard extensions](react-dashboard-extensions.md).

## Skins and theme tokens

Mimir ships three built-in skins: **`neon-terminal`** (default), **`default-retro`**, and **`cosmic-nebula`**, plus support for operator-defined skins (`<home>/skins/`) and plugin skins (such as Cultivate's SquashMerge skin). Operators can override the default via process env `MIMIR_WEB_DEFAULT_SKIN`, and individual users can save a preference via `POST /api/v1/user/prefs`.

`SkinProvider` (`frontend/src/skins/SkinProvider.tsx`) converts the active skin manifest into `--mimir-*` CSS variables on `.skin-root`. Components must consume those CSS variables rather than branching on specific skin IDs. Every skin implements the `SkinTokens` contract in `frontend/src/skins/types.ts` (colors, status tones, typography, spacing, radii, borders, elevation, interaction states, and motion).

## Page structure

Wrap each route once in `DashboardShell`, then render `DashboardHeader` and sections built from `Panel` or `Card`:

```tsx
import { DashboardHeader, DashboardShell, Panel } from "./ui";

export function ExampleDashboard() {
  return (
    <DashboardShell>
      <DashboardHeader eyebrow="Ops" title="Operations" />
      <Panel title="Health" subtitle="Current worker status">
        ...
      </Panel>
    </DashboardShell>
  );
}
```

## Primitives (`frontend/src/ui`)

- **Navigation & layout:** `DashboardShell`, `DashboardHeader`, `Tabs`, `NavList`, `Panel`, `Card`
- **Controls:** `Button` (`primary` | `secondary` | `ghost`), `TextInput`
- **Data & logs:** `DataTable`, `CodeBlock`, `LogBlock`, `Timeline`, `Badge`
- **Overlays & feedback:** `Drawer`, `Dialog`, `ToastRegion`
- **Async states:** `LoadingState`, `EmptyState`, `ErrorState`

Add examples to `frontend/src/ui/examples.tsx` when introducing a primitive or variant; keep that catalog out of production routes.

## Cross-dashboard drilldowns

Shared route state uses query parameters (`frontend/src/routeState.ts`): `tab`, `turn`, `session`, `atom`, `issue`, `job`, `filter`, `from`, `to`, `channel`, `event`, `target`, `q`, and `path`. Shared link helpers strip secret-bearing query keys (API keys, tokens, passwords, credentials, authorization headers) before building URLs.

Standard drilldown links:
- **Ops failures/events** → `/turns?filter=failure&event=...&channel=...&q=...`
- **Turn SAGA calls** → `/saga?tab=atoms&turn=...&atom=...&target=saga-call-N` (or SAGA search if no atom ID)
- **SAGA atoms** → `/turns?turn=...&session=...` and `/turns?channel=...`
- **Tasks/Worklink issues** → `/turns?issue=...&filter=...&q=...` and `/ops?tab=chainlink&issue=...`
- **Scheduler jobs/pollers** → `/turns?job=...&filter=...&event=...&channel=...&q=...` and `/ops?tab=scheduler&job=...`
- **State/Memory files** → `/turns?path=...&filter=...&q=...` and `/chat?path=...&channel=...&q=...`

Missing or not-yet-loaded targets must render an explicit empty or error state rather than selecting unrelated data.

## Accessibility rules

- Give every `Tabs` instance a concise `label` (arrow keys, Home, and End are built in).
- Provide `open` and `onClose` on `Dialog` and `Drawer` (Escape closes, focus traps while open, and focus returns to the opener).
- Use `ErrorState` (`role="alert"`) for failed requests and `ToastRegion` (polite live region) for transient feedback.
- Respect `prefers-reduced-motion` in any custom animation.
