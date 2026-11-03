# Route plotter endpoint + Patreon-style entitlement gate

Status: **Layer 1 shipped** (endpoint live, gated by access key + date cutover).
Layer 2 (real Patreon OAuth) is specced below and unblocked once Patreon app
credentials exist.

See also `docs/route-plotter-plan.md` (algorithm) and the memories
`route-plotter`, `neutron-void-slabs`.

## What shipped (Layer 1)

### `api/routing.py` — the solver
- `NeutronIndex`: in-memory scipy `cKDTree` of ~5M neutron stars (~120 MB),
  built once from `SELECT ... WHERE mainstar IN ('N','Neutron Star')`.
- `solve_route(index, src, dst, jump_range, fetch_stars_within, width=None)`:
  directed **beam search** over boosted jumps (≤ `4·jump_range`) with
  **entry / mid / exit bridging** (regular ≤ `jump_range` jumps) across the
  neutron voids — notably the galaxy-spanning `x≈0` / `z≈0` "black cross"
  slabs. Adaptive beam width (3 short / 10 long). Safety caps on total jumps
  and bridge-star queries. DB access is injected (pure + unit-testable).
- Validated against spansh on the real DB: Colonia→Juenoi **41 jumps**
  (spansh 42), Sol→Colonia **149** (spansh 157), both <1 s.

### `api/entitlements.py` — reusable gate
- `FEATURES` registry (one row per gated feature) + `require_entitlement(key)`
  FastAPI dependency. Logic: `now >= public_after` → open to everyone
  (auto-release); else require a valid access key (Layer 1) or a Patreon
  session (Layer 2). Blocked → `403` with a structured, frontend-friendly body
  (how to get in, when it opens, Patreon URL).
- Unparseable `public_after` fails **closed** (stays gated).

### `api/systems.py` — wiring
- Background index build at startup (`ROUTE_PREBUILD=1`, default on); lazy
  build + `503 Retry-After` while warming. Solve runs in a threadpool
  (`asyncio.to_thread`) behind a small concurrency semaphore; bridging reuses
  one pooled connection per solve.
- Endpoints:
  - `GET /route?from=<name|id64>&to=<name|id64>&range=50` → spansh-shaped
    JSON (`jumps[]` + totals). Names resolved via `fetch_system_from_db`,
    falling back to EDTS `system.from_name` for unscanned procedural systems.
    Guarded by `Depends(require_entitlement("route"))`.
  - `GET /route/status` → public: gate status + index readiness (frontend
    uses this to show the "early access" badge and warm state).
  - `POST /admin/route/rebuild-index` → admin-only; rebuild after ingestion.

### Env vars
| var | default | meaning |
|---|---|---|
| `ROUTE_PUBLIC_AFTER` | `2026-11-14` | date the route feature opens to all |
| `ROUTE_ACCESS_KEYS` / `ENTITLEMENT_KEYS` | — | comma-sep keys (hand to patrons/selected members) |
| `ROUTE_MIN_TIER` | `supporter` | Patreon tier required during the window (Layer 2) |
| `ROUTE_PREBUILD` | `1` | build the neutron index at startup |
| `ROUTE_CONCURRENCY` | `2` | max concurrent solves |
| `ADMIN_TOKEN` | — | always unlocks gated features + rebuild endpoint |

Access key is passed as `x-route-key:`, `Authorization: Bearer`, or `?key=`.

### Early-access operating procedure (now → 2026-11-14)
1. Set `ROUTE_ACCESS_KEYS` to one or more secrets.
2. Post one key in a **patrons-only** Patreon post; hand distinct keys to
   selected members (distinct = revoke/trace individually).
3. On 2026-11-14 the gate opens automatically — no deploy needed.

## Layer 2 — Patreon via the main site's identity (SHIPPED)

EDGIS does **not** re-implement Patreon OAuth. The main PHP site
(`elitedangereuselight/patreon.php`) already does the OAuth linking once and
sets an opaque `ED_LOGGED_CMDR_ID` cookie; satellite apps forward that cookie
to a site identity endpoint (e.g. `outils/mini-shipinteriors-cmdr.php`, which
returns `{"cmdr": ..., "patreon": bool}` computed by `patreonCmdrIsSupporter()`
— the relay key only gates extra fields). EDGIS reuses that exact pattern.

- `api/patreon_auth.py`: `resolve_patron(request)` reads the shared cookie,
  calls `EDGIS_IDENTITY_URL`, caches the answer per-worker for
  `EDGIS_IDENTITY_TTL` seconds, and returns
  `{"entitled": bool, "name": str, "tier": str|None}` (or `None` for a guest /
  unreachable site → falls back to the access key).
- `api/entitlements.py`: the gate dependency is async and calls a registered
  patron resolver when gated and no valid key is present
  (`set_patron_resolver`, wired to `patreon_auth.resolve_patron` in
  `systems.py`). Grant order: public → access key → patron.
- `GET /auth/me`: `{authenticated, patron, name, tier, login_url}` for the UI.

A patron who linked their account on the main site is therefore recognised in
EDGIS automatically, with **no new OAuth client, redirect URI, or client
secret** in this project.

### Config (maintainer)
| var | meaning |
|---|---|
| `EDGIS_IDENTITY_URL` | site identity endpoint returning `{cmdr, patreon}` (empty ⇒ Layer 2 off, key gate only) |
| `EDGIS_RELAY_KEY` | optional `X-Relay-Key` (not required for the `patreon` flag) |
| `EDGIS_IDENTITY_TTL` | identity cache seconds (default 60) |

**Requirement:** EDGIS must be served on a domain that carries the
`ED_LOGGED_CMDR_ID` cookie (same site / parent domain). If EDGIS is ever hosted
cross-domain, fall back to real OAuth in EDGIS (campaign `14879976`; authorize
`https://www.patreon.com/oauth2/authorize`, token `.../api/oauth2/token`,
identity `.../api/oauth2/v2/identity`; scopes
`identity identity[email] identity.memberships`; entitled = campaign member
with `patron_status ∈ {active_patron, pending_patron}` and tier ≠ follower).

### Still optional
- Selected-members allowlist for non-patrons → carried by the Layer 1 access
  keys for now (hand a key to hand-picked people).

### Future features that reuse this gate
Add a row to `FEATURES` and `Depends(require_entitlement("<key>"))`. Nothing
else. (e.g. galactic-hunt body search.)
