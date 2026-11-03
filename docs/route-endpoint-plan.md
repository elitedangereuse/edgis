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

## Layer 2 — real Patreon OAuth (TODO, unblocked by credentials)

Goal: swap the entitlement *source* so patrons authenticate with Patreon and
`/route` (plus future gated features) unlock automatically — no code change to
the endpoints (they already `Depends(require_entitlement(...))`).

Mirror the existing PHP app (`elitedangereuselight/patreon.php`):
- **Campaign ID**: `14879976`.
- **OAuth**: authorize `https://www.patreon.com/oauth2/authorize`, token
  `https://www.patreon.com/api/oauth2/token`, identity
  `https://www.patreon.com/api/oauth2/v2/identity`. Scopes (space-sep):
  `identity identity[email] identity.memberships`.
- **Identity query**: `include=memberships,memberships.campaign,memberships.currently_entitled_tiers`,
  `fields[member]=patron_status,currently_entitled_amount_cents,lifetime_support_cents,...`,
  `fields[tier]=title,amount_cents`.
- **Entitled** = membership for campaign `14879976` with
  `patron_status ∈ {active_patron, pending_patron}` and tier ≠ follower.
  Tier ladder: follower < supporter < elite < triple_elite.

Build:
1. `GET /auth/patreon/login` → redirect to authorize (CSRF `state` cookie).
2. `GET /auth/patreon/callback` → exchange code (httpx), fetch identity,
   compute entitlement, set a **signed session cookie** (JWT/HMAC — `hmac`
   is already imported; env `SESSION_SECRET`), redirect back to the app.
3. Middleware reads the cookie → `request.state.patron = {entitled, tier, name}`.
   `entitlements._patron_is_entitled` already consumes exactly this shape.
4. `GET /auth/me` → current entitlement; `POST /auth/logout`.
5. **Selected-members allowlist** (`PATRON_ALLOWLIST` = Patreon user IDs) for
   hand-picked non-patrons; carry over the Layer 1 keys as a fallback.

### What only the maintainer can provide
- Register an OAuth client → `PATREON_CLIENT_ID`, `PATREON_CLIENT_SECRET`
  (patreon.com/portal/registration/register-clients).
- Set redirect URI to `https://<prod-domain>/auth/patreon/callback`.
- Confirm which tier(s) grant access and the prod domain.
- Generate `SESSION_SECRET`.

### Future features that reuse this gate
Add a row to `FEATURES` and `Depends(require_entitlement("<key>"))`. Nothing
else. (e.g. galactic-hunt body search.)
