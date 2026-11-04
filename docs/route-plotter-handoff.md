# Route plotter — problem definition & handoff (fresh session)

Written 2026-11-04 to reset with a clear problem statement after a long build
session. Read this first; then `docs/route-plotter-plan.md` (original algorithm
notes) and `docs/route-endpoint-plan.md` (endpoint/auth). Memory files:
`route-plotter`, `neutron-void-slabs`, `patreon-entitlement-layer`.

## 1. The problem (one line)

**Plot a minimum-jump neutron-boosted route between two Elite Dangerous systems,
in ~sub-second to a few seconds, at or above spansh's route quality, served from
EDGIS's own data.**

Mechanics that define it:
- A ship has a **jump range J**. Normal jump ≤ J.
- Flying through a **neutron star's** jet cone supercharges the next jump to
  **≤ 4·J** (one boosted jump, then you're un-charged again).
- So a good route = chains of boosted neutron→neutron hops, joined by stretches
  of normal ("bridge") jumps where neutrons are too sparse.
- **Jump count is the metric** (time/fuel in-game). spansh is the quality bar.
- The galaxy's neutron distribution has structure: dense disk, plus two
  galaxy-spanning **neutron-free slabs** at x≈0 and z≈0 (the "black cross", see
  `neutron-void-slabs`). Sol sits in that cross.

### Scope question to decide FIRST (drives everything)
spansh **precomputes the whole galaxy's jump graph server-side**. We compute
on-demand (in-memory neutron KD-tree + PostGIS for other stars). On-demand
**cannot** bridge galaxy-spanning *sparse* routes live (e.g. Sol→Beagle Point,
65 000 ly to the rim — measured 70–203 s and still failing; see §4).

**Recommended scope:** excel at the common/dense cases (bubble ↔ Colonia ↔
Sgr A*, moderate routes) and the short-sparse cases; for extreme galaxy-spanning
sparse routes, **fail fast and show spansh's answer** (the UI already does this).
Don't try to out-spansh the 0.1% of routes that genuinely need precompute —
that's where all the complexity and all the failures came from.

## 2. What's deployed & working (don't re-break)

Staging: `https://edgis-staging.elitedangereuse.fr/plotter` (prod NOT rolled
out yet — see §6). Shared code dir `/mnt/data/trilateration` on braben; prod =
`edgis.service`:8383, staging = `edgis-staging.service`:8384.

- **Endpoint** `GET /route?from=&to=&range=50` → spansh-shaped JSON. Also
  `/route/status`, `/spansh/route` (gated proxy for comparison), `/auth/me`,
  `POST /admin/route/rebuild-index`. UI at `/plotter`.
- **Entitlement gate** (`api/entitlements.py`): key + date cutover now, Patreon
  cookie (Layer 2) wired. Early-access until `ROUTE_PUBLIC_AFTER=2026-11-14`.
- **Redis full-route cache** (keyed incl. range + "index version" = the neutron
  *count*, so a rebuild landing on the same count could serve stale hits).
  ~37× on hits.
- **Trace log** `/mnt/data/trilateration/route_trace.jsonl` (ok/void-stuck/
  not-found/warming/spansh) — the primary debugging tool, grep it.
- **Solver** `api/routing.py`: in-memory `NeutronIndex` (cKDTree of ~5M
  neutrons, built at startup) + the three algorithms below.
- UI: EDGIS theme, per-row copy, spectral + fuel-scoopable icon, spansh compare
  with time delta, and a **compact/all-jumps** toggle (compact = neutron
  waypoints + dest, the systems you plot in-game).

Test: key `edgis_MSBQ_0nifxtBW9bIPfjG5k4YzBgCwdq8` (staging), or log in on
`cutter.elitedangereuse.fr` then open staging `/plotter`.

## 3. The solver today — and the complexity to review

Three algorithms, selected by `_solve_route_sync` (in `api/systems.py`, not
routing.py): the **beam always runs first**; on short routes
(`straight < ROUTE_MARCH_MAX_LY`, env var, default 4000 ly) graph and march are
then tried and replace the beam result only if strictly fewer jumps. Long
routes: beam only.

1. **`solve_route` (beam)** — layered beam over neutrons (keep W closest-to-dst
   per layer) + greedy **bridging** (`_nearest_star_toward`, entry/mid/exit with
   stall detection). Great on dense/long routes (Sol→Colonia 150 beats spansh
   157, ~1000× faster). **The bridging is the tangled part and the source of the
   `void-stuck` failures.**
2. **`graph_route`** — min-jumps **A\* over an in-memory neutron graph** (boost
   edge cost 1 if ≤4J; regular travel cost `ceil(dist/J)` analytic; heuristic
   `ceil(remaining/4J)`), then `_realize_sequence` turns the neutron sequence
   into legs (bridging only the chosen regular segments). Near-spansh on short
   routes; returns `None` on long routes (too many candidates). **Elegant — this
   is the most promising single engine.**
3. **`greedy_march`** — unified greedy march (boost 4J when on a neutron else J).
   Now largely **dominated by `graph_route`**; strong candidate to **delete**.

**Complexity review (my recommendation):** collapse toward **one engine**. The
neutron-graph A* (#2) models the whole problem cleanly (regular + boost,
analytic regular cost) and matched spansh on short routes. Investigate making it
THE solver for all ranges by **bounding the candidate neutron set** (corridor /
k-nearest toward dst) so it stays fast on long routes too — potentially
replacing the beam, the march, AND the greedy bridging. If the beam must stay
for very long dense routes, keep just beam + graph and drop march.

## 4. What works vs what doesn't (measured, from traces)

| class | example | result |
|---|---|---|
| dense / long | Sol→Colonia 50 | **150 (spansh 166) — win**, <1s |
| dense / long | dhathaarib→synairaae 80 | **138 (147) — win** |
| short sparse | Col173→HIP26176 50 | 29 (spansh 25) — close (was 77) |
| short sparse | Cubeo→Col173 50 | 24 (23) — close |
| same system | Lave→Lave | **0 ✓** (fixed; spansh 0) |
| **long sparse (rim)** | **Sol→Beagle 50/80** | **void-stuck (fail) — spansh 631** |
| long rim (jumps) | Sol→Beagle 90 | 332 (spansh 260) — drift |

**The one real open problem: long sparse / rim routes.** They either `void-stuck`
(greedy bridging dead-ends; a ≤J path exists but local search can't find it live)
or drift (beam takes short zig-zag hops). Both stem from the same thing: the
**beam doesn't reach far enough via neutrons before the sparse stretch**, leaving
too much to bridge. Getting the beam closer to the target would shrink the bridge
until it's tractable — the shared fix for both the failures and the drift.

### Dead ends — do NOT repeat
- **Live region-A*/Dijkstra bridging** over the star field (`fetch_box` + local
  search) to fix `void-stuck`: tried and reverted. 70–203 s, still failed, worse
  than the clean fast-fail (~1.4 s). Galaxy-spanning sparse bridging is a
  precompute problem, not a live-search one.
- Wider beam W: saturates by ~10, doesn't fix drift.
- Lookahead in a unified *beam*: same result as greedy march (lookahead isn't
  the gap; min-**jumps** cost search is — hence graph_route).

## 5. Directions for the next session (pick a lane)

1. **Simplify to one engine (recommended first step).** Try making `graph_route`
   (neutron-graph A*) the sole/primary solver with a bounded candidate set.
   Measure vs the beam on the trace routes. If it holds, delete march (and maybe
   the beam) + the greedy bridging. Big complexity reduction.
2. **Long-route reach/drift.** Improve the neutron search so it reaches closer to
   the rim with longer, straighter hops (A*/weighted-A* min-jumps over neutrons,
   or a progress-maximizing frontier). Fixes Beagle drift AND shrinks the bridge
   so rim routes stop `void-stuck`-ing.
3. **Decide the galaxy-spanning-sparse scope** (§1). If "fail fast + show
   spansh" is acceptable, lock that in and stop chasing those routes.
4. Only after the above: precompute (neutron adjacency graph for common ranges)
   if you want to serve the extreme routes natively and/or go even faster.

## 6. Practical pointers

- **Prod rollout pending:** set `EDGIS_IDENTITY_URL=https://elitedangereuse.fr/outils/edgis-cmdr.php`
  in `edgis_service.sh`, add `numpy`/`scipy` + `ROUTE_ACCESS_KEYS` if wanted,
  restart `edgis.service`. (Staging wrapper already has identity + test key.)
- **Deploy:** `cd api && bash cicd/deploy.sh staging` (rsyncs an allowlist — keep
  `routing.py`/`entitlements.py`/`patreon_auth.py`/`static/route.html` in it;
  restarts the service → ~13 s index rebuild → 503 while warming). No pip step;
  deps are manual in the venv `/mnt/data/trilateration/bin/pip`.
- **braben access:** `ssh braben` (= debian@edgis.elitedangereuse.fr:444, the DB
  + app box). DB `dbname=systems` (PostGIS). Offline prototyping venv:
  `/tmp/plotter-venv` (`sudo -u postgres`). Scratch prototypes: `/tmp/graph.py`
  (neutron-graph A*, the promising one), `/tmp/vgraph.py`, `/tmp/exp.py`.
- **Traces:** `ssh braben 'cat /mnt/data/trilateration/route_trace.jsonl'` — the
  go-to for "why did route X do Y". Note: uvicorn logs do NOT reach journald on
  this service; the trace file is the source of truth.
- **Tests:** `cd api && ROUTE_PREBUILD=0 .venv/bin/python -m pytest tests/ -q`.
- **Branch** `feat/route-plotter` (not pushed; commit locally only — the user
  pushes). `~/ed` (PHP site) has the cookie + `edgis-cmdr.php` changes, deployed.

## 7. Semantics notes (easy to get wrong)
- spansh's `total_jumps` field = **waypoint count**, not physical jumps; real
  jumps = **sum of per-leg `jumps`**. Always compare on physical jumps.
- Jump count: a zero-distance "arrive" (from==to) must be **0** jumps (fixed in
  `_finalize`).
- Fuel-scoopable = spectral class in **KGBFOAM**, matched as `^[KGBFOAM]($| |\()`
  (excludes Black Hole, MS-type, white dwarfs).
