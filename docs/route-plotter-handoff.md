# Route plotter — problem definition & handoff (fresh session)

Written 2026-11-04 to reset with a clear problem statement after a long build
session. Read this first; then `docs/route-plotter-plan.md` (original algorithm
notes) and `docs/route-endpoint-plan.md` (endpoint/auth). Memory files:
`route-plotter`, `route-plotter-tester-feedback`, `neutron-void-slabs`,
`patreon-entitlement-layer`, `deploy-allowlist-ed3d-gotcha`, `go-easy-on-spansh`.

## 0. CURRENT STATE & ROADMAP (updated 2026-11-07)

### NEXT SESSION: START HERE (handoff 2026-11-07, end of a long session)

**User will START with the deferred BODY-CARD items** (lookup tool, in
`index.html` `renderBodyDetailCard`):
1. Render MATERIALS with grade icons like the sysmap does (reuse
   `static/js/sysmap_materials.js` + `sysmap.js` material rendering) instead of
   the raw JSON block the card shows now.
2. Render `parents` as a clickable TREE (each body clickable ->
   `fetchBodyDetails`).
   GOTCHA: `index.html`'s `tailwind.css` is PURGED (no `grid-cols-2/3`, limited
   arbitrary values), so the card uses INLINE styles on purpose; keep doing that.
   The card already does: friendly star type (`getHumanReadableStarType`, trailing
   " Star" stripped), humanized labels, number separators, readable colors, a
   Back button (`backToBodiesList`).

**Then the route-plotter OPEN WORK, priority order:**

A. **SCOOP-STOP PREFERS NEUTRON+SCOOPABLE** (bounded fuel fix; likely recovers
   most of the tester's 46->43 gap; does NOT need the full planner). User's
   design: two cases -- (1) scoop at a system whose PRIMARY is scoopable KGBFOAM
   WITH a neutron companion, or (2) a NEUTRON primary WITH a scoopable KGBFOAM
   companion. Look up the BODIES of the elected neutron waypoints to find a
   scoopable companion: arrive at the neutron, supercharge, fly to the KGBFOAM
   companion to scoop, jump out -- refuel WITHOUT leaving the highway.
   `fsd.enforce_fuel_safety` today diverts to the nearest plain KGBFOAM main-star
   (2 jumps, breaks the chain). Uses the same `bodies`-table data layer as
   [[companion-neutrons]]. See [[route-plotter-tester-feedback]] (fuel-mode
   comparison).
B. **COMPANION NEUTRONS** -- engine core DONE + committed (`f37c3dc`, NOT
   deployed): `NeutronIndex.arrival_ls` + `graph_route(companion_max_ls=)` filter
   (default 0 = byte-for-byte unchanged; 4 tests). Partial index
   `idx_bodies_companion_neutron` BUILT (5.3 MB; 174.9k companions, 15.7k <=100
   Ls). REMAINING: `systems.py` combined fetch/build (main + companions in ONE
   index), endpoint `companion_max_ls` param + cache key (only when >0), UI
   (max-Ls field + "neutron at X Ls" annotation + copy `arrival_ls` onto the leg
   in realization). Full plan in [[companion-neutrons]].
C. **FUEL-AWARE PLANNER (range grows as fuel burns)** -- the big one; matches the
   spansh Galaxy Plotter jump count (tester: EDGIS refuels jump 28 / 46 jumps vs
   spansh 31 / 43). `graph_route` plans at a FIXED full-tank range; make it
   fuel-state aware (search over position+fuel) OR a pragmatic effective-range
   interim. Spansh's two refuel modes are captured in
   [[route-plotter-tester-feedback]].
D. **BACKLOG:** WebGL neutron-cloud spike -> worker + streaming + gzip
   ([[galaxymap-perf]]); `id64` on route legs for the spansh-format export;
   white-dwarf boost (task #8, [[route-plotter-tester-feedback]]); EDMC plugin
   loadout-relay + auto-tick progress + fuel sound alert ([[edmc-plugin]]);
   braben folder cleanup ([[braben-server]]).

**Shipped this long session** (git + the dated blocks below have detail; memories
updated): FSD reserve-mass range fix (matches EDSY); spansh JSON export shape +
CSV export; source row #0; share button + the deep-link prefill fix (deferred
module vs deferred script order); cumulative done-checkboxes; per-leg fuel-risk
markers; jump-count fix (the hop that LANDS on a neutron counts as neutron, not a
bridge); full EDHM ship-name map; friendly star names + adaptive fuel-scoop icon;
removed the public Spansh-refresh button + endpoint; body-detail CARD replacing
the table; `fuel_safe` now in the route trace (`route-fuel` lines); swap From/To
button (+ auto re-plot); auto-supercharge on fit import (Caspian + MKII FSD = 6x);
idle-in-transaction LEAK FIXED in `feeders/spansh_dump_bodies_ingestor.py` (was
blocking CONCURRENTLY/VACUUM, [[braben-server]]); companion-neutron partial index
built CONCURRENTLY. The em dash is now BANNED by a PreToolUse hook ([[no-em-dash]]).

### SESSION HANDOFF 2026-11-07 (earlier this session)

Three fixes from tester feedback; committed + DEPLOYED (staging+prod). See memory
`[[fsd-reserve-mass]]`.

1. **FSD range now matches EDSY/the game exactly (reserve-mass bug).** Jump mass
   is `UnladenMass + main_fuel + cargo`; the reserve tank is NOT counted. We were
   adding it (`base_mass = unladen + reserve`), so every advertised range ran
   ~0.49 t heavy vs EDSY (tester's discrepancy: our 67.58/60.34 vs EDSY
   67.72/60.45). Verified to 6 decimals against the game's own `MaxJumpRange`
   field and EDSY's `getJumpDistance` (source in `~/edgis/edsy.org.har`). Fix:
   `fsd.parse_loadout` sets `base_mass = unladen` (reserve kept as `reserve_size`
   only). spansh's frontend uses the other convention (folds reserve into
   base_mass), so `/spansh/galaxy-route` in `systems.py` adds `reserve_size` back
   to stay apples-to-apples. Also fixed two `FSD_TABLE` optmass typos (SCO 6A
   `2.0`->`2000.0`, 7A `3.0`->`3000.0`; only bit un-engineered drives since the
   FSDOptimalMass modifier normally overrides). Tests tightened to assert the
   exact EDSY values; 224 pass.
2. **Supercharge dropdown colors.** The native `<select>` popup rendered the
   unselected option as near-invisible light text on the UA's white. `route-panel.css`
   now forces dark bg + light text on every `#panel-route select option`.
3. **Per-leg fuel-risk markers in the results table.** A red warning triangle +
   tinted row on any leg that risks stranding (`fuel.stranded_at`) or is
   over-range at that fuel level (`fuel.over_range_at`); indices come straight
   off the `/route` fuel report and map to the exact row (full mode) or the
   containing waypoint (compact mode). Complements the summary fuel verdict bar.
   BACKLOG (user asked): mirror this in the EDMC plugin as a sound alert /
   indicator when the active route is unsafe (see `[[edmc-plugin]]`).
4. **Export: one button + format picker (JSON/CSV).** Replaced the single
   "Export JSON" button with an Export button + a format `<select>` (spansh JSON /
   CSV), format persisted in localStorage. New `toCsvRoute` emits a full per-jump
   CSV (source row first, RFC-quoted). "Copy route" unchanged (clipboard, not a
   download).
   **JSON now mirrors spansh field-for-field** (`toSpanshRoute`): the full job
   wrapper (created_at/job/parameters/state/status/updated_at + result.job/via),
   string-typed range/efficiency/supercharge_multiplier, full-precision
   distances, and -- the real bug the tester hit -- `distance_jumped` is the
   straight-line between consecutive WAYPOINTS (not summed flown LY) and
   `distance` = straight_line_ly at full precision. Verified vs a real spansh
   Sol->Maia result. **KNOWN GAP (needs backend):** `id64` is null on every
   waypoint -- our realized legs (`routing._leg` / neutron index / bridge DB
   fetches) don't carry id64, so the client can't fill it. spansh has real
   id64s. Populating id64 through realization (and source/dest id64 on the
   `/route` response) is the follow-up to make the export fully importable into
   tools that key on id64.

### SESSION HANDOFF 2026-11-06

All work below is **committed and DEPLOYED** (staging+prod) unless noted. Memory:
read `[[edmc-plugin]]` and `[[route-plotter-tester-feedback]]` too.

**Fuel-aware routing — shipped:**
- `api/fsd.py`: model + `parse_loadout(slef, cargo)` + `simulate_fuel` +
  `fuel_report` + `enforce_fuel_safety` (scoop-stop insertion = the no-stranding
  guarantee; inserts a divert-to-nearest-scoopable-and-back, +2 jumps/detour).
  **Cargo-aware**: `FuelParams.cargo` folds into mass (verified Cobra 6t ->
  67.72->65.9 ly).
- Endpoint: `POST /route` (SLEF `loadout` + `cargo` + `fuel_safe`, runs
  enforcement in `_enforce_fuel_sync` on the cached ship-agnostic geometry),
  `POST /route/ship` (parse-only, cargo-aware), `POST /spansh/galaxy-route`
  (spansh exact plotter, `refuel_every_scoopable=0` = optimal mode, cargo folded
  into base_mass). `GET /route` unchanged. 214 tests pass.
- Fixed pre-existing 500: EDTS `Vector3.__bool__` returns a float ->
  `_resolve_route_endpoint` truthiness check crashed on any not-in-DB procedural
  dest; now `is not None`.

**Plotter is now EMBEDDED in the index** (not a separate page). `/` Tools menu ->
"Route plotting" shows an iframe to `/plotter?embed=1` (transparent body, glass
blends with the index). `/plotter` redirects to `/?tool=route`. Deep-link params
`?tool=route&from=&to=&cargo=` pre-fill (index forwards them to the iframe). UI
redone to match the index: From/To stacked with blue arrow icons (from.svg/to.svg
in ~/edgis), Range+Supercharge row, one bottom actions row (Plot / vs Neutron /
vs Galaxy -- vs Galaxy only shows with a SLEF), flat results table matching the
neighbors tool (white header, visible action buttons), spansh compare labelled
"Neutron Plotter" / "Galaxy Plotter" + trace `tool=` field, compare line above
the actions, early-access key moved into the top banner (collapses once set),
thin "access via key/Patreon/hunter" indicator (auto-hides when public), EDGIS
hero-logo animates while plotting, Plot button warming-spinner + self-reactivate
poll, ship name on the Ship & fuel summary, Cargo (t) field.

**EDMC plugin (NEW project, its own git repo):**
`~/.local/share/EDMarketConnector/plugins/EDGIS-plugin/` -- copied from the
SCO/Icarus plugin, stripped, package renamed `edgisplotter` (the
`elitedangereuse` name collided with the SCO Cooldown plugin -> rendered twice).
Reads live system/loadout/cargo/fuel + the targeted system (`Status.json`
`Destination`, `Body==0` = a remote system). "Plot & copy next ★" computes the
EDGIS route and copies the next neutron stop to the clipboard; "Open plotter"
opens `/?tool=route&from=&to=&cargo=`. Needs the access key in prefs. See
[[edmc-plugin]]. NEXT: backend relay for one-click loadout auto-fill.

- **FIXED 2026-11-06 (plugin commit 47599ed):** tester's "EDGIS 8 jumps vs game
  6" (Kaupolock->Maia) was NOT the solver -- server returns 6 for the real
  inputs. EDMC does not replay the login `Loadout` to plugins during startup
  catch-up, so an EDMC attached mid-flight had no fit and the plugin silently
  plotted at `range=50` (-> 8). Fix: persist the fit to EDMC config + restore on
  start (ShipID-guarded) + UI tells the user to relog when no fit. Verified
  live. Alt fit sources (cAPI, monitor.ship, Status/ModulesInfo.json) all lack
  the mass/range aggregates `parse_loadout` needs; the `Loadout` event is the
  only complete live source. Detail + ruled-out paths in [[edmc-plugin]].

- **LIVE-TEST BATCH 2026-11-06 (plugin commit 129cf4e):** sticky destination
  (holds the final system across neutron hops; captured at plot time, not from
  the dashboard); boost-aware `next_waypoint` (when the first jump is
  `type=="boost"`, copy that jump's target so the supercharge lands where EDGIS
  planned, not a far next-neutron); clipboard fix for WINE/Proton (Tk serves a
  stale value to the game -> also push to xclip/wl-copy); UI polish (tk.Button
  for theming, EDGIS logo, trimmed status line, per-route debug log). All
  verified in a real Synuefe->Legacy neutron run. Detail in [[edmc-plugin]].
- **BACKLOG -- supercharge carry (Buckyball carrier):** supercharge persists
  through dock + fleet-carrier jump, so you can be charged in a NON-neutron
  system. Plotter only boosts from neutron sources -> misses it. Plugin can
  detect it (JetConeBoost sets charge+mult, FSDJump consumes, CarrierJump/Docked
  keep it); backend needs a boosted source edge in `graph_route` + cache-key
  plumbing. Niche; not built. Detail in [[edmc-plugin]].

**NEXT / open (priority order):**
1. **White-dwarf boost support (task #8)** -- the live test proved it: the game's
   2-jump route to Lave used **LP 790-29 (a DQ white dwarf, ~85 ly boosted hop)**;
   EDGIS is neutron-only -> 3 jumps. Add white dwarfs as boost nodes (3x on the
   Caspian) to match the game. THE routing win now.
2. EDMC plugin **loadout relay** (POST state keyed by key -> plotter "Load from
   game") for full one-click auto-fill; then plugin auto-update.
3. Range-grows-as-fuel-burns IN THE PLANNER + the tester's mode-0 algorithm
   (refuel-only-when-needed, prefer neutron+scoopable); reserve/margin param.
4. FSD synthesis (#13), refuel-mode UI toggle, live current-fuel (plugin).

### earlier state

**Status: SHIPPED TO PRODUCTION and in external testing.**
- Prod: https://edgis.elitedangereuse.fr/plotter (edgis.service:8383). Staging:
  https://edgis-staging.elitedangereuse.fr/plotter (edgis-staging.service:8384).
  Prod+staging SHARE the code dir `/mnt/data/trilateration` (deploying staging
  writes the files; the prod deploy mostly just restarts). `ssh braben`.
- Explorer/tester key: `edgis_EXPL_RD7gDewyKvKLaY2EOwQ6hbA9EX3M` (+ old
  `edgis_MSBQ_0nifxtBW9bIPfjG5k4YzBgCwdq8`). Deploy: `cd api && bash
  cicd/deploy.sh staging` then `prod`. deploy.sh = HARDCODED file allowlist
  (add new files to it or they don't ship, see [[deploy-allowlist-ed3d-gotcha]]).
  Trace log: braben `/mnt/data/trilateration/route_trace.jsonl` (archives
  `route_trace-archive-*.jsonl`). Tests: `cd api && ROUTE_PREBUILD=0
  .venv/bin/python -m pytest tests/ -q` (203 pass). Tester has shared access.

**Engine:** `graph_route` (corridor A* + gap edges + greedy/capsule bridging +
blacklist reroute), beam fallback. Beats spansh **Neutron Plotter** everywhere;
beats spansh **Galaxy/exact Plotter** on speed but LOSES it by a few jumps
(fuel-aware), which is the current frontier (see fuel work below).

**Shipped features:** permit exclusion by NAME (LoreExplorer source, no spheres),
Caspian 6x supercharge (`supercharge` param + ship selector), phased entitlement
waves (key now / paid 7 Nov / follower+hunter 13 Nov / public 30 Nov),
in-flight solve coalescing, full UI pass (index-matched buttons/footer/pill,
compact toggle, per-row actions, spansh-logo compare, Don't-Panic galaxymap
preloader, consistent map toolbars, remembered range/ship).

**ACTIVE WORK — fuel-aware routing (task #12, the Galaxy-Plotter-parity play):**
- DONE + committed: `api/fsd.py` = validated ED FSD fuel model (range grows as
  the tank empties) + `parse_loadout()` (EDSY/SLEF -> FuelParams, reproduces
  spansh's exact params) + `simulate_fuel()` (stranding detection: burns fuel,
  refuels at scoopable KGBFOAM landings, neutrons/white-dwarfs never scoopable).
  Reverse-engineered from the saved HAR `~/edgis/spansh.co.uk_exact_plotter.har`
  (request params + Coriolis FSD table in the JS bundle).
- DECIDED (user 2026-11-05): ship input = **paste EDSY/SLEF** first (FDev-API
  fetch from elitedangereuse.fr later); **fuel-safe ON by default**, margin =
  always keep enough fuel to reach the nearest scoopable star (conservative,
  never stranded).
- DONE + committed (2026-11-05, commit 98f2834): **UI + endpoint plumbing +
  fuel analysis**. `fsd.fuel_report` (safe/stranded verdict with a 1-jump divert
  margin) + `fsd.ship_summary` (parse-only). Endpoint: solve core refactored into
  `_solve_route_cached` (shared, SHIP-AGNOSTIC geometry cache + coalescing); new
  `POST /route` (SLEF `loadout` + `fuel_safe` in a JSON body -> attaches a fuel
  report on top of the cached route) and `POST /route/ship` (parse-only). GET
  `/route` unchanged. UI: "Ship & fuel" paste field (auto-fills range), fuel-safe
  toggle, per-route fuel verdict line. `fsd.py` added to deploy.sh allowlist.
  Also shipped (commits 762fc41 UI/export, parse hardening, 403 render fix):
  spansh-format JSON export, results table restyled to the neighbors palette +
  sticky-header bleed fix, parse_loadout never raises (422 not 500), ship-import
  errors show the message not "[object Object]". 213 tests pass.
  DEPLOYED to staging + prod 2026-11-05, end-to-end verified (GET source_coords,
  POST /route/ship incl. 422 hardening, POST /route fuel report, UI markers).
  GOTCHA LIVED OUT: a `deploy.sh staging` writes static files to the SHARED
  `/mnt/data/trilateration`, so the new UI went live on prod immediately while
  prod's Python was still old (POST endpoints 404/405) -- prod needed an
  `edgis.service` restart (`deploy.sh prod`) to match. Restart both when a change
  spans static + Python.
- DONE + DEPLOYED (2026-11-05, staging+prod): **engine enforcement** — the real
  fuel-safe guarantee. `fsd.enforce_fuel_safety` walks the realized legs tracking
  the exact tank and, before any jump that would leave < one-jump reserve ahead
  of a non-scoopable landing (or that the tank can't afford), diverts to the
  nearest scoopable KGBFOAM star and back (two normal jumps, always valid since
  low fuel = long range), refuelling. `_enforce_fuel_sync` (systems.py) runs it
  as a DB post-step on the cached, ship-agnostic route (scoopable fetch =
  `systems_big WHERE mainstar ~ '^[KGBFOAM]'`, nearest-first, permit-aware),
  recomputes totals, attaches `fuel.scoop_stops`+`enforced`. POST /route threads
  `fuel_safe`. Proven geometry untouched: safe routes pass through unchanged,
  sparse no-scoopable regions reported honestly (safe=false/unsafe_at). VERIFIED
  LIVE: Cobra Sol->Colonia report-only strands@31 (min_fuel -1.28) -> enforced
  169 jumps (143 + 13 scoop stops x2), safe, min_fuel 3.18; Lave->Leesti enforced
  = 0 stops (no bloat). UI verdict shows "N scoop stops added".
- TODO next: **fuel-model extensions** (tester's Galaxy-Plotter parity points):
  secondary tanks (Main-only today), a never-consumed reserve param, cargo
  mass, refuel-at-last-moment; and **range-grows-as-fuel-burns IN THE PLANNER**
  so later jumps stretch (the Galaxy Plotter's jump-count edge; enforcement +
  the model exist, the A* still plans at a fixed range). The +2-jumps-per-detour
  enforcement is conservative; a +1 variant (scoop forward to the next neutron
  when reachable) is a later optimization.

**REMAINING BACKLOG (don't lose these):**
- **Tester batch 2 (2026-11-05), not yet scheduled:**
  - *Possible boost-label bug* — tester saw "Boost" before a K-star system with
    no neutron on the in-game system map. Our index is `mainstar IN ('N',
    'Neutron Star')` so waypoints are main-star neutrons by our data; likely
    either terminology (the post-neutron "supercharged" leg lands on a K) or a
    real `mainstar` data mismatch. Need the tester's system name to diagnose
    (compare `systems_big.mainstar` vs EDSM). Awaiting their example.
  - *Pre-existing 500* — FIXED + DEPLOYED 2026-11-05. Root cause: EDTS predicts
    a `Vector3` whose `__bool__` returns a float, so `_resolve_route_endpoint`'s
    truthiness check `and getattr(sys_obj,"position",None)` raised TypeError ->
    500 on ANY not-in-DB procedural destination resolved via EDTS. Fixed with
    `is not None`. (Minor leftover, NOT a bug: EDTS normalizes a mismatched input
    name to the canonical system at those boxel coords -- "Col 173 Sector CK-Q
    d5-54" resolves+labels as "Flyua Dryoae ZQ-K d9-54". Worth surfacing in the
    UI someday that the destination was renamed; not urgent.)
  - *spansh-format JSON export* — DONE 2026-11-05 (commit 762fc41): client-side
    "Export JSON" button emits spansh's neutron result shape (source first,
    neutron stops + dest, total_jumps excl. source); backend adds source_coords.
    Verified field-for-field vs a saved spansh result. Also this commit: results
    table restyled to the neighbors palette + fixed the sticky-header icon bleed.
  - *Galaxy-Plotter fuel parity details* — secondary tanks (we use Main only);
    "refuel only at the last moment"; a never-consumed fuel reserve param; cargo
    (soute) mass when a fit is loaded; count non-main-star neutrons/scoopables
    only when near arrival (~100 Ls). Fold into the fuel model/enforcement.
- Task #13: **FSD synthesis** option (basic/standard/premium injection boosts),
  UI toggle, default off. Distinct from neutron supercharge. Tester asks: pick a
  MAX synth level; per-jump show the MINIMUM level needed (don't waste a premium
  where basic passes); show TOTAL route materials with a squadron-bonus toggle.
- Task #8: **Caspian tier-2 white-dwarf nodes** (3x WD boost) — needs a 2nd
  index of white dwarfs; the real spansh differentiator. NOTE 2026-11-05: tester
  rates this LOW value (jumponium beats x3, WDs dangerous, few results); keep on
  roadmap but don't prioritize.
- Task #11: Beagle@50 **speed** (~45s) POSTPONED (jump count > time; bottleneck
  is realization not the A*; weighted A* rejected).
- **Permit deep-region gap**: LoreExplorer lists deep regions by one
  representative system, so "Bleia Eohn" (714k) etc. aren't blocked; near-bubble
  is accurate. Close with a per-region prefix map or a galaxy permit dump.
- **Entitlement waves dependency**: follower+hunter waves are dormant until
  `~/ed/outils/edgis-cmdr.php` returns `tier` / `hunter_submissions`
  ([[galactic-hunters-access]]); hunter award also needs a notification channel.
- **Dhathaarib->Synairaae @50** fails (galaxy-spanning sparse pocket; precompute
  class, out of scope for live solving).
- Future: FDev-API SLEF generation; EDMC plugin for live fuel + live re-route.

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

## 3. The solver today: ONE engine (updated 2026-11-04, commit 74a4fac)

The complexity review happened and the engines were collapsed. `graph_route`
(rewritten) is the primary solver for ALL ranges; `solve_route` (beam) remains
only as a fallback when the graph returns `None`; `greedy_march` is deleted.
`_solve_route_sync` (in `api/systems.py`, not routing.py) is now: try graph,
else beam.

`graph_route` = corridor-bounded min-jumps A* + robust realization:

1. **Corridor candidates:** neutrons within 700 ly of the src->dst segment
   (sampled balls along the axis) + 30J entry/exit spheres. Bounded even on
   65 kly routes (Beagle corridor ~120k of 5M neutrons).
2. **Edges:** boost cost 1 (<=4J); where a node has no boost-neighbor making
   forward progress, **gap edges** to forward neutrons at 8J/16J/32J with the
   analytic supercharged cost `1+ceil((d-4J)/J)` (models black-cross slab
   crossings mid-route); tail/direct edges to DST with the same cost.
3. **A\* state in numpy arrays** (closed set, strict relax, deeper-g heap
   tie-break). Dict state + equal-cost re-relaxation explodes; do not go back.
4. **Realization:** per segment, greedy star-walk first (KNN fetch
   `fetch_stars_toward`, ORDER BY distance-to-target LIMIT 32), capsule-BFS
   fallback where greedy dead-ends (`fetch_stars_near_segment`, one indexed
   LINESTRING fetch; only fires in sparse space where it is small and fast).
5. **Lazy edge validation:** a segment that cannot be realized blacklists its
   graph edge and adds a bad zone (radius min(max(2J, 0.75*seg), 1200 ly));
   the A\* re-runs and routes around, up to 5 rounds.

## 4. Measured results (STAGING-VERIFIED 2026-11-04, commit 035b0f1)

| route | jumps | solve | spansh | old beam |
|---|---|---|---|---|
| Lave→Lave | 0 | instant | 0 | 0 |
| Cubeo→Col173 50 | **22** | 0.2s | 23 | 24 |
| Col173→HIP26176 50 | 28 | 5.9s | 25 | 29 |
| Sol→Colonia 50 | **143** | 4.5s | 166 | 150 |
| Dhathaarib→Synairaae 80 | **143** | 10.4s | 147 | 138 |
| PruAeb→Pa Kammai 50 | **467** | 13.3s | 464 | void-stuck |
| Sol→Beagle 90 | **251** | 19s | 260 | 332 (drift) |
| Sol→Beagle 50 | **606** | 93.5s | 631 | void-stuck |
| Dhathaarib→Synairaae 50 | **FAIL** | - | 300 | void-stuck |

spansh solve time: ~6s warm, 20-36s cold on the hard routes. The ahead-point
greedy fetch costs a few jumps vs the prototype's exhaustive fetch (+2..+17 on
bridge-heavy routes) for a 3-40x speedup; every route still beats spansh.
Both former headline failures (Beagle@50, PruAeb) now plot.

### Dead ends — do NOT repeat
- **Live region-A*/Dijkstra bridging** over the star field (`fetch_box` + local
  search) to fix `void-stuck`: tried and reverted. 70–203 s, still failed, worse
  than the clean fast-fail (~1.4 s). Galaxy-spanning sparse bridging is a
  precompute problem, not a live-search one.
- Wider beam W: saturates by ~10, doesn't fix drift.
- Lookahead in a unified *beam*: same result as greedy march (lookahead isn't
  the gap; min-**jumps** cost search is — hence graph_route).

### Permit-locked regions (shipped 2026-11-04, commit 3afc656)

Routes never plot a waypoint you'd have to ARRIVE at inside a permit-locked
system. In Elite a jump is point-to-point (no traversal of in-between systems),
so this is pure node-level filtering by NAME: `graph_route(is_locked=)` drops
any neutron waypoint or bridge star whose name is locked; jumps may freely cross
a permit region. Start/destination are exempt (the commander may hold the
permit).

**2026-11-04: switched from geometric spheres to name matching.** The old EDTS
spheres (28 `needs_permit=True` HARegions) OVER-BLOCKED: the Col 70 Sector sphere
(514 ly radius) excluded LV Orionis and its whole neighborhood though only 1
system inside is actually locked, wrecking Maia->LV Orionis (39 jumps vs spansh
17, void-stuck @30). Now `api/permit_zones.py` holds `PERMIT_SECTORS`
(procedural sector prefixes) + `PERMIT_SYSTEMS` (named); `is_locked(name)` checks
the sector prefix or exact name. Fixed: Maia->LV Orionis @60 18 jumps (spansh
17), @30 42 (was void-stuck); Col 70 Sector systems still blocked, LV Orionis
free.

Data source (2026-11-04): the curated EDGIS **LoreExplorer** permit tag
(https://elitedangereuse.github.io/LoreExplorer/#tags=Permit) -- the 128 lore
entries with the `:Permit:` filetag. Named entries -> `PERMIT_SYSTEMS` (bubble
systems: Sol, Sirius, Achenar, Shinrarta Dezhra, Vega, ...); procedural /
"... Sector" / region entries -> `PERMIT_SECTORS` prefixes. This replaced the
spansh `requires_permit` scrape, which was unreliable (10k count cap; default
order = deep systems only, bubble absent; adding a sort silently dropped the
filter). Regenerate: clone elitedangereuse/LoreExplorer, `grep -rl
"filetags:.*Permit" src/`, take each `#+title:`, split into procedural-sector
prefixes vs named systems.

Coverage: ACCURATE for bubble + near regions (Col 70 Sector = 1163 systems
blocked; bubble systems blocked; LV Orionis free). PARTIAL for the big deep
regions: LoreExplorer lists them by a representative system (e.g. "Bleia1 DL-Y
f26" -> prefix "Bleia1" matches only ~1 DB system), whereas the bulk systems use
other sector names ("Bleia Eohn" = 714k, not blocked). Closing this needs a
per-region prefix map or a full galaxy permit dump; deep-rim routes are rare.
The beam fallback is not permit-filtered (rarely hit).

### Obstacle routing (validated 2026-11-04)

User-tested systems on opposite sides of the empty 100 ly permit sphere around
HEN 2-333 (Graea Hypue HX-S d4-268 <-> YB-M b11-6) exposed greedy bridging
"succeeding badly" at low range (20 jumps vs spansh 12 at J=20, wandering
around the obstacle). Fixed: the capsule min-jumps BFS now also fires when a
greedy-bridged segment clearly exceeds its analytic estimate, keeping the
shorter result. After the fix all ranges tie or beat spansh (12/12, 7/9, 5/7,
2/4), and Calennero->Merope went 17 -> 15 (= spansh). NOTE on permits: we
avoid the HEN 2-333 zone only because no DB systems exist inside it (nobody
can visit -> no data). Permit regions that DO have scanned systems (old data,
Col 70 etc.) would be routed through; a permit-zone exclusion list is future
work if that matters.

## 5. Remaining work (updated 2026-11-04, post staging verify)

1. **Dhathaarib→Synairaae @50** still fails (spansh: 300 jumps, 205 waypoints,
   i.e. big detours). Likely needs a wider/adaptive corridor or more blacklist
   rounds there. Decide: chase it, or accept fail-fast + spansh compare.
2. **Rim-route speed.** Beagle@50 solves in 93.5s (spansh cold 20-36s). The A*
   itself and the blacklist-round re-runs dominate; weighted A* (small
   epsilon) on long routes is the next lever, or persist blacklist/zones in
   the Redis cache so retries skip relearning. Common routes already beat
   spansh warm (0.2-10s vs ~6s+).
3. **Concurrent duplicate solves**: two simultaneous requests for the same
   route both solve (cache is only written at the end; seen in the trace,
   2x 93s Beagle@50). In-flight request coalescing would fix it.
4. **Prod rollout** (section 6) once staging soaks.
5. Only after the above: precompute (neutron adjacency for common ranges) to
   serve extreme routes natively and/or go faster.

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
