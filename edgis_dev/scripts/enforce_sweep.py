"""Option-1 probe part 2: apply the PRODUCTION fuel-enforcement layer
(fsd.enforce_fuel_safety + inflight-scoop annotation) on top of the widened
corridor, so the jump count is apples-to-apples with prod's reported 167.

raw   = graph_route total_jumps (pre-enforcement)
enf   = after scoop-stop diverts inserted (what /route reports)
stops = scoop-stop diverts added (+2 jumps each)
Baselines: prod 167 / on-demand 135 / spansh 131. Cutter, Colonia->Sol."""
import os, sys, time, math, resource
import numpy as np
sys.path.insert(0, "/mnt/data/trilateration")
os.chdir("/mnt/data/trilateration")
import routing, fsd
import psycopg

SNAP = "/mnt/data/trilateration/neutron_index.npz"
SOL = (0.0, 0.0, 0.0); COL = (-9530.5, -910.28125, 19808.125)
WIDTHS = [700.0, 1200.0, 2000.0]
PROD, ONDEMAND, SPANSH = 167, 135, 131
SCOOP_MAX_LS = 500.0

index = routing.NeutronIndex.load(SNAP)
p = fsd.parse_loadout(open("/mnt/data/trilateration/imperial_cutter_ptn.json").read())
J = float(p.max_range_full()); TANK = int(fsd.tank_capacity_jumps(p))
BM = fsd.detect_supercharge(open("/mnt/data/trilateration/imperial_cutter_ptn.json").read())
RBR = fsd.reach_profile(p, BM)
print(f"index {index.count:,}  cutter J={J:.2f} tank={TANK} bm={BM} "
      f"rbr=[{RBR[0]:.1f}..{max(RBR):.1f}]\n", flush=True)

conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration",
                       dbname="systems", password=os.environ["DB_PASSWORD"],
                       connect_timeout=10)
conn.cursor().execute("SET statement_timeout=300000")

def _q(sql, args):
    cur = conn.cursor()
    try:
        cur.execute(sql, args); return cur.fetchall()
    finally:
        cur.close()

def fetch_stars_within(pos, radius):
    return _q("SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
              "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s)",
              (pos[0], pos[1], pos[2], radius))

def fetch_stars_near_segment(p0, p1, width):
    return _q("SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
              "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakeLine("
              "ST_MakePoint(%s,%s,%s),ST_MakePoint(%s,%s,%s)),%s) LIMIT 250000",
              (p0[0], p0[1], p0[2], p1[0], p1[1], p1[2], width))

def fetch_stars_toward(pos, radius, target, limit):
    d = math.dist(pos, target); r = radius/4.0
    f = (radius-r)/d if d > 0 else 0.0
    a = tuple(pp+(t-pp)*f for pp, t in zip(pos, target))
    rows = _q("SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
              "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) "
              "ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
              (a[0], a[1], a[2], r, target[0], target[1], target[2], limit))
    if rows:
        return rows
    return _q("SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
              "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) "
              "ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
              (pos[0], pos[1], pos[2], radius, target[0], target[1], target[2], limit))

def fetch_scoopable_near(pos, radius):
    return _q("SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
              "FROM systems_big WHERE mainstar ~ %s AND ST_3DDWithin("
              "coords,ST_MakePoint(%s,%s,%s),%s) "
              "ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT 48",
              (r"^[KGBFOAM]($|[ _(0-9])", pos[0], pos[1], pos[2], radius,
               pos[0], pos[1], pos[2]))

print(f"{'corridor':>8} {'raw':>4} {'enf':>4} {'stops':>5} {'safe':>5} "
      f"{'enf-167':>7} {'enf-131':>7}")
print("-"*52, flush=True)
for w in WIDTHS:
    res = routing.graph_route(
        index, COL, SOL, J, fetch_stars_within,
        fetch_stars_near_segment=fetch_stars_near_segment,
        fetch_stars_toward=fetch_stars_toward,
        corridor_ly=w, time_cap=300.0, is_locked=None, boost_mult=BM,
        companion_max_ls=500.0, inject_mult=1.0, tank_jumps=TANK,
        scoop_max_ls=SCOOP_MAX_LS, reach_by_r=list(RBR), fullgraph=False)
    if res is None:
        print(f"{w:8.0f}  NO ROUTE", flush=True); continue
    raw = res["total_jumps"]
    legs = [dict(l) for l in res["jumps"]]
    # inflight-scoop annotation (same model the planner threaded with)
    for leg in legs:
        if leg.get("neutron_star") and leg.get("id64") is not None:
            sls = index.scoop_ls_for(int(leg["id64"]))
            if sls <= SCOOP_MAX_LS:
                leg["inflight_scoop"] = True; leg["scoop_ls"] = sls
    new_legs, info = fsd.enforce_fuel_safety(
        legs, COL, SOL, p, fetch_scoopable_near,
        src_name="Colonia", is_locked=None, boost_mult=BM)
    enf = len(new_legs); stops = info["scoop_stops"]; safe = info["safe"]
    print(f"{w:8.0f} {raw:4} {enf:4} {stops:5} {str(safe):>5} "
          f"{enf-PROD:+7} {enf-SPANSH:+7}", flush=True)
conn.close()
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6
print(f"\npeak {peak:.2f}GB  (prod {PROD} / on-demand {ONDEMAND} / spansh {SPANSH})")
