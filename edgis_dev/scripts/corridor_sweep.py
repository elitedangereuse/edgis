"""Option-1 probe: does WIDENING the production corridor (corridor_ly) recover
the cutter's +36 off-axis loss, cheaply (no per-ship field)?

Calls the PRODUCTION routing.graph_route directly (kernel edgis_route 0.5.0,
index snapshot), sweeping corridor_ly, matching POST /route cutter defaults:
companion_max_ls=500, scoop_max_ls=500, inject_mult=1, range_growth on (B2).
Reports raw total_jumps (pre fuel-enforcement), neutron/bridge split, cand size,
solve time, peak RSS. Baselines: prod 167 / on-demand 135 / spansh 131.
ONE DB connection, one solve per width -- normal prod load. Memory-capped caller."""
import os, sys, time, resource
import numpy as np
sys.path.insert(0, "/mnt/data/trilateration")
os.chdir("/mnt/data/trilateration")
import routing, fsd
import psycopg

SNAP = "/mnt/data/trilateration/neutron_index.npz"
SOL = (0.0, 0.0, 0.0)
COL = (-9530.5, -910.28125, 19808.125)
WIDTHS = [700.0, 1200.0, 2000.0, 3000.0]   # 700 = production default
PROD, ONDEMAND, SPANSH = 167, 135, 131

t0 = time.time()
index = routing.NeutronIndex.load(SNAP)
print(f"index: {index.count:,} neutrons  load {time.time()-t0:.1f}s", flush=True)

p = fsd.parse_loadout(open("/mnt/data/trilateration/imperial_cutter_ptn.json").read())
J = float(p.max_range_full())
TANK = int(fsd.tank_capacity_jumps(p))
BM = fsd.detect_supercharge(open("/mnt/data/trilateration/imperial_cutter_ptn.json").read())
RBR = fsd.reach_profile(p, BM)
print(f"cutter: J={J:.2f} tank_jumps={TANK} boost_mult={BM} "
      f"reach_by_r=[{RBR[0]:.1f}..{max(RBR):.1f}]\n", flush=True)

PW = os.environ["DB_PASSWORD"]
conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration",
                       dbname="systems", password=PW, connect_timeout=10)
conn.cursor().execute("SET statement_timeout=300000")

def fetch_stars_within(pos, radius):
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
            "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s)",
            (pos[0], pos[1], pos[2], radius))
        return cur.fetchall()
    finally:
        cur.close()

def fetch_stars_near_segment(p0, p1, width):
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
            "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakeLine("
            "ST_MakePoint(%s,%s,%s),ST_MakePoint(%s,%s,%s)),%s) LIMIT 250000",
            (p0[0], p0[1], p0[2], p1[0], p1[1], p1[2], width))
        return cur.fetchall()
    finally:
        cur.close()

import math
def fetch_stars_toward(pos, radius, target, limit):
    d = math.dist(pos, target); r = radius/4.0
    f = (radius-r)/d if d > 0 else 0.0
    ahead = tuple(pp+(t-pp)*f for pp, t in zip(pos, target))
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
            "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) "
            "ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
            (ahead[0], ahead[1], ahead[2], r, target[0], target[1], target[2], limit))
        rows = cur.fetchall()
        if rows:
            return rows
        cur.execute(
            "SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 "
            "FROM systems_big WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) "
            "ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
            (pos[0], pos[1], pos[2], radius, target[0], target[1], target[2], limit))
        return cur.fetchall()
    finally:
        cur.close()

sv = np.asarray(COL); dv = np.asarray(SOL)
entry_r = 30 * J
print(f"{'corridor':>8} {'cand':>9} {'tot':>4} {'neu':>4} {'brg':>4} "
      f"{'vs167':>6} {'vsSpan':>7} {'solve_s':>8} {'wall_s':>7} {'peakGB':>7}")
print("-"*75, flush=True)
for w in WIDTHS:
    cand = routing._corridor_candidates(index, sv, dv, w, entry_r)
    ncand = len(cand)
    tw = time.time()
    res = routing.graph_route(
        index, COL, SOL, J,
        fetch_stars_within,
        fetch_stars_near_segment=fetch_stars_near_segment,
        fetch_stars_toward=fetch_stars_toward,
        corridor_ly=w, time_cap=300.0, is_locked=None,
        boost_mult=BM, companion_max_ls=500.0, inject_mult=1.0,
        tank_jumps=TANK, scoop_max_ls=500.0, reach_by_r=list(RBR),
        fullgraph=False)
    wall = time.time()-tw
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6
    if res is None:
        print(f"{w:8.0f} {ncand:9,}  NO ROUTE  wall {wall:.0f}s peak {peak:.2f}GB", flush=True)
        continue
    tot = res["total_jumps"]; neu = res["neutron_jumps"]; brg = res["bridge_jumps"]
    eng = res.get("engine", "?"); ms = res["solve_ms"]/1000.0
    print(f"{w:8.0f} {ncand:9,} {tot:4} {neu:4} {brg:4} "
          f"{tot-PROD:+6} {tot-SPANSH:+7} {ms:8.1f} {wall:7.1f} {peak:7.2f}  [{eng}]",
          flush=True)
conn.close()
print(f"\ntotal {time.time()-t0:.0f}s  (prod {PROD} / on-demand {ONDEMAND} / spansh {SPANSH})")
