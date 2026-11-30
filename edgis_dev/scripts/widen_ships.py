"""Option-1 probe: corridor widening + B2 for cutter AND anaconda (big tank),
Colonia->Sol. For each ship: live /route anchor (current production), then
graph_route+enforce at widths 700/1200/2000. raw=pre-enforce, enf=reported,
stops=scoop diverts. Baselines: spansh cutter 131 / anaconda 94; on-demand
cutter 135 / anaconda 98."""
import os, sys, time, math, json, urllib.request
import numpy as np
sys.path.insert(0, "/mnt/data/trilateration"); os.chdir("/mnt/data/trilateration")
import routing, fsd
import psycopg

SNAP = "/mnt/data/trilateration/neutron_index.npz"
SOL = (0.0, 0.0, 0.0); COL = (-9530.5, -910.28125, 19808.125)
WIDTHS = [700.0, 1200.0, 2000.0]; SCOOP = 500.0
SHIPS = [("cutter", "imperial_cutter_ptn.json", 131, 135),
         ("anaconda", "anaconda.json", 94, 98)]
KEY = "edgis_uWkwEs7dVwJNRNxI3pWfusqKTnKlU8Xx"; BASE = "http://127.0.0.1:8383"

index = routing.NeutronIndex.load(SNAP)
conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration",
                       dbname="systems", password=os.environ["DB_PASSWORD"], connect_timeout=10)
conn.cursor().execute("SET statement_timeout=300000")

def _q(sql, a):
    cur = conn.cursor()
    try:
        cur.execute(sql, a); return cur.fetchall()
    finally:
        cur.close()

COLS = "SELECT ST_X(coords),ST_Y(coords),ST_Z(coords),name,mainstar,id64 FROM systems_big "
fsw = lambda pos, r: _q(COLS+"WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s)", (pos[0], pos[1], pos[2], r))
def fns(p0, p1, w):
    return _q(COLS+"WHERE ST_3DDWithin(coords,ST_MakeLine(ST_MakePoint(%s,%s,%s),ST_MakePoint(%s,%s,%s)),%s) LIMIT 250000",
              (p0[0], p0[1], p0[2], p1[0], p1[1], p1[2], w))
def ftw(pos, radius, target, limit):
    d = math.dist(pos, target); r = radius/4.0; f = (radius-r)/d if d > 0 else 0.0
    a = tuple(pp+(t-pp)*f for pp, t in zip(pos, target))
    rows = _q(COLS+"WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
              (a[0], a[1], a[2], r, target[0], target[1], target[2], limit))
    return rows or _q(COLS+"WHERE ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT %s",
                      (pos[0], pos[1], pos[2], radius, target[0], target[1], target[2], limit))
def fscoop(pos, radius):
    return _q(COLS+"WHERE mainstar ~ %s AND ST_3DDWithin(coords,ST_MakePoint(%s,%s,%s),%s) ORDER BY ST_3DDistance(coords,ST_MakePoint(%s,%s,%s)) LIMIT 48",
              (r"^[KGBFOAM]($|[ _(0-9])", pos[0], pos[1], pos[2], radius, pos[0], pos[1], pos[2]))

def live(ld, J):
    body = json.dumps({"from": "Colonia", "to": "Sol", "range": J, "loadout": ld}).encode()
    req = urllib.request.Request(BASE+"/route", data=body,
          headers={"content-type": "application/json", "x-route-key": KEY})
    r = json.load(urllib.request.urlopen(req, timeout=300))
    return r.get("total_jumps"), (r.get("fuel") or {}).get("scoop_stops")

for name, f, spansh, ondemand in SHIPS:
    ld = open(f"/mnt/data/trilateration/{f}").read()
    p = fsd.parse_loadout(ld); J = round(float(p.max_range_full()), 2)
    TANK = int(fsd.tank_capacity_jumps(p)); BM = fsd.detect_supercharge(ld)
    RBR = list(fsd.reach_profile(p, BM))
    lj, ls = live(ld, J)
    print(f"\n=== {name}  J={J} tank={TANK}  LIVE prod={lj} (stops {ls})  "
          f"spansh {spansh} / on-demand {ondemand} ===")
    print(f"{'corridor':>8} {'raw':>4} {'enf':>4} {'stops':>5} {'safe':>5} {'vsLive':>6} {'vsSpan':>6}")
    for w in WIDTHS:
        res = routing.graph_route(index, COL, SOL, J, fsw, fetch_stars_near_segment=fns,
              fetch_stars_toward=ftw, corridor_ly=w, time_cap=300.0, is_locked=None, boost_mult=BM,
              companion_max_ls=500.0, inject_mult=1.0, tank_jumps=TANK, scoop_max_ls=SCOOP,
              reach_by_r=RBR, fullgraph=False)
        if res is None:
            print(f"{w:8.0f}  NO ROUTE", flush=True); continue
        raw = res["total_jumps"]; legs = [dict(l) for l in res["jumps"]]
        for leg in legs:
            if leg.get("neutron_star") and leg.get("id64") is not None:
                sls = index.scoop_ls_for(int(leg["id64"]))
                if sls <= SCOOP:
                    leg["inflight_scoop"] = True; leg["scoop_ls"] = sls
        nl, info = fsd.enforce_fuel_safety(legs, COL, SOL, p, fscoop, src_name="Colonia",
                                           is_locked=None, boost_mult=BM)
        enf = len(nl)
        print(f"{w:8.0f} {raw:4} {enf:4} {info['scoop_stops']:5} {str(info['safe']):>5} "
              f"{(enf-lj) if lj else 0:+6} {enf-spansh:+6}", flush=True)
conn.close()
