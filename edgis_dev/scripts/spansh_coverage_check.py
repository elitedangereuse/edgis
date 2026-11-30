"""Verify the 'spansh has coverage we don't' hypothesis. Re-plot spansh beam (SgrA, Beagle,
anaconda), capture the FULL waypoint list, and cross-check EACH waypoint against EDGIS:
 (a) in systems_big? (true data coverage)  (b) in our neutron_index? (neutron catalog)
 (c) inside our 1500ly tube? (scoping, not coverage)
If spansh waypoints are mostly IN our data but OUTSIDE the tube -> SCOPING gap (wider tube fixes).
If many are UNKNOWN to systems_big/neutron_index -> genuine COVERAGE gap. go-easy: 10s between calls."""
import os, sys, json, time, urllib.request, urllib.parse
import numpy as np
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
import psycopg
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
txt = open(f"{LDIR}/anaconda.json").read(); p = fsd.parse_loadout(txt, 0.0)
UA = {"User-Agent": "EDGIS", "Accept": "application/json"}
SOL = np.array([0., 0, 0.]); R_TUBE = 1500.0

conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
cur = conn.cursor()
def id64(name):
    cur.execute("SELECT id64 FROM systems_big WHERE name=%s LIMIT 1", (name,)); return str(cur.fetchone()[0])
SGRA = id64("Sagittarius A*"); BEAGLE = id64("Beagle Point")
SGRA_XYZ = np.array([25.2, -20.9, 25899.0]); BEAGLE_XYZ = np.array([-1111.5625, -134.21875, 65269.75])

# our neutron id64 set
nz = np.load(f"{LDIR}/neutron_index.npz"); NEU_ID = np.sort(np.asarray(nz["id64"], dtype=np.int64))
print(f"neutron_index: {len(NEU_ID):,} neutrons", flush=True)

def body(dst):
    return {"algorithm": "beam", "source": id64("Sol"), "destination": dst,
        "is_supercharged": "0", "use_supercharge": "1", "use_injections": "0",
        "use_injections_when_required": "0", "exclude_secondary": "0", "refuel_every_scoopable": "0",
        "fuel_power": f"{p.fuel_power:g}", "fuel_multiplier": f"{p.fuel_multiplier:g}",
        "optimal_mass": f"{p.optimal_mass:g}", "base_mass": f"{p.base_mass + p.reserve_size + p.cargo:g}",
        "tank_size": f"{p.tank_size:g}", "internal_tank_size": f"{p.reserve_size:g}", "reserve_size": "0",
        "max_fuel_per_jump": f"{p.max_fuel_per_jump:g}", "range_boost": f"{p.range_boost:g}",
        "supercharge_multiplier": f"{int(fsd.detect_supercharge(txt))}", "injection_multiplier": "2",
        "max_time": "120", "ship_build": fsd.to_slef(txt)}
def plot(dst):
    data = urllib.parse.urlencode(body(dst)).encode()
    req = urllib.request.Request("https://spansh.co.uk/api/generic/route", data=data, headers=UA)
    job = json.load(urllib.request.urlopen(req, timeout=30)).get("job")
    for _ in range(200):
        time.sleep(1.5)
        poll = json.load(urllib.request.urlopen(f"https://spansh.co.uk/api/results/{job}", timeout=30))
        if poll.get("result"): return poll["result"].get("jumps", [])
    return None

def analyze(label, dst_id, dst_xyz, legs):
    print(f"\n=== {label}: spansh {len(legs)-1} jumps, {len(legs)} waypoints ===", flush=True)
    print("  leg[1] keys:", sorted(legs[1].keys()) if len(legs) > 1 else "?", flush=True)
    ids, xyz, neu_flag = [], [], []
    for lg in legs:
        i = lg.get("id64") or lg.get("id") or lg.get("system_id64")
        ids.append(int(i) if i is not None else None)
        xyz.append([lg.get("x"), lg.get("y"), lg.get("z")])
        neu_flag.append(bool(lg.get("neutron_star") or lg.get("has_neutron") or lg.get("is_neutron")))
    valid_ids = [i for i in ids if i is not None]
    # (a) systems_big coverage
    cur.execute("SELECT id64, mainstar FROM systems_big WHERE id64 = ANY(%s)", (valid_ids,))
    sb = {r[0]: r[1] for r in cur.fetchall()}
    in_sb = sum(1 for i in valid_ids if i in sb)
    # (b) neutron_index membership
    arr = np.asarray(valid_ids, dtype=np.int64)
    in_neu = int(np.isin(arr, NEU_ID, assume_unique=False).sum())
    # (c) tube distance
    seg = dst_xyz - SOL; L2 = float(seg @ seg)
    xyzv = np.array([[c if c is not None else 0.0 for c in q] for q in xyz], dtype=np.float64)
    t = np.clip(((xyzv - SOL) @ seg) / L2, 0, 1)
    d_axis = np.linalg.norm(xyzv - (SOL + t[:, None]*seg), axis=1)
    out_tube = int((d_axis > R_TUBE).sum())
    sp_neu = sum(neu_flag)
    print(f"  spansh neutron-boost waypoints: {sp_neu}", flush=True)
    print(f"  (a) in systems_big:   {in_sb}/{len(valid_ids)}  (unknown to EDGIS: {len(valid_ids)-in_sb})", flush=True)
    print(f"  (b) in neutron_index: {in_neu}/{len(valid_ids)}", flush=True)
    print(f"  (c) OUTSIDE 1500ly tube: {out_tube}/{len(xyz)}  (max off-axis {d_axis.max():.0f}ly, p90 {np.percentile(d_axis,90):.0f}ly)", flush=True)
    np.savez(f"{CACHE}/spansh_wp_{label.split()[0]}.npz", ids=np.array(valid_ids), xyz=xyzv, neu=np.array(neu_flag))

for label, dst_id, dst_xyz in [("SgrA core", SGRA, SGRA_XYZ), ("Beagle rim", BEAGLE, BEAGLE_XYZ)]:
    legs = plot(dst_id)
    if legs: analyze(label, dst_id, dst_xyz, legs)
    else: print(f"{label}: spansh FAILED", flush=True)
    time.sleep(10)
conn.close()
