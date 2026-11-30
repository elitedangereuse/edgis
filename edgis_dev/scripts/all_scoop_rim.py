"""Last probe: is spansh's deep-rim edge its FULL scoopable catalog (K/G/B/F/A/O stars our M-only
layer lacks)? On the symptomatic 45->65k leg (caspian, cap 512), compare neutrons+M-50 vs
neutrons+ALL-SCOOPABLE (KGBFOAM, pulled from DB in the leg tube) vs spansh. If all-scoop closes
the gap toward spansh -> confirmed: throw in all scoopables in the far rim."""
import os, sys, time, json, urllib.request, urllib.parse
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
import psycopg
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; SML = 1000.0; CAP = 512; BUDGET = 400.0
u = BEAGLE / np.linalg.norm(BEAGLE)
nz = np.load(f"{LDIR}/neutron_index.npz")
NC = np.ascontiguousarray(nz["coords"], np.float64); NSC = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
mz = np.load(f"{CACHE}/mlayer_m_50ly.npz"); M50 = np.ascontiguousarray(mz["coords"], np.float64); MID = np.asarray(mz["id64"], np.int64)
midx = int(cKDTree(M50).query(SOL + u*45000, k=1)[1]); A = M50[midx]; A_id = int(MID[midx])
B = BEAGLE; B_id = 82107647442
print(f"leg A=45k-waypoint id64={A_id} -> Beagle id64={B_id}  straight={np.linalg.norm(B-A):.0f}ly\n", flush=True)
ld = open(f"{LDIR}/caspian_th10e.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()),2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))

def tmask(c):
    seg = B - A; L2 = float(seg @ seg); t = np.clip(((c - A) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= TUBE
nc = NC[tmask(NC)]; nsc = NSC[tmask(NC)]
m50 = np.ascontiguousarray(M50[tmask(M50)])
print(f"leg tube: neutrons {len(nc):,}, M-50 {len(m50):,}", flush=True)

# pull ALL scoopable (KGBFOAM) in the leg tube
conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
cur = conn.cursor(name="s"); cur.itersize = 200000
t0 = time.time()
cur.execute(f"""SELECT ST_X(coords),ST_Y(coords),ST_Z(coords) FROM systems_big
  WHERE left(mainstar,1) IN ('O','B','A','F','G','K','M')
  AND ST_3DDWithin(coords, ST_MakeLine(ST_MakePoint({A[0]},{A[1]},{A[2]}),
  ST_MakePoint({B[0]},{B[1]},{B[2]})), {TUBE})""")
buf = [r for r in cur]; cur.close(); conn.close()
allsc = np.ascontiguousarray(np.asarray(buf, dtype=np.float64)); del buf
print(f"all-scoopable (KGBFOAM) in tube: {len(allsc):,}  [{time.time()-t0:.0f}s]\n", flush=True)

def run(sc_coords, label):
    coords = np.ascontiguousarray(np.vstack([nc, sc_coords]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(sc_coords), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(sc_coords), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(B, k=1)[1])
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(A, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, CAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    jm = (len(seq)-1) if seq else None
    print(f"  {label:18} nodes={len(coords):>9,} jumps={str(jm):>5} pops={pops:>9,} {time.time()-t0:4.0f}s", flush=True)

print("caspian 45k->Beagle (cap 512):", flush=True)
run(m50, "M-only (M-50)")
run(allsc, "ALL-scoopable")
# spansh for the leg
UA = {"User-Agent":"EDGIS","Accept":"application/json"}
b = {"algorithm":"beam","source":str(A_id),"destination":str(B_id),"is_supercharged":"0","use_supercharge":"1",
     "use_injections":"0","use_injections_when_required":"0","exclude_secondary":"0","refuel_every_scoopable":"0",
     "fuel_power":f"{p.fuel_power:g}","fuel_multiplier":f"{p.fuel_multiplier:g}","optimal_mass":f"{p.optimal_mass:g}",
     "base_mass":f"{p.base_mass+p.reserve_size+p.cargo:g}","tank_size":f"{p.tank_size:g}","internal_tank_size":f"{p.reserve_size:g}",
     "reserve_size":"0","max_fuel_per_jump":f"{p.max_fuel_per_jump:g}","range_boost":f"{p.range_boost:g}",
     "supercharge_multiplier":f"{int(fsd.detect_supercharge(ld))}","injection_multiplier":"2","max_time":"120","ship_build":fsd.to_slef(ld)}
try:
    job = json.load(urllib.request.urlopen(urllib.request.Request("https://spansh.co.uk/api/generic/route",
        data=urllib.parse.urlencode(b).encode(), headers=UA), timeout=30)).get("job")
    sj = None
    for _ in range(200):
        time.sleep(1.5)
        poll = json.load(urllib.request.urlopen(f"https://spansh.co.uk/api/results/{job}", timeout=30))
        if poll.get("result"): sj = max(0, len(poll["result"].get("jumps", []))-1); break
    print(f"  spansh beam        jumps={sj}", flush=True)
except Exception as e:
    print(f"  spansh ERR {e}", flush=True)
