"""Benchmark the TWO dimensions: coverage-preserving density (floor R) x ship range.
Build proper r-net coverings (greedy Poisson-disk, guaranteed max-gap = R, keep-ALL in sparse
regions, thin dense to R) from RAW M-dwarfs in the 2000ly Beagle tube, at R=50 and R=100.
Then benchmark ships (sidewinder floor -> caspian) on each: reachability hf[src], jumps, pops, time.
Expectation: r50/r100 ~same reachability (voids keep all), different node-count/speed."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
import psycopg
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0; BUDGET = 200.0
SHIPS = [("sidewinder","sidewinder.json"),("cobra","cobra_mkv.json"),
         ("anaconda","anaconda.json"),("caspian","caspian_th10e.json")]
REF = {"caspian":158,"cobra":406}

def tube_mask(c, A=SOL, B=BEAGLE):
    seg = B - A; L2 = float(seg @ seg); t = np.clip(((c - A) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= TUBE

# neutrons in tube
nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm]
print(f"neutrons in tube: {len(nc):,}", flush=True)

# RAW M-dwarfs in tube (stream from DB)
conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
cur = conn.cursor(name="mstream"); cur.itersize = 300000
cur.execute(f"""SELECT ST_X(coords),ST_Y(coords),ST_Z(coords) FROM systems_big
  WHERE left(mainstar,1)='M' AND ST_3DDWithin(coords, ST_MakeLine(
  ST_MakePoint(0,0,0), ST_MakePoint({BEAGLE[0]},{BEAGLE[1]},{BEAGLE[2]})), {TUBE})""")
buf = []; t0 = time.time()
for row in cur:
    buf.append(row)
cur.close(); conn.close()
rawM = np.ascontiguousarray(np.asarray(buf, dtype=np.float64)); del buf
print(f"raw M in tube: {len(rawM):,}  [{time.time()-t0:.0f}s]\n", flush=True)

def rnet(coords, R):
    """Greedy Poisson-disk r-net: keep a point unless a kept point is within R. Grid hash at
    cell=R so within-R neighbours are in the 3x3x3 block. Guaranteed max-gap <= R from kept."""
    t0 = time.time()
    cells = np.floor(coords / R).astype(np.int64)
    grid = {}   # (cx,cy,cz) -> list of kept coord rows
    keep = np.zeros(len(coords), dtype=bool)
    offs = [(dx,dy,dz) for dx in (-1,0,1) for dy in (-1,0,1) for dz in (-1,0,1)]
    R2 = R*R
    for i in range(len(coords)):
        p = coords[i]; cx, cy, cz = int(cells[i,0]), int(cells[i,1]), int(cells[i,2])
        ok = True
        for dx,dy,dz in offs:
            lst = grid.get((cx+dx, cy+dy, cz+dz))
            if lst:
                for q in lst:
                    if (p[0]-q[0])**2+(p[1]-q[1])**2+(p[2]-q[2])**2 < R2: ok=False; break
            if not ok: break
        if ok:
            keep[i]=True; grid.setdefault((cx,cy,cz), []).append(p)
    kept = np.ascontiguousarray(coords[keep])
    print(f"  r-net R={R}: {len(kept):,} kept of {len(coords):,}  [{time.time()-t0:.0f}s]", flush=True)
    return kept

LAYERS = {50: rnet(rawM, 50.0), 100: rnet(rawM, 100.0)}
print(f"\n{'ship':11} {'J':>5} {'tank':>4} {'R':>4} {'nodes':>10} {'hf[src]':>8} {'jumps':>6} {'pops':>10} {'s':>5} {'spansh':>6}", flush=True)
print("-"*78, flush=True)
for name, f in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    for R, mc in LAYERS.items():
        coords = np.ascontiguousarray(np.vstack([nc, mc]))
        is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
        scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
        tree = cKDTree(coords); dst = int(tree.query(BEAGLE, k=1)[1]); src = int(tree.query(SOL, k=1)[1])
        hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
        dd, ii = tree.query(SOL, k=8)
        srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, NCAP,
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
        jm = (len(seq)-1) if seq else None
        print(f"{name:11} {J:5.1f} {TANK:>4} {R:>4} {len(coords):>10,} {int(hf[src]):>8} {str(jm):>6} {pops:>10,} {time.time()-t0:5.0f} {str(REF.get(name,'')):>6}", flush=True)
conn = None
