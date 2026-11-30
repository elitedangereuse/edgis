"""Route-scoping stress test (a): does a 1500ly tube + dense M-50 survive the HARD
routes -- the dense CORE (Sol->SgrA) and the long RIM (Sol->Beagle, ~65kly)?
Make-or-break for route-scoping sidestepping the spanner (block 1). Measure tube
node counts FIRST; attempt the anaconda (M-50, dense = node-count stress) search
only if tractable (<8M nodes). If the core tube explodes -> block 1 needed there."""
import os, sys, time, resource
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.])
SGRA = np.array([25.2, -20.9, 25899.0])
BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
R_TUBE = 1500.0; NCAP = 64; SML = 1000.0; NODE_CAP = 8_000_000
ROUTES = [("Sol->SgrA  (CORE)", SOL, SGRA), ("Sol->Beagle (RIM ~65kly)", SOL, BEAGLE)]

def gb(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6
print(f"loading neutrons + M-50 ...", flush=True)
nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64)
nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
mz = np.load(f"{CACHE}/mlayer_m_50ly.npz")
mc_all = np.ascontiguousarray(mz["coords"], np.float64)
print(f"  neutrons {len(nc_all):,}  M-50 {len(mc_all):,}  RSS {gb():.2f}GB\n", flush=True)

def tube_mask(c, A, B):
    seg = B - A; L2 = float(seg @ seg)
    t = np.clip(((c - A) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= R_TUBE

# anaconda loadout (real explorer, needs dense M-50)
ld = open(f"{LDIR}/anaconda.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
print(f"ship=anaconda J={J} tank={TANK} bm={BM}\n", flush=True)

for label, A, B in ROUTES:
    straight = float(np.linalg.norm(B - A))
    nm = tube_mask(nc_all, A, B); mm = tube_mask(mc_all, A, B)
    nn = int(nm.sum()); mn = int(mm.sum()); tot = nn + mn
    print(f"=== {label}  straight={straight:.0f}ly ===", flush=True)
    print(f"  tube@{R_TUBE:.0f}ly: neutrons {nn:,} + M-50 {mn:,} = {tot:,} nodes", flush=True)
    if tot > NODE_CAP:
        print(f"  NODE EXPLOSION (> {NODE_CAP:,}) -> route-scoping FAILS here as-is "
              f"(block-1 density needed, or core exclusion like production).\n", flush=True)
        continue
    nc = nc_all[nm]; nsc = nsc_all[nm]; mc = mc_all[mm]
    coords = np.ascontiguousarray(np.vstack([nc, mc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(nn, np.uint8), np.zeros(mn, np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(mn, np.uint8)]))
    t0 = time.time(); tree = cKDTree(coords); dst = int(tree.query(B, k=1)[1]); tb = time.time()-t0
    t0 = time.time()
    hf = np.ascontiguousarray(np.asarray(
        edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    tf = time.time()-t0
    dd, ii = tree.query(A, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 180., NCAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    ts = time.time()-t0
    jm = (len(seq)-1) if seq else None
    print(f"  tree {tb:.0f}s  field {tf:.0f}s  search {ts:.0f}s  pops {pops:,}  "
          f"jumps={jm}  {'' if seq else 'NO ROUTE'}  peak {gb():.2f}GB\n", flush=True)
