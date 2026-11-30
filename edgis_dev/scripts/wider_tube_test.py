"""Test (a): wider tube on the hard routes. Spansh waypoint cross-check showed NO coverage gap
(all waypoints in our data) but the 1500ly tube clipped 31% of spansh's CORE path (up to 1708ly
off-axis). Max off-axis ~1700ly, so 2000ly should capture spansh's whole path. anaconda, M-50.
Report jumps vs spansh (SgrA 120, Beagle 345) and vs ours@1500 (127, 384)."""
import os, sys, time, resource
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); SGRA = np.array([25.2, -20.9, 25899.0]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
NCAP = 64; SML = 1000.0
def gb(): return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
mc_all = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_50ly.npz")["coords"], np.float64)
ld = open(f"{LDIR}/anaconda.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
print(f"anaconda J={J} tank={TANK}; neutrons {len(nc_all):,} M-50 {len(mc_all):,}\n", flush=True)

def tube_mask(c, A, B, R):
    seg = B - A; L2 = float(seg @ seg); t = np.clip(((c - A) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= R

ROUTES = [("Sol->SgrA (core)", SGRA, 120, 127), ("Sol->Beagle (rim)", BEAGLE, 345, 384)]
TUBES = [2000.0, 2500.0]
print(f"{'route':18} {'tube':>5} {'nodes':>10} {'jumps':>5} {'spansh':>6} {'vsSp':>5} {'vs1500':>6} {'pops':>10} {'s':>6}")
print("-"*78, flush=True)
for label, B, sp, ours1500 in ROUTES:
    for R in TUBES:
        nm = tube_mask(nc_all, SOL, B, R); mm = tube_mask(mc_all, SOL, B, R)
        nc = nc_all[nm]; nsc = nsc_all[nm]; mc = mc_all[mm]
        coords = np.ascontiguousarray(np.vstack([nc, mc]))
        is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
        scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
        tree = cKDTree(coords); dst = int(tree.query(B, k=1)[1])
        hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
        dd, ii = tree.query(SOL, k=8)
        srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 300., NCAP,
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
        jm = (len(seq)-1) if seq else None
        vssp = (f"{jm-sp:+d}" if jm else "-"); vs15 = (f"{jm-ours1500:+d}" if jm else "-")
        print(f"{label:18} {R:5.0f} {len(coords):>10,} {str(jm):>5} {sp:>6} {vssp:>5} {vs15:>6} {pops:>10,} {time.time()-t0:6.0f}  peak{gb():.1f}G", flush=True)
