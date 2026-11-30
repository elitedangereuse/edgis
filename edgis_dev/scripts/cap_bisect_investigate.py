"""Investigate the NON-MONOTONICITY (denser layer -> MORE jumps), suspect = neighbor_cap pruning
(lossy, not exact A*). And BISECT the problematic rim half. Caspian, Sol->Beagle.
Part A: rim half split->Beagle at neighbor_cap {64,512,4096} on M-50 -> do jumps DROP with cap?
        (if yes, cap-64 is returning SUBOPTIMAL routes -> the search is beam-like, not optimal)
Part B: monotonicity -- M-50 vs M-25 at a LARGE cap -> is M-25 <= M-50 when near-exact?
Part C: bisect split->Beagle into two ~16kly quarters (cap 64) -> localize the jumps/pops."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; SML = 1000.0; BUDGET = 400.0
nz = np.load(f"{LDIR}/neutron_index.npz")
NC = np.ascontiguousarray(nz["coords"], np.float64); NSC = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
M50 = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_50ly.npz")["coords"], np.float64)
M25 = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_25ly.npz")["coords"], np.float64)
ld = open(f"{LDIR}/caspian_th10e.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))

def plan(A, B, cap, MC, label):
    seg = B - A; L2 = float(seg @ seg)
    def tm(c):
        t = np.clip(((c - A) @ seg) / L2, 0, 1); return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= TUBE
    nmask = tm(NC); mmask = tm(MC); nc = NC[nmask]; nsc = NSC[nmask]; mc = MC[mmask]
    coords = np.ascontiguousarray(np.vstack([nc, mc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(B, k=1)[1])
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(A, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, int(cap),
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    jm = (len(seq)-1) if seq else None; el = time.time()-t0
    print(f"  {label:30} cap={cap:<6} jumps={str(jm):>5} pops={pops:>9,} {el:5.0f}s", flush=True)
    return jm

split = M50[cKDTree(M50).query((SOL+BEAGLE)/2, k=1)[1]]
print(f"split@midpoint={split.round(0)}\n", flush=True)
print("Part A: rim half split->Beagle, M-50, increasing neighbor_cap:", flush=True)
for cap in (64, 512, 4096):
    plan(split, BEAGLE, cap, M50, "rim-half M-50")
print("\nPart B: monotonicity at large cap (M-25 should be <= M-50):", flush=True)
plan(split, BEAGLE, 4096, M25, "rim-half M-25")
print("\nPart C: bisect rim half (cap 64):", flush=True)
q = M50[cKDTree(M50).query((split+BEAGLE)/2, k=1)[1]]
print(f"  q@rim-midpoint={q.round(0)}", flush=True)
plan(split, q, 64, M50, "split->q (quarter 3)")
plan(q, BEAGLE, 64, M50, "q->Beagle (quarter 4)")
