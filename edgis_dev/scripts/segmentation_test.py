"""Test the SEGMENTATION idea: split a long route at a scoopable near the midpoint, plan each
half independently (Oracle, route-scoped), refuel at the split (clean fuel handoff), concatenate.
If the rim gap is length-driven DEGENERACY, two ~32kly halves should each route near-spansh and
sum well below the global 204j/333s (spansh 158). Caspian, M-50 layer, Sol->Beagle."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0; BUDGET = 400.0

nz = np.load(f"{LDIR}/neutron_index.npz")
NC = np.ascontiguousarray(nz["coords"], np.float64); NSC = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
MC = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_50ly.npz")["coords"], np.float64)
ld = open(f"{LDIR}/caspian_th10e.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
print(f"caspian J={J} tank={TANK}\n", flush=True)

def plan(A, B, label):
    """Route-scoped Oracle plan A->B: 2000ly tube of neutrons + M-50, no-fuel field, forbid_dry."""
    seg = B - A; L2 = float(seg @ seg)
    def tmask(c):
        t = np.clip(((c - A) @ seg) / L2, 0, 1); return np.linalg.norm(c - (A + t[:, None]*seg), axis=1) <= TUBE
    nm = tmask(NC); mm = tmask(MC)
    nc = NC[nm]; nsc = NSC[nm]; mc = MC[mm]
    coords = np.ascontiguousarray(np.vstack([nc, mc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(B, k=1)[1])
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(A, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, NCAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    jm = (len(seq)-1) if seq else None; el = time.time()-t0
    print(f"  {label:22} {str(jm):>5} jumps  {pops:>9,} pops  {el:5.0f}s  straight={np.linalg.norm(B-A):.0f}ly", flush=True)
    return jm, el

# split at the M-50 scoopable nearest the geometric midpoint (refuel there -> clean handoff)
MID = (SOL + BEAGLE) / 2
split = MC[cKDTree(MC).query(MID, k=1)[1]]
print(f"midpoint={MID.round(0)}  split@nearest M-50={split.round(0)}\n", flush=True)

print("GLOBAL:", flush=True)
gj, gt = plan(SOL, BEAGLE, "Sol->Beagle (global)")
print("\nSEGMENTED (split at midpoint scoopable, refuel -> full tank each leg):", flush=True)
j1, t1 = plan(SOL, split, "Sol->split")
j2, t2 = plan(split, BEAGLE, "split->Beagle")
if j1 and j2:
    tot = j1 + j2
    print(f"\n  SEGMENTED total = {tot} jumps ({j1}+{j2})  vs global {gj}  vs spansh 158", flush=True)
    print(f"  time: segmented {t1+t2:.0f}s serial / {max(t1,t2):.0f}s parallel  vs global {gt:.0f}s", flush=True)
