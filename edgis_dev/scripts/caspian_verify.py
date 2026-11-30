"""Verify the caspian rim anomaly: does DENSER coverage make routing WORSE (the smell)?
Caspian on Sol->Beagle (2000ly tube) across M-150 / M-50 / M-25 (cached grids), 600s budget,
report hf[src] (connectivity), jumps, pops, time, pops/sec. Expectation to confirm:
connectivity INCREASES with density (M-150 hf=-1 -> denser reachable), but SEARCH SLOWS with
density (bigger graph -> costlier neighbour-gen/pop -> M-25 timed out at 300s but routes at 600s)."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0; BUDGET = 600.0

def tube_mask(c):
    seg = BEAGLE - SOL; L2 = float(seg @ seg); t = np.clip(((c - SOL) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (SOL + t[:, None]*seg), axis=1) <= TUBE

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm]
ld = open(f"{LDIR}/caspian_th10e.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
print(f"caspian J={J} tank={TANK} boost={BM*J:.0f}; neutrons in tube {len(nc):,}\n", flush=True)

print(f"{'layer':7} {'M_in_tube':>10} {'nodes':>10} {'hf[src]':>8} {'jumps':>6} {'pops':>10} {'s':>5} {'pops/s':>8}", flush=True)
print("-"*72, flush=True)
for tier in (150, 50, 25):
    mc_all = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_{tier}ly.npz")["coords"], np.float64)
    mc = np.ascontiguousarray(mc_all[tube_mask(mc_all)]); del mc_all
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
    el = time.time()-t0; jm = (len(seq)-1) if seq else None
    print(f"M-{tier:<5} {len(mc):>10,} {len(coords):>10,} {int(hf[src]):>8} {str(jm):>6} {pops:>10,} {el:5.0f} {pops/max(el,0.1):8.0f}", flush=True)
