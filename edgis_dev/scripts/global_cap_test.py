"""Quantify the neighbor_cap fix on the FULL route. Caspian + anaconda, Sol->Beagle (65kly),
M-50, neighbor_cap {64, 512, 4096}. cap-64 was the pathology (caspian 204/4.16M pops/328s).
How much does a bigger cap erase of the slowness AND the +jumps gap vs spansh (caspian 158,
anaconda 345)? This tells us whether the 'degeneracy' is mostly the cap."""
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
MC = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_50ly.npz")["coords"], np.float64)

# build the Sol->Beagle tube graph ONCE (ship-agnostic coords/scoop)
seg = BEAGLE - SOL; L2 = float(seg @ seg)
def tm(c):
    t = np.clip(((c - SOL) @ seg) / L2, 0, 1); return np.linalg.norm(c - (SOL + t[:, None]*seg), axis=1) <= TUBE
nmask = tm(NC); mmask = tm(MC); nc = NC[nmask]; nsc = NSC[nmask]; mc = MC[mmask]
coords = np.ascontiguousarray(np.vstack([nc, mc]))
is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
tree = cKDTree(coords); dst = int(tree.query(BEAGLE, k=1)[1])
print(f"Sol->Beagle tube: {len(coords):,} nodes\n", flush=True)
print(f"{'ship':9} {'cap':>5} {'jumps':>5} {'spansh':>6} {'vs':>4} {'pops':>10} {'s':>5}", flush=True)
print("-"*52, flush=True)
for name, f, sp in [("caspian","caspian_th10e.json",158),("anaconda","anaconda.json",345)]:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(SOL, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    for cap in (64, 512, 4096):
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, int(cap),
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
        jm = (len(seq)-1) if seq else None; el = time.time()-t0
        vs = (f"{jm-sp:+d}" if jm else "-")
        print(f"{name:9} {cap:>5} {str(jm):>5} {sp:>6} {vs:>4} {pops:>10,} {el:5.0f}", flush=True)
    print(flush=True)
