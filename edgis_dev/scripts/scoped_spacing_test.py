"""Adaptive refuel-density test: does matching M-layer spacing to tank-range fix
the caspian regression while keeping the low-tank win? Same 1500ly neutron tube;
vary the scoopable layer across {old-tube, M-50, M-150, M-300}. Matrix: ship x layer.
Expect: low-tank wants DENSE (50ly); big-tank caspian wants SPARSE (recovers to ~11s)."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0]); COL = np.array([-9530.5, -910.28125, 19808.125])
R_TUBE = 1500.0; NCAP = 64; SML = 1000.0
SHIPS = [("anaconda", "anaconda.json", 94), ("krait", "krait_phantom.json", 94)]

def tube_mask(c):
    seg = SOL - COL; L2 = seg @ seg
    t = np.clip(((c - COL) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (COL + t[:, None]*seg), axis=1) <= R_TUBE

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64)
nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm].astype(np.uint8)
print(f"neutrons in tube: {len(nc):,}", flush=True)

def load_scoop(tag, path, is_stage1=False):
    z = np.load(path)
    if is_stage1:
        c = np.asarray(z["coords"], np.float64); c = c[np.asarray(z["is_neu"], np.uint8) == 0]
    else:
        c = np.asarray(z["coords"], np.float64)
    c = np.ascontiguousarray(c[tube_mask(c)])
    print(f"  {tag}: {len(c):,} scoopables in tube", flush=True)
    return c

LAYERS = [("old-tube", load_scoop("old-tube", f"{CACHE}/stage1_sol_cutter.npz", True))]
for S in (50, 150, 300):
    p = f"{CACHE}/mlayer_m_{S}ly.npz"
    if os.path.exists(p): LAYERS.append((f"M-{S}", load_scoop(f"M-{S}", p)))

def build_graph(sc):
    coords = np.ascontiguousarray(np.vstack([nc, sc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(sc), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(sc), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(SOL, k=1)[1])
    return coords, is_neu, scoop, tree, dst

GRAPHS = {tag: build_graph(sc) for tag, sc in LAYERS}
print(f"\n{'ship':9} {'tank':>4} {'layer':9} {'jumps':>5} {'spansh':>6} {'vs':>4} {'nodes':>10} {'pops':>10} {'s':>6}")
print("-"*72, flush=True)
for name, f, sp in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    for tag, (coords, is_neu, scoop, tree, dst) in GRAPHS.items():
        hf = np.ascontiguousarray(np.asarray(
            edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
        dd, ii = tree.query(COL, k=8)
        srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 300., NCAP,
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
        jm = (len(seq)-1) if seq else None
        vs = (f"{jm-sp:+d}" if (jm and sp) else ("-" if jm else "NOROUTE"))
        print(f"{name:9} {TANK:>4} {tag:9} {str(jm):>5} {str(sp):>6} {vs:>4} {len(coords):>10,} {pops:>10,} {time.time()-t0:6.1f}", flush=True)
    print(flush=True)
