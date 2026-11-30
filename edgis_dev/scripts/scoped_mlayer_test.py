"""SCOPED coverage test (option a): does the M-dwarf refuel layer close the
low-tank gap vs the thin R180 tube? Same 1500ly tube of neutrons both sides;
ONLY the scoopable layer differs:
  A = neutrons + old R180 tube (609k, central 180ly only)
  B = neutrons + M-layer (50ly, covers the FULL off-axis tube)
ondemand_search + no-fuel hfield + forbid_dry (fuel-safe). Low-tank ships."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0]); COL = np.array([-9530.5, -910.28125, 19808.125])
R_TUBE = 1500.0; NCAP = 64; SML = 1000.0
SHIPS = [("krait", "krait_phantom.json", 94), ("caspian", "caspian_th10e.json", 49)]

def tube_mask(c):
    seg = SOL - COL; L2 = seg @ seg
    t = np.clip(((c - COL) @ seg) / L2, 0, 1)
    proj = COL + t[:, None] * seg
    return np.linalg.norm(c - proj, axis=1) <= R_TUBE

# neutrons (+ scoop flag) in tube
nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64)
nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML)
nm = tube_mask(nc_all)
nc = nc_all[nm]; nsc = nsc_all[nm].astype(np.uint8)
print(f"neutrons in {R_TUBE:.0f}ly tube: {len(nc):,}", flush=True)
# old R180 tube scoopables (from stage1, the non-neutron nodes)
s1 = np.load(f"{CACHE}/stage1_sol_cutter.npz")
s1c = np.asarray(s1["coords"], np.float64); s1n = np.asarray(s1["is_neu"], np.uint8)
tube_old = np.ascontiguousarray(s1c[s1n == 0]); tube_old = tube_old[tube_mask(tube_old)]
print(f"old R180 tube scoopables in tube: {len(tube_old):,}", flush=True)
# M-layer in tube
mz = np.load(f"{CACHE}/mlayer_m_50ly.npz")
mc_all = np.ascontiguousarray(mz["coords"], np.float64)
mc = mc_all[tube_mask(mc_all)]
print(f"M-layer in tube: {len(mc):,}  (M-layer total {len(mc_all):,})\n", flush=True)

def build_graph(scoop_coords):
    coords = np.ascontiguousarray(np.vstack([nc, scoop_coords]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(scoop_coords), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(scoop_coords), np.uint8)]))
    tree = cKDTree(coords)
    dst = int(tree.query(SOL, k=1)[1])
    return coords, is_neu, scoop, tree, dst

GRAPHS = {"A old-tube": build_graph(tube_old), "B M-layer": build_graph(mc)}
for tag, (coords, is_neu, scoop, tree, dst) in GRAPHS.items():
    print(f"{tag}: {len(coords):,} nodes", flush=True)

print(f"\n{'ship':9} {'graph':11} {'tank':>4} {'jumps':>5} {'spansh':>6} {'vs':>4} {'pops':>10} {'s':>6}")
print("-"*62, flush=True)
for name, f, sp in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    for tag, (coords, is_neu, scoop, tree, dst) in GRAPHS.items():
        hf = np.ascontiguousarray(np.asarray(
            edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
        def ends(q):
            dd, ii = tree.query(q, k=8)
            return [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
        srcs = ends(COL)
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 300., NCAP,
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
        jm = (len(seq)-1) if seq else None
        vs = (f"{jm-sp:+d}" if (jm and sp) else ("-" if jm else "NOROUTE"))
        print(f"{name:9} {tag:11} {TANK:>4} {str(jm):>5} {str(sp):>6} {vs:>4} {pops:>10,} {time.time()-t0:6.1f}", flush=True)
