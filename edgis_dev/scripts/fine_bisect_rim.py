"""Refine the symptomatic 45->65k rim region (caspian, cap 512). Fine-bisect into 5kly sub-segments
and compare M-50 vs M-25 per sub-segment -> localize WHERE in the deep-rim approach the gap
concentrates, and how much is LAYER-COARSENESS (M-50->M-25 should drop jumps if detours) vs
irreducible. Cap 512 (fixed engine), instant for caspian."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; SML = 1000.0; CAP = 512; BUDGET = 300.0
nz = np.load(f"{LDIR}/neutron_index.npz")
NC = np.ascontiguousarray(nz["coords"], np.float64); NSC = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
M50 = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_50ly.npz")["coords"], np.float64)
M25 = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_25ly.npz")["coords"], np.float64)
ld = open(f"{LDIR}/caspian_th10e.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()),2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
u = BEAGLE / np.linalg.norm(BEAGLE)

def plan(A, B, MC):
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
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, CAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    return (len(seq)-1) if seq else None, pops

def snap(MC, d):
    return MC[cKDTree(MC).query(SOL + u*d, k=1)[1]]
bounds = [45000, 50000, 55000, 60000, 65279]
print(f"caspian cap={CAP}, fine-bisect 45->65k (5kly sub-segments), M-50 vs M-25:\n", flush=True)
print(f"{'segment':16} {'M-50 j':>7} {'j/kly':>6} {'M-25 j':>7} {'j/kly':>6} {'delta':>6}", flush=True)
for a, b in zip(bounds[:-1], bounds[1:]):
    A = snap(M50, a); B = snap(M50, b); dd = (b-a)/1000.0
    j50, _ = plan(A, B, M50)
    A2 = snap(M25, a); B2 = snap(M25, b)
    j25, _ = plan(A2, B2, M25)
    dl = (f"{j25-j50:+d}" if (j25 and j50) else "-")
    print(f"{int(a)}->{int(b):<8} {str(j50):>7} {(j50/dd if j50 else 0):6.1f} {str(j25):>7} {(j25/dd if j25 else 0):6.1f} {dl:>6}", flush=True)
