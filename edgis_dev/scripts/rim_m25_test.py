"""Test the coverage-preserving idea + drop-the-ship-dimension idea at once: a SINGLE finer
layer (M-25, ~43ly max grid gap < every ship's plain reach) for ALL ships on the rim.
Reconnect check: hf[src] (-1 = still disconnected). If M-25 flips the NOROUTE ships to
reachable, the grid-coarseness was the cause and ONE layer serves all (no per-tank tier)."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0
SHIPS = [("type10","type10_ptn.json"),("cobra","cobra_mkv.json"),("krait","krait_phantom.json"),
         ("anaconda","anaconda.json"),("caspian","caspian_th10e.json")]

def tube_mask(c):
    seg = BEAGLE - SOL; L2 = float(seg @ seg); t = np.clip(((c - SOL) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (SOL + t[:, None]*seg), axis=1) <= TUBE

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm]
mc_all = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_25ly.npz")["coords"], np.float64)
mc = np.ascontiguousarray(mc_all[tube_mask(mc_all)])
print(f"2000ly Beagle tube: neutrons {len(nc):,} + M-25 {len(mc):,} = {len(nc)+len(mc):,} nodes\n", flush=True)

coords = np.ascontiguousarray(np.vstack([nc, mc]))
is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
tree = cKDTree(coords); dst = int(tree.query(BEAGLE, k=1)[1]); src = int(tree.query(SOL, k=1)[1])
print(f"{'ship':9} {'J':>5} {'tank':>4} {'hf[src]':>8} {'jumps':>6} {'pops':>10} {'s':>5}  (spansh ref)", flush=True)
print("-"*62, flush=True)
REF = {"caspian":158,"cobra":406}
for name, f in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(SOL, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 300., NCAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    jm = (len(seq)-1) if seq else None
    print(f"{name:9} {J:5.1f} {TANK:>4} {int(hf[src]):>8} {str(jm):>6} {pops:>10,} {time.time()-t0:5.0f}  {REF.get(name,'')}", flush=True)
