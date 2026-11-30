"""FULL DEBUG (principle 4): why do type10/cobra/caspian NOROUTE on the rim (pops=1)?
For each ship+layer on the 2000ly Beagle tube, report hf[src] (backward-field cost-to-go
from the source; -1 = goal UNREACHABLE in the no-fuel graph = disconnected for that reach)
and hf[dst]. Also retry caspian on M-50 (test: does the adaptive M-150 rule break the rim?).
hf[src] = -1 -> graph disconnected (reach too short / layer too sparse to bridge a gap).
hf[src] >= 0 but NOROUTE -> no-fuel reachable but forbid_dry FUEL-infeasible."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0
# (ship, loadout, layer tier) -- caspian tested at BOTH 150 and 50
CASES = [("type10", "type10_ptn.json", 50), ("cobra", "cobra_mkv.json", 50),
         ("krait", "krait_phantom.json", 50), ("caspian", "caspian_th10e.json", 150),
         ("caspian", "caspian_th10e.json", 50)]

def tube_mask(c):
    seg = BEAGLE - SOL; L2 = float(seg @ seg); t = np.clip(((c - SOL) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (SOL + t[:, None]*seg), axis=1) <= TUBE

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm]
MLAYER = {}
for S in (50, 150):
    mc = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_{S}ly.npz")["coords"], np.float64)
    MLAYER[S] = np.ascontiguousarray(mc[tube_mask(mc)])
print(f"neutrons {len(nc):,}  M-50 {len(MLAYER[50]):,}  M-150 {len(MLAYER[150]):,}\n", flush=True)

print(f"{'ship':9} {'J':>5} {'boost':>5} {'tank':>4} {'layer':>6} {'hf[src]':>8} {'hf[dst]':>8} {'jumps':>6} {'pops':>9}", flush=True)
print("-"*70, flush=True)
for name, f, tier in CASES:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    mc = MLAYER[tier]
    coords = np.ascontiguousarray(np.vstack([nc, mc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(BEAGLE, k=1)[1]); src = int(tree.query(SOL, k=1)[1])
    hf = np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32)
    dd, ii = tree.query(SOL, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 120., NCAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=np.ascontiguousarray(hf), forbid_dry=True)
    jm = (len(seq)-1) if seq else None
    # how many of the 8 src candidates are reachable in the backward field?
    src_reach = [int(hf[i]) for i, _ in srcs]
    print(f"{name:9} {J:5.1f} {BM*J:5.0f} {TANK:>4} {('M-'+str(tier)):>6} {int(hf[src]):>8} {int(hf[dst]):>8} {str(jm):>6} {pops:>9,}  src8_hf={src_reach}", flush=True)
