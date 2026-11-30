"""STEP 2 (Engine A finish): MEASURE plain ondemand_search + the cheap no-fuel
hfield (NO weighting, NO per-ship fuel field) across ships, Colonia->Sol.
forbid_dry=True -> fuel-safe route directly (no separate enforcement layer).
Real per-ship tank_jumps; neighbor_cap=64 (the production wired value).
Report: jumps vs spansh, pops, cold/warm latency. If this is fast+optimal,
Engine A ships with NO per-ship field (best part is no part)."""
import os, sys, time, glob
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)

LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
COL = np.array([-9530.5, -910.28125, 19808.125])
NEIGHBOR_CAP = 64; BUDGET = 300.0
LOADOUT = {"caspian": "caspian_th10e.json", "anaconda": "anaconda.json",
           "krait": "krait_phantom.json", "type10": "type10_ptn.json",
           "courier": "imperial_courier_ptn.json", "cutter": "imperial_cutter_ptn.json",
           "cobra": "cobra_mkv.json"}
SPANSH = {"cutter": 131, "type10": 135, "courier": 138, "anaconda": 94,
          "krait": 94, "caspian": 49, "cobra": None}
# priority order for display
ORDER = ["caspian", "cobra", "anaconda", "krait", "type10", "courier", "cutter"]

z = np.load(f"{CACHE}/stage1_sol_cutter.npz")
coords = np.ascontiguousarray(z["coords"], np.float64)
is_neu = np.ascontiguousarray(z["is_neu"], np.uint8)
scoop = np.ascontiguousarray(z["scoop"], np.uint8)
dst = int(z["dst"])
tree = cKDTree(coords)
print(f"graph {len(coords):,} nodes  dst={dst}\n", flush=True)

def ends(q, J):
    dd, ii = tree.query(q, k=8)
    return [(int(i), 0.0 if x < 1e-6 else float(np.ceil(x / J))) for i, x in zip(ii, dd)]

print(f"{'ship':9} {'tank':>4} {'jumps':>5} {'spansh':>6} {'vs':>4} {'pops':>10} "
      f"{'cold_s':>7} {'warm_s':>7}")
print("-" * 62, flush=True)
for name in ORDER:
    fp = f"{CACHE}/hfield_sol_{name}.npz"
    if not os.path.exists(fp):
        print(f"{name:9}  (no hfield yet)", flush=True); continue
    hz = np.load(fp)
    hf = np.ascontiguousarray(hz["hfield"], np.int32)
    J = float(hz["J"]); BM = float(hz["bm"])
    p = fsd.parse_loadout(open(f"{LDIR}/{LOADOUT[name]}").read())
    TANK = int(fsd.tank_capacity_jumps(p))
    srcs = ends(COL, J)
    def run():
        t0 = time.time()
        seq, cost, pops = edgis_route.ondemand_search(
            coords, srcs, [(dst, 0.0)], J, BM, BUDGET, NEIGHBOR_CAP,
            scoop=scoop, tank_jumps=TANK, is_neutron=is_neu,
            hfield=hf, forbid_dry=True)
        return seq, pops, time.time() - t0
    seq, pops, t_cold = run()
    seq, pops, t_warm = run()
    jm = (len(seq) - 1) if seq else None
    sp = SPANSH[name]
    vs = (f"{jm - sp:+d}" if (jm is not None and sp) else ("-" if jm else "NOROUTE"))
    print(f"{name:9} {TANK:>4} {str(jm):>5} {str(sp):>6} {vs:>4} {pops:>10,} "
          f"{t_cold:7.1f} {t_warm:7.2f}", flush=True)
print("\nstep 2 done (plain hfield, no weighting, forbid_dry fuel-safe)")
