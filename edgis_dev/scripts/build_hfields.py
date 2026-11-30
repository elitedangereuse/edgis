"""STEP 1 (Engine A finish): build the CHEAP fuel-agnostic no-fuel heuristic field
(backward_min_jumps) per ship's reach over the SHARED Sol graph (neutrons<=100ls +
R180 scoopable tube from stage1). This is the ship-agnostic (tank-agnostic) field --
NOT the per-ship FUEL field that crashed braben. Depends only on reach = boost_mult*J,
so one per ship-reach; tiny (n*i32) and fast. Caches each to edgis_dev/cache/.
Priority order: caspian (user's TH10E) first, cutter last."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)

LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
COL = np.array([-9530.5, -910.28125, 19808.125])
# Priority: caspian first; cutter last (edge case, deprioritized per user).
SHIPS = [("caspian", "caspian_th10e.json"), ("anaconda", "anaconda.json"),
         ("krait", "krait_phantom.json"), ("type10", "type10_ptn.json"),
         ("courier", "imperial_courier_ptn.json"), ("cutter", "imperial_cutter_ptn.json")]

z = np.load(f"{CACHE}/stage1_sol_cutter.npz")
coords = np.ascontiguousarray(z["coords"], np.float64)
is_neu = np.ascontiguousarray(z["is_neu"], np.uint8)
dst = int(z["dst"])
print(f"shared Sol graph: {len(coords):,} nodes  dst={dst}", flush=True)
tree = cKDTree(coords)
src = int(tree.query(COL, k=1)[1])
print(f"Colonia src node={src}\n", flush=True)

print(f"{'ship':9} {'J':>6} {'bm':>4} {'boost':>6} {'build_s':>8} {'MB':>5} "
      f"{'reach_src':>9} {'unreach%':>8}")
for name, f in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld)
    t0 = time.time()
    hf = np.ascontiguousarray(np.asarray(
        edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0),
        dtype=np.int32))
    tb = time.time() - t0
    np.savez(f"{CACHE}/hfield_sol_{name}.npz", hfield=hf, dst=dst, J=J, bm=BM, src=src)
    unreach = 100.0 * float((hf < 0).sum()) / len(hf)
    print(f"{name:9} {J:6.2f} {BM:4.1f} {BM*J:6.1f} {tb:8.1f} {hf.nbytes//(1<<20):5} "
          f"{hf[src]:9} {unreach:7.2f}%", flush=True)
print("\nstep 1 done: per-ship no-fuel hfields cached (hfield_sol_<ship>.npz)")
