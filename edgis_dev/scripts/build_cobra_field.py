"""Build the no-fuel hfield for the Cobra Mk V (added after the main batch)."""
import os, sys, time
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
COL = np.array([-9530.5, -910.28125, 19808.125])
z = np.load(f"{CACHE}/stage1_sol_cutter.npz")
coords = np.ascontiguousarray(z["coords"], np.float64)
is_neu = np.ascontiguousarray(z["is_neu"], np.uint8)
dst = int(z["dst"])
src = int(cKDTree(coords).query(COL, k=1)[1])
ld = open(f"{LDIR}/cobra_mkv.json").read(); p = fsd.parse_loadout(ld)
J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld)
t0 = time.time()
hf = np.ascontiguousarray(np.asarray(
    edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0),
    dtype=np.int32))
np.savez(f"{CACHE}/hfield_sol_cobra.npz", hfield=hf, dst=dst, J=J, bm=BM, src=src)
print(f"cobra J={J} bm={BM} boost={BM*J:.1f} build={time.time()-t0:.1f}s "
      f"reach_src={hf[src]} unreach={100.0*float((hf<0).sum())/len(hf):.2f}%", flush=True)
