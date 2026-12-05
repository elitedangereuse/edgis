"""P2: per-dest full-galaxy hfield at MAX (light-tank) reach -> ONE file per hub,
admissible for every ship + every approach route. argv: name x y z [Jmax] [BM].

Stacks [neutron, M-50, completion] in the SAME order as the Oracle route tube and
runs backward_min_jumps to the dest, so the serving loader can slice it per route.

Writes an index-version STAMP (index_version + layer sizes lenN/lenM/lenC) next to
the field: the loader (_oracle_backbone) only slices a cache whose stamp matches the
LIVE index + layers, because the field is POSITION-indexed and the neutron index
regenerates (feeders add neutrons), which shifts every position. => REBUILD hot-dest
caches whenever the neutron index refreshes; a stale stamp just forces a (correct)
per-route build, no bad routes. index_version is read via NeutronIndex.load so it is
byte-identical to what the serving process computes from the same neutron_index.npz."""
import sys, time, resource
import numpy as np
from scipy.spatial import cKDTree

sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route          # native kernel
sys.path.insert(0, "/mnt/data/trilateration")                        # NeutronIndex (+ .version)
from routing import NeutronIndex

CACHE = "/mnt/data/trilateration/edgis_dev/cache"
NEUTRON_NPZ = "/mnt/data/trilateration/neutron_index.npz"
name = sys.argv[1]
DEST = np.array([float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])])
J = float(sys.argv[5]) if len(sys.argv) > 5 else 85.0
BM = float(sys.argv[6]) if len(sys.argv) > 6 else 6.0


def gb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6


t0 = time.time()
# Load via NeutronIndex so the stamp's index_version matches the serving process.
idx = NeutronIndex.load(NEUTRON_NPZ)
NC = np.ascontiguousarray(idx.coords, np.float64)
M = np.load(f"{CACHE}/oracle_mlayer_coords.npy")
CO = np.load(f"{CACHE}/oracle_completion_coords.npy")
lenN, lenM, lenC = len(NC), len(M), len(CO)
coords = np.ascontiguousarray(np.vstack([NC, M, CO]))
is_neu = np.ascontiguousarray(np.concatenate(
    [np.ones(lenN, np.uint8), np.zeros(lenM + lenC, np.uint8)]))
del M, CO
tree = cKDTree(coords); dst = int(tree.query(DEST, k=1)[1]); del tree
print(f"[{name}] {len(coords):,} nodes dst={dst} J={J} BM={BM} ver={idx.version} "
      f"(setup {time.time()-t0:.0f}s) building...", flush=True)

t2 = time.time()
hf = np.ascontiguousarray(np.asarray(
    edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0),
    np.int32))
out = f"{CACHE}/hfield_{name}_fullgalaxy_maxreach.npz"
# Stamp keys must match _hfield_registry()/hfield_cache_stamp(): index_version, lenN, lenM, lenC.
np.savez(out, hfield=hf, dst=dst, J=J, bm=BM, dest=DEST,
         index_version=idx.version, lenN=lenN, lenM=lenM, lenC=lenC)
print(f"[{name}] DONE build={time.time()-t2:.0f}s "
      f"unreach={100*float((hf<0).sum())/len(hf):.2f}% size={hf.nbytes//(1<<20)}MB "
      f"peakGB={gb():.1f} ver={idx.version} -> {out}", flush=True)
