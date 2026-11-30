"""Build the M-dwarf REFUEL LAYER (community data: spansh systems_big, NO procgen).
Grid-cell representative at CELL ly = one M-dwarf per occupied cell (coverage-
preserving downsample, same DISTINCT ON recipe as the bridge/tube build). Streams
server-side into a cached npz (coords + id64) alongside the neutron network.
Replaces the thin R180 tube. Galaxy-wide, route-agnostic."""
import os, sys, time, resource
import numpy as np
import psycopg

CELL = float(sys.argv[1]) if len(sys.argv) > 1 else 50.0
CAP = 90_000_000  # preallocate (M-25 ~65M: barely thins, median M spacing ~12ly)
OUT = f"/mnt/data/trilateration/edgis_dev/cache/mlayer_m_{int(CELL)}ly.npz"

conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
with conn.cursor() as c0:
    c0.execute("SET statement_timeout=0")          # build query runs a few minutes
    c0.execute("SET work_mem='512MB'")              # help the big sort

coords = np.empty((CAP, 3), dtype=np.float64)
id64 = np.empty(CAP, dtype=np.int64)
g = f"floor(ST_X(coords)/{CELL})::int, floor(ST_Y(coords)/{CELL})::int, floor(ST_Z(coords)/{CELL})::int"
SQL = f"""SELECT DISTINCT ON ({g}) ST_X(coords), ST_Y(coords), ST_Z(coords), id64
          FROM systems_big WHERE left(mainstar,1)='M'
          ORDER BY {g}"""

t0 = time.time(); n = 0
cur = conn.cursor(name="mstream")      # server-side cursor (streams, no client buffering)
cur.itersize = 200000
cur.execute(SQL)
print(f"query issued (sorting ~76.6M M-dwarfs by {CELL}ly cell)...", flush=True)
while True:
    rows = cur.fetchmany(200000)
    if not rows:
        break
    k = len(rows)
    blk = np.asarray(rows, dtype=object)
    coords[n:n+k, 0] = blk[:, 0].astype(np.float64)
    coords[n:n+k, 1] = blk[:, 1].astype(np.float64)
    coords[n:n+k, 2] = blk[:, 2].astype(np.float64)
    id64[n:n+k] = blk[:, 3].astype(np.int64)
    n += k
    if n % 2_000_000 < 200000:
        print(f"  {n:,} stars  [{time.time()-t0:.0f}s]  peak {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6:.2f}GB", flush=True)
cur.close(); conn.close()

coords = np.ascontiguousarray(coords[:n])
id64 = np.ascontiguousarray(id64[:n])
np.savez(OUT, coords=coords, id64=id64, cell_ly=CELL)
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6
print(f"\nM-layer built: {n:,} M-dwarfs @ {CELL}ly cells  [{time.time()-t0:.0f}s]  peak {peak:.2f}GB")
print(f"saved {OUT}  ({coords.nbytes/1e6:.0f}MB coords + {id64.nbytes/1e6:.0f}MB id64)")
# quick coverage spot-check vs the Colonia->Sol line
from scipy.spatial import cKDTree
tree = cKDTree(coords)
COL = np.array([-9530.5, -910.28125, 19808.125]); SOL = np.array([0., 0, 0])
pts = COL[None] + np.linspace(0, 1, 100)[:, None] * (SOL - COL)[None]
d, _ = tree.query(pts, k=1)
print(f"coverage Colonia->Sol: nearest M-rep p50={np.percentile(d,50):.1f} p99={np.percentile(d,99):.1f} max={d.max():.1f}ly")
