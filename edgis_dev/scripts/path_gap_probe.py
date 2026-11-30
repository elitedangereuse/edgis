"""Locate the rim disconnection cheaply (no field build). Sample along Sol->Beagle; at each
point measure nearest NEUTRON, nearest M-dwarf, nearest ANY-scoopable (KGBFOAM). Then per ship
(boost, J) count 'stuck' points (no neutron within boost AND no M within J) and check whether
ANY-scoopable within J would rescue them (M-only miss) or not (genuine void). Tests: (1) region
density -- where are the M gaps; (2) does including other scoopable types fill M's gaps."""
import os, sys, time
import numpy as np
import psycopg
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
N = 300
conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
cur = conn.cursor(); cur.execute("SET statement_timeout=15000")
NRADII = [60., 150., 300., 500., 900.]   # neutron search (up to ~boost)
SRADII = [20., 50., 100., 200., 400.]    # scoopable search (up to a bit past J)

def nearest(p, where, radii):
    for R in radii:
        cur.execute(f"SELECT min(ST_3DDistance(coords, ST_MakePoint(%s,%s,%s))) FROM systems_big "
                    f"WHERE ST_3DDWithin(coords, ST_MakePoint(%s,%s,%s), %s) AND {where}",
                    (p[0],p[1],p[2],p[0],p[1],p[2],R))
        r = cur.fetchone()
        if r and r[0] is not None: return float(r[0])
    return 9e9  # none within max radius

NEU = "mainstar IN ('N','Neutron Star')"
MDW = "left(mainstar,1)='M'"
SCO = "left(mainstar,1) IN ('O','B','A','F','G','K','M')"

pts = SOL[None] + np.linspace(0, 1, N)[:, None] * (BEAGLE - SOL)[None]
nn = np.empty(N); nm = np.empty(N); ns = np.empty(N)
t0 = time.time()
for i, p in enumerate(pts):
    nn[i] = nearest(p, NEU, NRADII); nm[i] = nearest(p, MDW, SRADII); ns[i] = nearest(p, SCO, SRADII)
print(f"sampled {N} points along Sol->Beagle (65kly) [{time.time()-t0:.0f}s]\n", flush=True)
def pct(a): return f"p50={np.percentile(a,50):.0f} p90={np.percentile(a,90):.0f} p99={np.percentile(a,99):.0f} max={a[a<8e9].max() if (a<8e9).any() else -1:.0f}"
print(f"nearest NEUTRON:      {pct(nn)}", flush=True)
print(f"nearest M-dwarf:      {pct(nm)}", flush=True)
print(f"nearest ANY-scoop:    {pct(ns)}", flush=True)
print(flush=True)
for name, boost, J in [("type10", 211, 53), ("cobra", 224, 56), ("krait", 260, 65), ("anaconda", 268, 67), ("caspian", 470, 78)]:
    m_stuck = (nn > boost) & (nm > J)          # no boost + no M-plain-hop
    void    = (nn > boost) & (ns > J)          # no boost + no ANY-scoop-plain-hop (genuine void)
    rescued = int(m_stuck.sum() - void.sum())  # M-stuck but ANY-scoop within J -> other type fills it
    print(f"{name:9} boost={boost} J={J}: M-stuck pts={int(m_stuck.sum())}  genuine-void pts={int(void.sum())}  "
          f"rescued-by-other-type={rescued}", flush=True)
conn.close()
