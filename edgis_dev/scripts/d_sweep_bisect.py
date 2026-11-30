"""Answer D (distance where we fall behind spansh; ship-dependent?) + bisect the rim finely.
cap=512 (the FIXED engine, post-pathology). Toward Beagle, waypoints snapped to M-50 stars
(coords for us, id64 for spansh). Caspian + anaconda cumulative (D); caspian per-segment (bisect).
go-easy on spansh (10s between calls)."""
import os, sys, time, json, urllib.request, urllib.parse
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; SML = 1000.0; CAP = 512; BUDGET = 300.0
UA = {"User-Agent": "EDGIS", "Accept": "application/json"}
nz = np.load(f"{LDIR}/neutron_index.npz")
NC = np.ascontiguousarray(nz["coords"], np.float64); NSC = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
mz = np.load(f"{CACHE}/mlayer_m_50ly.npz"); MC = np.ascontiguousarray(mz["coords"], np.float64); MID64 = np.asarray(mz["id64"], np.int64)
MTREE = cKDTree(MC)
# waypoints toward Beagle at ~[15,30,45,65]kly, snapped to nearest M-50 star (coords + id64)
DISTS = [15000., 30000., 45000., 65279.]
WP = []
u = BEAGLE / np.linalg.norm(BEAGLE)
for d in DISTS:
    idx = int(MTREE.query(SOL + u*d, k=1)[1]); WP.append((d, MC[idx], int(MID64[idx])))
print("waypoints (dist, id64):", [(int(d), i) for d, _, i in WP], "\n", flush=True)

def plan(A, B, J, BM, TANK):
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
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, BUDGET, CAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    return ((len(seq)-1) if seq else None), pops, time.time()-t0

def spansh(ld, dst_id):
    p = fsd.parse_loadout(ld, 0.0)
    b = {"algorithm":"beam","source":"10477373803","destination":str(dst_id),"is_supercharged":"0",
         "use_supercharge":"1","use_injections":"0","use_injections_when_required":"0","exclude_secondary":"0",
         "refuel_every_scoopable":"0","fuel_power":f"{p.fuel_power:g}","fuel_multiplier":f"{p.fuel_multiplier:g}",
         "optimal_mass":f"{p.optimal_mass:g}","base_mass":f"{p.base_mass+p.reserve_size+p.cargo:g}",
         "tank_size":f"{p.tank_size:g}","internal_tank_size":f"{p.reserve_size:g}","reserve_size":"0",
         "max_fuel_per_jump":f"{p.max_fuel_per_jump:g}","range_boost":f"{p.range_boost:g}",
         "supercharge_multiplier":f"{int(fsd.detect_supercharge(ld))}","injection_multiplier":"2",
         "max_time":"120","ship_build":fsd.to_slef(ld)}
    job = json.load(urllib.request.urlopen(urllib.request.Request("https://spansh.co.uk/api/generic/route",
        data=urllib.parse.urlencode(b).encode(), headers=UA), timeout=30)).get("job")
    for _ in range(200):
        time.sleep(1.5)
        poll = json.load(urllib.request.urlopen(f"https://spansh.co.uk/api/results/{job}", timeout=30))
        if poll.get("result"): return max(0, len(poll["result"].get("jumps", []))-1)
    return None

for name, f in [("caspian","caspian_th10e.json"),("anaconda","anaconda.json")]:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()),2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    print(f"=== {name} J={J} tank={TANK} === D-sweep (cumulative Sol->W):", flush=True)
    print(f"  {'dist':>6} {'ours':>5} {'spansh':>6} {'vs':>5} {'ratio':>6} {'s':>4}", flush=True)
    for d, w, wid in WP:
        oj, _, ot = plan(SOL, w, J, BM, TANK)
        try: sj = spansh(ld, wid)
        except Exception as e: sj = None
        r = (f"{oj/sj:.2f}" if (oj and sj) else "-"); vs = (f"{oj-sj:+d}" if (oj and sj) else "-")
        print(f"  {int(d):>6} {str(oj):>5} {str(sj):>6} {vs:>5} {r:>6} {ot:4.0f}", flush=True)
        time.sleep(10)
    if name == "caspian":
        print("  bisect (per-segment W[k-1]->W[k], jumps/kly):", flush=True)
        prev = (0., SOL)
        for d, w, wid in WP:
            sj, pops, st = plan(prev[1], w, J, BM, TANK); dd = (d - prev[0]) / 1000.0
            print(f"    seg {int(prev[0])}->{int(d)}  {str(sj):>4}j  {(sj/dd if sj else 0):4.1f} j/kly  pops={pops:,} {st:.0f}s", flush=True)
            prev = (d, w)
    print(flush=True)
