"""Rim degeneracy across ships: is the Beagle +39 an anaconda/low-tank artifact or a trend?
Our engine (route-scoped 2000ly tube + ADAPTIVE layer: caspian->M-150, others->M-50) on
Sol->Beagle for type10/cobra/krait/caspian -> pops+jumps+time (pops is the degeneracy signal).
Then spansh beam for the ships that'd actually fly the rim (caspian, cobra). go-easy on spansh."""
import os, sys, time, json, urllib.request, urllib.parse
import numpy as np
sys.path.insert(0, "/tmp/edgis_probe"); import edgis_route
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
from scipy.spatial import cKDTree
print("kernel", edgis_route.__version__, flush=True)
LDIR = "/mnt/data/trilateration"; CACHE = f"{LDIR}/edgis_dev/cache"
SOL = np.array([0., 0, 0.]); BEAGLE = np.array([-1111.5625, -134.21875, 65269.75])
TUBE = 2000.0; NCAP = 64; SML = 1000.0
UA = {"User-Agent": "EDGIS", "Accept": "application/json"}
# ship -> (loadout, adaptive layer tier)
SHIPS = [("type10", "type10_ptn.json", 50), ("cobra", "cobra_mkv.json", 50),
         ("krait", "krait_phantom.json", 50), ("caspian", "caspian_th10e.json", 150)]

def tube_mask(c):
    seg = BEAGLE - SOL; L2 = float(seg @ seg); t = np.clip(((c - SOL) @ seg) / L2, 0, 1)
    return np.linalg.norm(c - (SOL + t[:, None]*seg), axis=1) <= TUBE

nz = np.load(f"{LDIR}/neutron_index.npz")
nc_all = np.ascontiguousarray(nz["coords"], np.float64); nsc_all = (np.asarray(nz["scoop"], np.float64) <= SML).astype(np.uint8)
nm = tube_mask(nc_all); nc = nc_all[nm]; nsc = nsc_all[nm]
print(f"neutrons in 2000ly Beagle tube: {len(nc):,}", flush=True)
MLAYER = {}
for S in (50, 150):
    mc = np.ascontiguousarray(np.load(f"{CACHE}/mlayer_m_{S}ly.npz")["coords"], np.float64)
    MLAYER[S] = np.ascontiguousarray(mc[tube_mask(mc)])
    print(f"  M-{S} in tube: {len(MLAYER[S]):,}", flush=True)

print(f"\n{'ship':9} {'tank':>4} {'layer':>6} {'nodes':>10} {'jumps':>5} {'pops':>10} {'s':>6}", flush=True)
print("-"*58, flush=True)
RES = {}
for name, f, tier in SHIPS:
    ld = open(f"{LDIR}/{f}").read(); p = fsd.parse_loadout(ld)
    J = round(float(p.max_range_full()), 2); BM = fsd.detect_supercharge(ld); TANK = int(fsd.tank_capacity_jumps(p))
    mc = MLAYER[tier]
    coords = np.ascontiguousarray(np.vstack([nc, mc]))
    is_neu = np.ascontiguousarray(np.concatenate([np.ones(len(nc), np.uint8), np.zeros(len(mc), np.uint8)]))
    scoop = np.ascontiguousarray(np.concatenate([nsc, np.ones(len(mc), np.uint8)]))
    tree = cKDTree(coords); dst = int(tree.query(BEAGLE, k=1)[1])
    hf = np.ascontiguousarray(np.asarray(edgis_route.backward_min_jumps(coords, [dst], J, BM, is_neutron=is_neu, gap_k=0), np.int32))
    dd, ii = tree.query(SOL, k=8)
    srcs = [(int(i), 0. if x < 1e-6 else float(np.ceil(x/J))) for i, x in zip(ii, dd)]
    t0 = time.time()
    seq, cost, pops = edgis_route.ondemand_search(coords, srcs, [(dst, 0.)], J, BM, 300., NCAP,
        scoop=scoop, tank_jumps=TANK, is_neutron=is_neu, hfield=hf, forbid_dry=True)
    jm = (len(seq)-1) if seq else None
    RES[name] = jm
    print(f"{name:9} {TANK:>4} {('M-'+str(tier)):>6} {len(coords):>10,} {str(jm):>5} {pops:>10,} {time.time()-t0:6.0f}", flush=True)

# spansh beam for the rim-flying ships
def spansh_beam(ld, dst_id="81973396946"):
    p = fsd.parse_loadout(ld, 0.0)
    b = {"algorithm": "beam", "source": "10477373803", "destination": dst_id,
         "is_supercharged": "0", "use_supercharge": "1", "use_injections": "0",
         "use_injections_when_required": "0", "exclude_secondary": "0", "refuel_every_scoopable": "0",
         "fuel_power": f"{p.fuel_power:g}", "fuel_multiplier": f"{p.fuel_multiplier:g}",
         "optimal_mass": f"{p.optimal_mass:g}", "base_mass": f"{p.base_mass + p.reserve_size + p.cargo:g}",
         "tank_size": f"{p.tank_size:g}", "internal_tank_size": f"{p.reserve_size:g}", "reserve_size": "0",
         "max_fuel_per_jump": f"{p.max_fuel_per_jump:g}", "range_boost": f"{p.range_boost:g}",
         "supercharge_multiplier": f"{int(fsd.detect_supercharge(ld))}", "injection_multiplier": "2",
         "max_time": "120", "ship_build": fsd.to_slef(ld)}
    data = urllib.parse.urlencode(b).encode()
    job = json.load(urllib.request.urlopen(urllib.request.Request("https://spansh.co.uk/api/generic/route", data=data, headers=UA), timeout=30)).get("job")
    for _ in range(200):
        time.sleep(1.5)
        poll = json.load(urllib.request.urlopen(f"https://spansh.co.uk/api/results/{job}", timeout=30))
        if poll.get("result"): return max(0, len(poll["result"].get("jumps", []))-1)
    return None

print("\nspansh BEAM on Sol->Beagle (rim-flying ships):", flush=True)
for name, f in [("caspian", "caspian_th10e.json"), ("cobra", "cobra_mkv.json")]:
    try: sp = spansh_beam(open(f"{LDIR}/{f}").read())
    except Exception as e: sp = f"ERR {type(e).__name__}"
    ours = RES.get(name)
    vs = (f"ours {ours} vs spansh {sp} = {ours-sp:+d}" if isinstance(sp, int) and ours else "")
    print(f"  {name:9} spansh={sp}   {vs}", flush=True)
    time.sleep(10)
