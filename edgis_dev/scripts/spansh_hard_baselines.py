"""Spansh BEAM baselines for the hard routes (anaconda), to compare vs our route-scoped
Engine A (Sol->SgrA 127, Sol->Beagle 384). Identical fuel params/supercharge, max_time=120
(give spansh a fair shot on hard routes). go-easy: 10s between calls. User signed off 2026-11-29."""
import os, sys, json, time, urllib.request, urllib.parse
sys.path.insert(0, "/mnt/data/trilateration"); import fsd
import psycopg
LDIR = "/mnt/data/trilateration"
txt = open(f"{LDIR}/anaconda.json").read()
p = fsd.parse_loadout(txt, 0.0)
UA = {"User-Agent": "EDGIS", "Accept": "application/json"}

conn = psycopg.connect(host="127.0.0.1", port=5432, user="trilateration", dbname="systems",
                       password=os.environ["DB_PASSWORD"], connect_timeout=10)
cur = conn.cursor()
def id64(name):
    cur.execute("SELECT id64 FROM systems_big WHERE name=%s LIMIT 1", (name,))
    r = cur.fetchone(); return str(r[0]) if r else None
SOL = id64("Sol"); SGRA = id64("Sagittarius A*"); BEAGLE = id64("Beagle Point")
conn.close()
print(f"id64: Sol={SOL} SgrA={SGRA} Beagle={BEAGLE}", flush=True)

def body(src, dst, algo, max_time):
    return {
        "algorithm": algo, "source": src, "destination": dst,
        "is_supercharged": "0", "use_supercharge": "1", "use_injections": "0",
        "use_injections_when_required": "0", "exclude_secondary": "0", "refuel_every_scoopable": "0",
        "fuel_power": f"{p.fuel_power:g}", "fuel_multiplier": f"{p.fuel_multiplier:g}",
        "optimal_mass": f"{p.optimal_mass:g}",
        "base_mass": f"{p.base_mass + p.reserve_size + p.cargo:g}",
        "tank_size": f"{p.tank_size:g}", "internal_tank_size": f"{p.reserve_size:g}",
        "reserve_size": "0", "max_fuel_per_jump": f"{p.max_fuel_per_jump:g}",
        "range_boost": f"{p.range_boost:g}",
        "supercharge_multiplier": f"{int(fsd.detect_supercharge(txt))}",
        "injection_multiplier": "2", "max_time": str(max_time), "ship_build": fsd.to_slef(txt),
    }
def plot(src, dst, algo, max_time):
    data = urllib.parse.urlencode(body(src, dst, algo, max_time)).encode()
    req = urllib.request.Request("https://spansh.co.uk/api/generic/route", data=data, headers=UA)
    job = json.load(urllib.request.urlopen(req, timeout=30)).get("job")
    if not job: return {"err": "no job"}
    t0 = time.time()
    for _ in range(200):
        time.sleep(1.5)
        poll = json.load(urllib.request.urlopen(f"https://spansh.co.uk/api/results/{job}", timeout=30))
        if poll.get("result"):
            legs = poll["result"].get("jumps", [])
            return {"jumps": max(0, len(legs)-1), "waypoints": len(legs), "wall_s": round(time.time()-t0)}
    return {"err": "timeout"}

ROUTES = [("Sol->SgrA (core)", SOL, SGRA, 127), ("Sol->Beagle (rim)", SOL, BEAGLE, 384)]
print("spansh BEAM, anaconda, max_time=120  (vs our route-scoped Engine A):", flush=True)
for label, src, dst, ours in ROUTES:
    try: r = plot(src, dst, "beam", 120)
    except Exception as e: r = {"err": f"{type(e).__name__}:{str(e)[:120]}"}
    vs = (f"ours {ours} vs spansh {r['jumps']} = {ours-r['jumps']:+d}" if "jumps" in r else "")
    print(f"  {label:20} {r}   {vs}", flush=True)
    time.sleep(10)  # go-easy between calls
