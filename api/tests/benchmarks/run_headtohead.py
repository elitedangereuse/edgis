#!/usr/bin/env python3
"""Fresh FAIR fuel-aware head-to-head: our /route vs spansh /spansh/galaxy-route,
SAME ship loadout AND same range (the ship's actual jump_range, fetched once and
passed to BOTH sides -- the fairness fix). Records jumps + time, persisted. Single
direction, spaced, go easy on spansh."""
import json, time, urllib.request, urllib.error, pathlib, os
BASE=os.environ.get("BASE","https://edgis.elitedangereuse.fr"); KEY=os.environ["KEY"]
ALGO=os.environ.get("ALGO","optimistic"); LABEL=os.environ.get("LABEL","corridor"); COOKIE=os.environ.get("COOKIE","")
loadout=open("loadouts/caspian.json").read()
def post(path, body, tmo=175):
    hdr={"Content-Type":"application/json","x-route-key":KEY}
    if COOKIE: hdr["Cookie"]=COOKIE
    req=urllib.request.Request(BASE+path, data=json.dumps(body).encode(), headers=hdr); t=time.time()
    try:
        d=json.load(urllib.request.urlopen(req, timeout=tmo)); return d.get("total_jumps"), round(time.time()-t,1), None
    except urllib.error.HTTPError as e:
        try: det=json.loads(e.read()).get("detail")
        except: det=None
        return None, round(time.time()-t,1), (det.get("error") if isinstance(det,dict) else (det or f"http{e.code}"))
    except Exception as e: return None, round(time.time()-t,1), type(e).__name__
# fetch the SHIP's real range once; use it for BOTH sides
sr=None
try:
    req=urllib.request.Request(BASE+"/route/ship", data=json.dumps({"loadout":loadout}).encode(),
        headers={"Content-Type":"application/json","x-route-key":KEY})
    sr=json.load(urllib.request.urlopen(req,timeout=60)).get("jump_range")
except Exception as e: print("ship range fetch failed:",e)
print(f"ship=caspian range={sr}  engine={LABEL}  algo={ALGO}  base={BASE}")
# caspian-appropriate hard/long routes only (dropped the low-range r20 cases: wrong ship)
ROUTES=[("Colonia","Sagittarius A*"),("Cubeo","Sagittarius A*"),("Beagle Point","Colonia"),
 ("Pru Aeb DA-H b11-0","Synuefae AA-A h31"),("Sol","Colonia"),("Bishan","Praae Aick AS-B d13-0"),
 ("Celaeno","Sagittarius A*"),("Celaeno","Colonia")]
out=[]; print(f"{'route':42} | {LABEL:>8} {'t':>6} | {'spansh':>6} {'t':>6} | margin")
for frm,to in ROUTES:
    body={"from":frm,"to":to,"loadout":loadout}
    if sr: body["range"]=sr
    oj,ot,oe=post("/route",body)
    sj,st,se=post("/spansh/galaxy-route",{"from":frm,"to":to,"loadout":loadout,"algorithm":ALGO,**({"range":sr} if sr else {})})
    margin=(sj-oj) if (oj and sj) else None
    out.append(dict(frm=frm,to=to,ship_range=sr,label=LABEL,ours=oj,ours_t=ot,ours_err=oe,spansh=sj,spansh_t=st,spansh_err=se,margin=margin))
    m=f"{margin:+d}" if margin is not None else f"ours={oe or oj} sp={se or sj}"
    print(f"{frm[:20]+'->'+to[:18]:42} | {str(oj):>8} {ot:>6} | {str(sj):>6} {st:>6} | {m}")
    time.sleep(4)
ts=os.environ.get("TS","run"); p=pathlib.Path(f"results/headtohead_{LABEL}_{ts}.json"); p.write_text(json.dumps(out,indent=1))
w=sum(1 for r in out if r['margin'] and r['margin']>0); l=sum(1 for r in out if r['margin'] and r['margin']<0)
print(f"\nsaved {p} | wins={w} losses={l} tie/err={len(out)-w-l}")
