#!/usr/bin/env python3
"""Phase 2: the ORACLE (staging, contraction cookie) on the same routes, 3-way vs the
saved corridor+spansh Phase-1 numbers. Does NOT re-call spansh (reuses Phase 1). Oracle
builds the hfield per-route (no staging cache), so dense routes may be slow/time out."""
import json,time,urllib.request,urllib.error,pathlib,os
BASE=os.environ.get("BASE","https://edgis-staging.elitedangereuse.fr"); KEY=os.environ["KEY"]
loadout=open("loadouts/caspian.json").read(); SR=77.13
base=json.load(open("results/headtohead_corridor_20261207_2309.json"))
spn={(r["frm"],r["to"]):(r["spansh"],r["ours"]) for r in base}  # (spansh, corridor)
def post(frm,to,tmo=175):
    body={"from":frm,"to":to,"loadout":loadout,"range":SR}
    req=urllib.request.Request(BASE+"/route",data=json.dumps(body).encode(),
        headers={"Content-Type":"application/json","x-route-key":KEY,"Cookie":"contraction=true"}); t=time.time()
    try:
        d=json.load(urllib.request.urlopen(req,timeout=tmo)); return d.get("total_jumps"),round(time.time()-t,1),d.get("engine"),None
    except urllib.error.HTTPError as e:
        try: det=json.loads(e.read()).get("detail")
        except: det=None
        return None,round(time.time()-t,1),None,(det.get("error") if isinstance(det,dict) else (det or f"http{e.code}"))
    except Exception as e: return None,round(time.time()-t,1),None,type(e).__name__
out=[]; print(f"{'route':40} | {'oracle':>7} {'t':>6} {'eng':>8} | corridor | spansh | oracle-vs-spansh")
for (frm,to),(sj,cj) in spn.items():
    oj,ot,eng,oe=post(frm,to)
    out.append(dict(frm=frm,to=to,oracle=oj,oracle_t=ot,engine=eng,oracle_err=oe,corridor=cj,spansh=sj))
    m=f"{(sj-oj):+d}" if (oj and sj) else (oe or "-")
    print(f"{frm[:18]+'->'+to[:18]:40} | {str(oj):>7} {ot:>6} {str(eng):>8} | {str(cj):>8} | {str(sj):>6} | {m}")
    time.sleep(2)
p=pathlib.Path("results/oracle_"+os.environ.get("TS","run")+".json"); p.write_text(json.dumps(out,indent=1))
print("\nsaved",p)
