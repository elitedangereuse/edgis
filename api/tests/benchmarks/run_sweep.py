#!/usr/bin/env python3
"""Widened sparse-drift sweep: 3-way corridor(prod) / Oracle(staging+cookie) / fresh
Spansh-optimistic, caspian range, cache-busted via scoop_max_ls nonce. Persist + print."""
import json,time,urllib.request,urllib.error,pathlib,os
PROD="https://edgis.elitedangereuse.fr"; STG="https://edgis-staging.elitedangereuse.fr"
KEY=os.environ["KEY"]; lo=open("loadouts/caspian.json").read(); SR=77.13
ROUTES=[("Pru Aeb DA-H b11-0","Synuefae AA-A h31"),("Bishan","Praae Aick AS-B d13-0"),
 ("Beagle Point","Colonia"),("Pru Aeb AA-A b14-1","Synuedaae AA-D a67-0"),
 ("Dhathaarib","Synairaae FG-Y f0"),("Col 107 Sector AA-B a75-0","Poe"),
 ("Sol","Beagle Point"),("SU Cassiopeiae","Synuefae CC-A b6-0"),
 ("Synuefae AA-A h31","Pru Aeb DA-H b11-0"),("Praae Aick AS-B d13-0","Bishan")]
def post(base,path,body,cookie=None,tmo=175):
    h={"Content-Type":"application/json","x-route-key":KEY}
    if cookie: h["Cookie"]=cookie
    req=urllib.request.Request(base+path,data=json.dumps(body).encode(),headers=h); t=time.time()
    try:
        d=json.load(urllib.request.urlopen(req,timeout=tmo)); return d.get("total_jumps"),round(time.time()-t,1),d.get("engine"),None
    except urllib.error.HTTPError as e:
        try: det=json.loads(e.read()).get("detail")
        except: det=None
        return None,round(time.time()-t,1),None,(det.get("error") if isinstance(det,dict) else (str(det) or f"http{e.code}"))
    except Exception as e: return None,round(time.time()-t,1),None,type(e).__name__
out=[]
print(f"{'route':40} | {'corr':>5} | {'oracle':>6} {'eng':>8} | {'spansh':>6} | O-vs-S")
for i,(frm,to) in enumerate(ROUTES):
    n=1000+i*5
    cj,ct,_,ce=post(PROD,"/route",{"from":frm,"to":to,"loadout":lo,"range":SR,"scoop_max_ls":n})
    oj,ot,oeng,oe=post(STG,"/route",{"from":frm,"to":to,"loadout":lo,"range":SR,"scoop_max_ls":n},cookie="contraction=true")
    sj,st,_,se=post(PROD,"/spansh/galaxy-route",{"from":frm,"to":to,"loadout":lo,"range":SR,"algorithm":"optimistic"})
    ovs=(sj-oj) if (oj and sj) else None
    out.append(dict(frm=frm,to=to,corridor=cj,oracle=oj,oracle_eng=oeng,oracle_t=ot,spansh=sj,o_vs_s=ovs,oracle_err=oe,spansh_err=se))
    tag=f"{ovs:+d}" if ovs is not None else (oe or "-")
    print(f"{frm[:18]+'->'+to[:18]:40} | {str(cj):>5} | {str(oj):>6} {str(oeng):>8} | {str(sj):>6} | {tag}")
    time.sleep(3)
ts=os.environ.get("TS","run"); p=pathlib.Path(f"results/sweep_{ts}.json"); p.write_text(json.dumps(out,indent=1))
eng=[r for r in out if r['oracle_eng']=='fullgraph-exp']
ow=sum(1 for r in eng if r['o_vs_s'] and r['o_vs_s']>0); ol=sum(1 for r in eng if r['o_vs_s'] and r['o_vs_s']<0)
print(f"\nsaved {p} | oracle ENGAGED on {len(eng)}/{len(out)} | of those: beat spansh-opt {ow}, lost {ol}")
