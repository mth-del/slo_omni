"""Measure a simultaneous burst through APISIX, including all admission failures."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import statistics
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base, report, backend = sys.argv[1:]
cases = ["T2I"]*12 + (["T2VA"]*5 if backend else ["T2VA","FL2VA","Ref2VA"]*2)
barrier=threading.Barrier(len(cases))
def request(path, data=None):
    req=Request(base+path, data=json.dumps(data).encode() if data else None,
                headers={"Content-Type":"application/json"})
    try:
        res=urlopen(req,timeout=10)
    except HTTPError as err:
        res=err
    with res:
        return res.status,json.load(res)

def submit(case):
    index,kind=case
    image=kind=="T2I"
    size=1024 if image else 640
    budget=15000 if image else (145000 if backend else 600000)
    body={"task_type":kind,"slo_ms":budget,"parameters":{"seed":77000+index,"prompt":"A red sailboat on a clear blue lake",
          "width":size,"height":size,"num_frames":1 if image else 25,"steps":9 if image else 12}}
    barrier.wait(10)
    status,data=request("/v1/tasks",body)
    return {"case_index":index,"input":body,"kind":kind,"group":"image-gpus" if image else "video-gpus","http":status,"record":data}
with ThreadPoolExecutor(len(cases)) as ex:
    rows=list(ex.map(submit,enumerate(cases)))
end=time.monotonic()+200
pending=[r for r in rows if r["http"]==202]
while pending and time.monotonic()<end:
    for r in pending[:]:
        status,t=request("/v1/tasks/"+r["record"]["task_id"])
        if status!=200:
            raise RuntimeError(t)
        r["record"]=t
        if t["state"] not in ("queued","running"):
            pending.remove(r)
    time.sleep(.1)

def summarize(sample):
    accepted=[r["record"] for r in sample if r["http"]==202]
    done=[t for t in accepted if t.get("state")=="completed"]
    ontime=sum(t["finished_at_ms"]<=t["deadline_ms"] for t in done)
    waits=sorted(t["queue_wait_ms"] for t in accepted if "queue_wait_ms" in t)
    return dict(submitted=len(sample),accepted=len(accepted),completed=len(done),on_time=ontime,
                all_rate=ontime/len(sample),accepted_rate=ontime/len(accepted) if accepted else None,
                rejection_reasons=dict(Counter(r["record"].get("error") for r in sample if r["http"]!=202)),
                waits=len(waits),queue_p50_ms=statistics.median(waits) if waits else None,
                queue_p95_ms=waits[math.ceil(len(waits)*.95)-1] if waits else None,max_queue_ms=max(waits,default=None))

summaries={"all":summarize(rows)}
for group in ("image-gpus","video-gpus"):
    selected=[r for r in rows if r["group"]==group]
    stats=summarize(selected)
    events=[]
    for r in selected:
        t=r["record"]
        if t.get("state")=="completed":
            events.extend([(t["started_at_ms"],1),(t["finished_at_ms"],-1)])
    active=peak=0
    for _,delta in sorted(events):
        active+=delta
        peak=max(peak,active)
    stats["peak_leases"]=peak
    summaries[group]=stats
result={"backend":"A800 Z-Image / Wan TI2V video-only" if backend else "delayed CPU probes",
        "dispatchers":2,"summary":summaries,"tasks":rows}
Path(report).write_text(json.dumps(result,indent=2)+"\n")
print(json.dumps(summaries,indent=2),flush=True)
assert not pending and all(r["http"]==202 or (r["http"]==429 and r["record"]["error"]=="queue_deadline_infeasible") for r in rows)
assert all(r["record"].get("state") in {"completed", "expired", "failed"} for r in rows if r["http"]==202)
for group,slots in (("image-gpus",2),("video-gpus",1)):
    assert summaries[group]["peak_leases"]==slots,(group,summaries[group])
if backend:
    for r in rows:
        if r["record"].get("state")=="completed":
            output=r["record"]["routing_result"]["outputs"][0]
            assert Path(output["path"]).stat().st_size==output["bytes"]>0
