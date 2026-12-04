"""Run against the local APISIX gateway."""
import json
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = sys.argv[1] if len(sys.argv)>1 else "http://127.0.0.1:9080"
def call(method, path, data=None, idem=None):
    headers = {"Content-Type":"application/json","X-SLO-Ingress-Ms":"1"}
    if idem:
        headers["Idempotency-Key"] = idem
    req = Request(base+path, data=json.dumps(data).encode() if data is not None else None, headers=headers, method=method)
    try:
        res = urlopen(req, timeout=5)
    except HTTPError as exc:
        res = exc
    with res:
        return res.status, json.load(res), res.headers

assert call("GET","/healthz")[0]==200
for kind, budget, band in [("T2I",60000,"relaxed"),("T2VA",29780,"urgent"),("FL2VA",120000,"normal"),("Ref2VA",300000,"relaxed")]:
    payload = {"task_type":kind,"slo_ms":budget}
    idem = uuid.uuid4().hex
    with ThreadPoolExecutor(4) as executor:
        replies = list(executor.map(lambda _:call("POST","/v1/tasks",payload,idem),range(4)))
    assert sorted(s for s,_,_ in replies)==[200,200,200,202], replies
    ids={r["task_id"] for _,r,_ in replies}
    assert len(ids)==1
    path="/v1/tasks/"+ids.pop()
    try:
        _,t,_=call("GET",path)
        assert t["urgency"]==band and t["state"]=="queued",t
        assert all(h["X-Request-Id"] for _,_,h in replies)
        assert call("POST","/v1/tasks",dict(payload,slo_ms=budget+1),idem)[0]==409
    finally:
        assert call("DELETE",path)[1]["state"]=="cancelled"
    assert call("GET",path)[1]["state"]=="cancelled"
assert call("POST","/v1/tasks",{"task_type":"T2I","slo_ms":1})[0]==422
assert call("POST","/v1/tasks",{"task_type":"unknown"})[0]==422
assert call("POST","/internal/claim",{})[0]==404
print("PASS gateway: four types, budgets/bands, concurrent idempotency, conflict, query/cancel, validation, internal route isolation")
