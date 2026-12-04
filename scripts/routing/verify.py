import json
import sys
import time
from urllib.request import Request, urlopen

base = sys.argv[1]
def call(path, payload=None):
    req = Request(base + path, headers={"Content-Type":"application/json"},
                  data=json.dumps(payload).encode() if payload else None)
    with urlopen(req,timeout=5) as r:
        return json.load(r)
ids = {}
for kind in ("T2I", "T2VA", "FL2VA", "Ref2VA"):
    t = call("/v1/tasks", {"task_type":kind,"slo_ms":300000,"parameters":{"prompt":"probe-"+kind}})
    ids[t["task_id"]] = kind
end = time.monotonic()+45
while ids and time.monotonic()<end:
    for tid, kind in list(ids.items()):
        t = call("/v1/tasks/"+tid)
        if t["state"] in ("running","queued"):
            continue
        assert t["state"]=="completed", (tid, t)
        result=t["routing_result"]
        assert result["executor"] in ("cpu-probe-18311","cpu-probe-18312")
        assert result["outputs"] == [{"type":"routing_probe","request_id":t["request_id"],
                                      "task_type":kind,"prompt":"probe-"+kind}], (result, t["request_id"])
        print(kind, tid, t["execution_pool"], result["executor"], t["state"], flush=True)
        del ids[tid]
    time.sleep(0.2)
assert not ids, ids
