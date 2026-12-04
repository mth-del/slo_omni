"""Run inside the scheduler image against an EMPTY disposable Redis instance."""
import json
import os
import time
import uuid
from pathlib import Path
import redis
r=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True)
assert r.dbsize()==0
lua=r.register_script(Path("/app/queue.lua").read_text())
def op(*args):
    code,body=lua(args=args)
    return code,json.loads(body)
def submit(pool, slack, tier):
    now=int(time.time()*1000)
    task=dict(task_id=uuid.uuid4().hex,execution_pool=pool,resource_group="g",service_class=tier,
              estimated_runtime_ms=2000,safety_margin_ms=100,latest_start_ms=now+slack,deadline_ms=now+slack+2100,
              ingress_time_ms=now)
    return op("submit",task["task_id"],json.dumps(task),128,1)
def claim():
    return op("claim","g",uuid.uuid4().hex,1000,1,json.dumps(["video","first-last-video"]))
code,a=submit("video",1200,"standard")
assert code==202
code,reject=submit("first-last-video",700,"interactive")
assert code==429 and reject["error"]=="queue_deadline_infeasible"
code,b=submit("first-last-video",15000,"batch")
assert code==202 and b["predicted_queue_ms"]>=2000
code,a=claim()
assert code==200 and claim()[0]==409
assert op("complete",a["task_id"],"wrong","completed")[0]==409 and claim()[0]==409
assert op("renew",a["task_id"],a["lease_token"],1000)[0]==200
time.sleep(1.35)
op("tick","")
assert op("get",a["task_id"])[1]["state"]=="expired"
code,b=claim()
assert code==200 and b["execution_pool"]=="first-last-video"
assert op("complete",b["task_id"],b["lease_token"],"failed")[0]==200
assert r.zcard("slo:group:running:g")==0
code,c=submit("video",8000,"batch")
assert code==202 and op("cancel",c["task_id"])[1]["state"]=="cancelled"
assert r.hlen("slo:group:waiting:g")==0
print("PASS protected earlier commitment, cross-pool contention, renewal, expiry, fencing, failed completion, cancellation")
