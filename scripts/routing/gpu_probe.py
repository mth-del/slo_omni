"""Test-only bridge to the prewarmed A800 resident_worker.py benchmark processes."""
import fcntl
import json
import os
from pathlib import Path
import time

def generate(body):
    root = Path(os.environ["GPU_BENCH_DIR"])
    tid = body["task_id"]
    if len(tid) != 32 or any(c not in "0123456789abcdef" for c in tid):
        raise ValueError("invalid test task ID")
    kind = body["task_type"]
    replicas = {"T2I": ["I0","I1"], "T2VA":["V0"]}[kind]
    params = body["parameters"]
    until = time.monotonic() + 180
    while time.monotonic() < until:
        for replica in replicas:
            folder = root / replica
            with (folder / "bridge.lock").open("a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                target = root / "media" / tid
                job = dict(id=tid, prompt=params["prompt"], size=params["width"],
                           frames=params["num_frames"], steps=params["steps"], seed=params.get("seed",int(tid[:8],16)%2147483647),
                           interruptible=False, out=str(target), checkpoint=str(target/"checkpoint"))
                tmp = folder/"pending.tmp"
                tmp.write_text(json.dumps(job))
                tmp.replace(folder/"job.json")
                while time.monotonic() < until:
                    reply = folder/"reply.json"
                    if reply.exists():
                        data = json.loads(reply.read_text())
                        if data.get("id")==tid:
                            if data.get("status")!="done":
                                raise RuntimeError(str(data.get("error","no media"))[:512])
                            media=Path(data["media"])
                            if not media.is_file() or not media.stat().st_size:
                                raise RuntimeError("missing media")
                            return {"task_id":tid,"executor":replica,"outputs":[{"path":str(media),
                                    "bytes":media.stat().st_size,"start":data["start"],"end":data["end"]}]}
                    time.sleep(.04)
        time.sleep(.02)
    raise TimeoutError("GPU benchmark worker timeout")
