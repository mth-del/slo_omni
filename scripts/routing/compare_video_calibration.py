"""Check that two GPU admission benchmarks used the same inputs and summarize the paired runs."""
import argparse
from collections import Counter
import math
from statistics import median
import hashlib
import json
from pathlib import Path


def compare(root):
    def read(name):
        return json.loads((root / name).read_text())
    old, new, sample = read("before.json"), read("after.json"), read("calibration.json")
    requests = [row["input"] for row in old["tasks"]]
    assert requests == [row["input"] for row in new["tasks"]]
    assert len(requests) == 17 and old["dispatchers"] == new["dispatchers"] == 2
    assert old["backend"] == new["backend"]
    for run, expected in ((old, 60000), (new, sample["calibrated_ms"])):
        observed = {row["record"]["estimated_runtime_ms"] for row in run["tasks"]
                    if row["http"] == 202 and row["kind"] == "T2VA"}
        assert observed == {expected}, (observed, expected)
        assert run["summary"]["image-gpus"]["peak_leases"] <= 2
        assert run["summary"]["video-gpus"]["peak_leases"] == 1
        for task in run["tasks"]:
            if task["record"].get("state") == "completed":
                out = task["record"]["routing_result"]["outputs"][0]
                assert Path(out["path"]).stat().st_size == out["bytes"] > 0
    result = dict(batch_input_sha256=hashlib.sha256(json.dumps(requests,sort_keys=True).encode()).hexdigest(),
                  workload=old["backend"], dispatchers=2,
                  calibration={k:v for k,v in sample.items() if k!="samples"},
                  groups={})
    for group in ("all", "video-gpus", "image-gpus"):
        def metrics(run):
            s = run["summary"][group].copy()
            rows = [r for r in run["tasks"] if group == "all" or r["group"] == group]
            admitted = [r["record"] for r in rows if r["http"] == 202]
            s["terminal_states"] = dict(Counter(t["state"] for t in admitted))
            # Include pre-start expiry as time spent in the queue until removal.
            waits = sorted(t["queue_wait_ms"] if "queue_wait_ms" in t else
                           t["finished_at_ms"] - t["enqueued_at_ms"] for t in admitted)
            s["queue_exit_p50_ms"] = median(waits) if waits else None
            s["queue_exit_p95_ms"] = waits[math.ceil(.95 * len(waits))-1] if waits else None
            s["admission_rate"] = s["accepted"] / s["submitted"]
            return s
        a,b=metrics(old),metrics(new)
        result["groups"][group]=dict(before=a,after=b,
            acceptance_delta_pp=100*(b["admission_rate"]-a["admission_rate"]),
            submitted_on_time_delta_pp=100*(b["all_rate"]-a["all_rate"]),
            admitted_on_time_delta_pp=100*(b["accepted_rate"]-a["accepted_rate"]),
            queue_p50_delta_ms=b["queue_p50_ms"]-a["queue_p50_ms"],
            queue_p95_delta_ms=b["queue_p95_ms"]-a["queue_p95_ms"])
    (root/"comparison.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    compare(parser.parse_args().root)
