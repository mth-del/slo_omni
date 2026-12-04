"""Send a mixed batch through APISIX and verify SLO classification (default profiles).

On A800: python3 scripts/test_mixed_requests.py --check-redis
The Redis check uses this project's Compose service. Requests always use HTTP.
"""
import argparse
import json
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from statistics import median
from time import perf_counter
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

# Each scenario specifies inputs and the expected classification on admission.
# Media references are identifiers for this classification test.
CASES = [
    ("portrait", "T2I", 1024, 1024, 1, 9, (), "normal", 7200, "image", "standard", "normal"),
    ("poster", "T2I", 1536, 1024, 1, 12, (), "low", 45000, "image", "batch", "relaxed"),
    ("thumbnail", "T2I", 512, 512, 1, 9, (), "normal", 30000, "image", "standard", "relaxed"),
    ("ocean", "T2VA", 640, 640, 25, 12, (), "normal", 29780, "video", "standard", "urgent"),
    ("sky", "T2VA", 640, 640, 49, 12, (), "low", 800000, "video", "batch", "relaxed"),
    ("sunrise", "FL2VA", 640, 640, 25, 12, ("first.png", "last.png"), "normal", 475000,
     "first-last-video", "standard", "relaxed"),
    ("sailboat", "Ref2VA", 640, 640, 25, 12, ("subject.png",), "normal", 510000,
     "reference-video", "standard", "relaxed"),
]

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def request(base, method, path, body=None, headers=None):
    req = Request(base + path, method=method, headers={"Content-Type": "application/json", **(headers or {})},
                  data=None if body is None else json.dumps(body).encode())
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, json.load(response), response.headers
    except HTTPError as exc:
        raise RuntimeError(f"{method} {path}: HTTP {exc.code} {exc.read(500).decode(errors='replace')}") from exc

def submit(base, run, case):
    name, kind, width, height, frames, steps, refs, priority, budget, *_ = case
    payload = {"task_type": kind, "priority": priority, "slo_ms": budget,
               "input_refs": ["s3://classification-test/" + ref for ref in refs],
               "parameters": {"prompt": name, "width": width, "height": height,
                              "num_frames": frames, "steps": steps}}
    start = perf_counter()
    response = request(base, "POST", "/v1/tasks", payload, {"Idempotency-Key": run + "-" + name})
    return (*response, round((perf_counter() - start) * 1000, 2))

# Read the record and its current sorted-set membership in a single Redis snapshot.
REDIS_CHECK = """
for _, id in ipairs(ARGV) do
    local raw = redis.call('GET', 'slo:task:'..id)
    if not raw then return 'missing task '..id end
    local t = cjson.decode(raw)
    local key = 'slo:q:'..t.execution_pool..':'..t.service_class..':'..t.urgency
    if t.state ~= 'queued' or tonumber(redis.call('ZSCORE',key,id)) ~= t.latest_start_ms then
        return 'invalid membership '..id..' '..key
    end
end
return 'OK'
"""

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:9080")
    parser.add_argument("--workers", type=int, default=len(CASES))
    parser.add_argument("--check-redis", action="store_true", help="verify actual sorted-set membership on A800")
    parser.add_argument("--report-dir", type=Path, default=Path(__file__).resolve().parents[1] / "results" / "mixed",
                        help="directory for per-run JSON reports")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    base = args.base_url.rstrip("/")
    run = uuid.uuid4().hex
    started = datetime.now(timezone.utc)
    ids, errors, rows = [], [], []
    cancelled = set()
    redis_verified = None if not args.check_redis else False
    _, health, _ = request(base, "GET", "/healthz")
    require(health.get("component") == "apisix", "expected APISIX health response")
    print("case       type    budget_ms runtime_ms pool              class     urgency  task_id")
    try:
        with ThreadPoolExecutor(max_workers=args.workers) as executor:
            pending = [(case, executor.submit(submit, base, run, case)) for case in CASES]
            for case, future in pending:
                name, kind = case[:2]
                pool, service, urgency = case[-3:]
                row = dict(case=name, task_type=kind, budget_ms=case[8], verified=False)
                rows.append(row)
                try:
                    status, task, headers, elapsed_ms = future.result()
                    row.update(http_status=status, submit_latency_ms=elapsed_ms, task_id=task.get("task_id"),
                               request_id=task.get("request_id"), execution_pool=task.get("execution_pool"),
                               service_class=task.get("service_class"), urgency=task.get("urgency"),
                               estimated_runtime_ms=task.get("estimated_runtime_ms"))
                    task_id = task["task_id"]
                    ids.append(task_id)
                    require(status == 202 and task.get("state") == "queued", "expected new queued task")
                    require(headers.get("X-Request-Id") and headers["X-Request-Id"] == task["request_id"],
                            "gateway request ID mismatch")
                    actual = tuple(task[k] for k in ("task_type", "execution_pool", "service_class", "urgency"))
                    require(actual == (kind, pool, service, urgency), f"unexpected classification {actual}")
                    _, current, _ = request(base, "GET", "/v1/tasks/" + task_id)
                    require(current["task_id"] == task_id and current["state"] == "queued"
                            and current["execution_pool"] == pool and current["service_class"] == service,
                            "query did not return the queued task")
                    row["verified"] = True
                    print(f"{name:10} {kind:7} {task['approved_slo_ms']:9} {task['estimated_runtime_ms']:10} "
                          f"{pool:17} {service:9} {urgency:8} {task_id}")
                except Exception as exc:
                    row["error"] = str(exc)
                    errors.append(f"{name}: {exc}")
        require(len(set(ids)) == len(CASES), "expected seven distinct accepted tasks")
        if args.check_redis:
            result = subprocess.run(["docker", "compose", "exec", "-T", "redis", "redis-cli", "--raw",
                                     "EVAL", REDIS_CHECK, "0", *ids], capture_output=True, text=True,
                                    timeout=10, check=True, cwd=Path(__file__).resolve().parents[1])
            require(result.stdout.strip() == "OK", "Redis: " + result.stdout.strip())
            redis_verified = True
            print(f"Redis membership and score verified for {len(ids)} tasks")
    except Exception as exc:
        errors.append(str(exc))
    finally:
        for task_id in ids:
            try:
                _, task, _ = request(base, "DELETE", "/v1/tasks/" + task_id)
                require(task["state"] == "cancelled", "unexpected cancellation state")
                cancelled.add(task_id)
            except Exception as exc:
                errors.append(f"cleanup {task_id}: {exc}")
    for row in rows:
        row["cancelled"] = row.get("task_id") in cancelled
    verified = [row for row in rows if row["verified"]]
    times = [row["submit_latency_ms"] for row in rows if row.get("http_status") == 202]
    summary = {
        "submitted": len(rows), "accepted_202": len(times), "verified": len(verified),
        "cancelled": len(cancelled), "redis_verified": redis_verified,
        "verified_by_type": dict(Counter(row["task_type"] for row in verified)),
        "verified_by_urgency": dict(Counter(row["urgency"] for row in verified)),
        "verified_by_service_class": dict(Counter(row["service_class"] for row in verified)),
        "accepted_submit_latency_ms": {
            "min": min(times), "median": median(times), "max": max(times)
        } if times else None,
    }
    report = dict(run_id=run, started_utc=started.isoformat(), base_url=base, workers=args.workers,
                  passed=not errors, summary=summary, tasks=rows, errors=errors)
    args.report_dir.mkdir(parents=True, exist_ok=True)
    path = args.report_dir / (started.strftime("%Y%m%dT%H%M%SZ-") + run[:8] + ".json")
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary))
    print("Report:", path)
    if errors:
        sys.exit("\n".join(errors))
    print(f"PASS {len(verified)} tasks")


if __name__ == "__main__":
    main()
