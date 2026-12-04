"""Drain explicitly enabled SLO pools through the configured llm-d listeners."""
import json
import logging
import os
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

SCHEDULER = os.getenv("SCHEDULER_URL", "http://scheduler:8080")
CONFIG = Path(os.getenv("ROUTES_FILE", "/config/routes.json"))
LEASE_MS = 60000

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None

def post(url, body, headers=None, timeout=5):
    req = Request(url, data=json.dumps(body, allow_nan=False).encode(),
                  headers={"Content-Type": "application/json", **(headers or {})})
    with build_opener(NoRedirect()).open(req, timeout=timeout) as res:
        raw = res.read(131073)
        if len(raw) > 131072:
            raise ValueError("expected a small JSON response containing result references")
        return json.loads(raw)

def claim(group, eligible):
    try:
        return post(SCHEDULER + "/internal/claim", {"resource_group": group, "eligible_pools": eligible, "lease_ms": LEASE_MS})
    except HTTPError as exc:
        if exc.code in (404, 409):
            return None
        raise

def execute(task, url):
    task_id = task["task_id"]
    endpoint = SCHEDULER + "/internal/tasks/" + task_id
    token = {"lease_token": task["lease_token"]}
    stop = threading.Event()
    def heartbeat():
        while not stop.wait(15):
            try:
                post(endpoint + "/renew", {**token, "lease_ms": LEASE_MS})
            except Exception:
                logging.exception("lease renewal failed task=%s", task_id)
                return
    thread = threading.Thread(target=heartbeat, daemon=True)
    thread.start()
    try:
        body = {**task["payload"], "task_id": task_id, "attempt": task["attempt"],
                "model": task["model"], "execution_pool": task["execution_pool"],
                "deadline_ms": task["deadline_ms"]}
        try:
            remaining = (task["deadline_ms"] - time.time_ns() // 1000000) / 1000
            if remaining <= 0:
                raise TimeoutError("deadline passed before dispatch")
            result = post(url, body, {"X-Request-Id": task["request_id"], "Idempotency-Key": task_id},
                          timeout=remaining)
            if result.get("task_id") != task_id or not isinstance(result.get("outputs"), list) or not result["outputs"]:
                raise ValueError("executor returned no matching final result")
            outcome = {"executor": result.get("executor"), "outputs": result["outputs"]}
            if len(json.dumps(outcome)) > 32768:
                raise ValueError("result references exceed 32 KiB")
            status = "completed"
        except Exception as exc:
            status = "failed"
            outcome = {"error": str(exc)[:512]}
        post(endpoint + "/complete", {**token, "state": status, "routing_result": outcome})
        logging.info("llm-d dispatch task=%s pool=%s state=%s", task_id, task["execution_pool"], status)
    finally:
        stop.set()
        thread.join()

def advertised(pool):
    # JSON is also valid YAML for llm-d file discovery.
    path = Path(os.getenv("ENDPOINTS_FILE", "/config/epp/endpoints.yaml"))
    endpoints = json.loads(path.read_text())["endpoints"]
    return bool(endpoints) and all(
        ep.get("labels", {}).get("slo-pool-" + pool) == "true" for ep in endpoints
    )

def serve(group, routes):
    while True:
        try:
            eligible = [pool for pool in routes if advertised(pool)]
            if not eligible:
                time.sleep(1)
                continue
            task = claim(group, eligible)
            if task:
                execute(task, routes[task["execution_pool"]])
                continue
        except Exception:
            logging.exception("dispatch loop group=%s", group)
            time.sleep(2)
        time.sleep(0.1)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    routes = json.loads(CONFIG.read_text())
    for pool, url in routes.items():
        if urlsplit(url).scheme not in ("http", "https") or not urlsplit(url).hostname:
            raise ValueError("invalid router URL for " + pool)
    groups = json.loads(Path(__file__).with_name("resource_groups.json").read_text())
    for group, spec in groups.items():
        compatible = {pool: routes[pool] for pool in spec["pools"] if pool in routes}
        if compatible:
            for _ in range(spec["slots"]):
                threading.Thread(target=serve, args=(group, compatible), daemon=True).start()
    logging.info("configured llm-d pools: %s", sorted(routes))
    threading.Event().wait()
