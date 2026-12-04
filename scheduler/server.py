"""Task API. Only /v1/tasks routes are published by APISIX."""
import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import redis
from policy import PROFILES, WEIGHTS, Problem, integer, normalize

db = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"),
                          socket_timeout=3, socket_connect_timeout=2, decode_responses=True)
queue = db.register_script(Path(__file__).with_name("queue.lua").read_text())
pool_limit = int(os.getenv("POOL_LIMIT", "128"))
max_class = os.getenv("SERVICE_CLASS_CAP", "standard")
if max_class not in WEIGHTS or pool_limit <= 0:
    raise ValueError("Invalid policy configuration")
pools = {v["pool"] for v in PROFILES.values()}

groups = json.loads(Path(__file__).with_name("resource_groups.json").read_text())
by_pool = {pool: group for group, spec in groups.items() for pool in spec["pools"]}
if (set(by_pool) != pools or sum(len(g["pools"]) for g in groups.values()) != len(pools)
        or any(type(g["slots"]) is not int or not 1 <= g["slots"] <= 64 for g in groups.values())):
    raise ValueError("Invalid resource group layout")

def operate(*args, worker=False):
    code, encoded = queue(args=args)
    data = json.loads(encoded)
    if isinstance(data, dict):
        for name in ("idem", "fingerprint"):
            data.pop(name, None)
        payload = data.pop("payload_json", None)
        if worker and payload:
            data["payload"] = json.loads(payload)
        outcome = data.pop("routing_result_json", None)
        if outcome:
            data["routing_result"] = json.loads(outcome)
        if not worker:
            data.pop("lease_token", None)
    return code, data

def tick():
    while True:
        try:
            queue(args=["tick", ""])
        except redis.RedisError:
            logging.exception("Queue maintenance failed")
        time.sleep(0.25)

class Handler(BaseHTTPRequestHandler):
    def body(self):
        length = self.headers.get("Content-Length", "")
        if not length.isdecimal():
            raise Problem(411, "content_length_required")
        if len(length)>8 or int(length)>1048576:
            raise Problem(413, "body_too_large")
        try:
            data = json.loads(self.rfile.read(int(length)))
        except (UnicodeError, ValueError, RecursionError):
            raise Problem(400, "invalid_json")
        if not isinstance(data, dict):
            raise Problem(422, "expected_object")
        return data

    def submit(self):
        now = time.time_ns() // 1000000
        header = self.headers.get("X-SLO-Ingress-Ms")
        ingress = int(header) if header and header.isdecimal() and len(header)<=14 else now
        body = self.body()
        task = normalize(body, max_class, min(ingress, now))
        task["resource_group"] = by_pool[task["execution_pool"]]
        raw = json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False)
        task.update(task_id=uuid.uuid4().hex, request_id=self.headers.get("X-Request-Id") or uuid.uuid4().hex,
                    payload_json=raw)
        idem = self.headers.get("Idempotency-Key")
        if idem is not None:
            if not 1 <= len(idem) <= 256:
                raise Problem(422, "invalid_idempotency_key")
            # Gateway currently has a single trusted local tenant.
            task["idem"] = "slo:idem:local:" + hashlib.sha256(idem.encode()).hexdigest()
            task["fingerprint"] = hashlib.sha256(raw.encode()).hexdigest()
        return operate("submit", task["task_id"], json.dumps(task), pool_limit, groups[task["resource_group"]]["slots"])

    def route(self):
        path = urlsplit(self.path).path
        if path == "/healthz" and self.command == "GET":
            db.ping()
            return 200, {"status":"ok"}
        if path == "/v1/tasks" and self.command == "POST":
            return self.submit()
        public = re.fullmatch(r"/v1/tasks/([0-9a-f]{32})", path)
        if public and self.command in {"GET", "DELETE"}:
            return operate("get" if self.command=="GET" else "cancel", public[1])
        if self.command=="POST" and path.startswith("/internal/"):
            data = self.body()
            if path == "/internal/claim":
                pool = data.get("execution_pool")
                if pool is not None and (not isinstance(pool, str) or pool not in by_pool):
                    raise Problem(422, "invalid_pool")
                group = by_pool[pool] if pool else data.get("resource_group")
                if not isinstance(group, str) or group not in groups:
                    raise Problem(422, "invalid_resource_group")
                eligible = [pool] if pool else data.get("eligible_pools", groups[group]["pools"])
                if not isinstance(eligible, list) or any(p not in groups[group]["pools"] for p in eligible):
                    raise Problem(422, "invalid_eligible_pools")
                lease = integer(data.get("lease_ms",30000),"lease_ms",1000,600000)
                return operate("claim",group,uuid.uuid4().hex,lease,groups[group]["slots"],
                               json.dumps(eligible),worker=True)
            action = re.fullmatch(r"/internal/tasks/([0-9a-f]{32})/(complete|renew)",path)
            if action:
                token = data.get("lease_token")
                if not isinstance(token,str):
                    raise Problem(422,"missing_lease_token")
                value = data.get("state","completed")
                if action[2]=="renew":
                    value = integer(data.get("lease_ms",30000),"lease_ms",1000,600000)
                elif value not in ("completed","failed"):
                    raise Problem(422,"invalid_terminal_state")
                result = data.get("routing_result")
                encoded = ""
                if result is not None and action[2] == "complete":
                    encoded = json.dumps(result, allow_nan=False)
                    if not isinstance(result, dict) or len(encoded) > 32768:
                        raise Problem(422, "invalid_routing_result")
                return operate(action[2], action[1], token, value, encoded, worker=True)
        raise Problem(404,"route_not_found")

    def respond(self):
        try:
            status, data = self.route()
        except Problem as exc:
            status, data = exc.status, {"error":exc.reason}
        except redis.RedisError:
            logging.exception("Redis unavailable")
            status, data = 503, {"error":"queue_unavailable"}
        except (ValueError, RecursionError):
            status, data = 400, {"error":"invalid_request"}
        blob = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(blob)))
        self.end_headers()
        self.wfile.write(blob)

    do_POST = do_GET = do_DELETE = respond

if __name__=="__main__":
    queue(args=["migrate", "", json.dumps(by_pool)])
    threading.Thread(target=tick, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0",8080),Handler).serve_forever()

