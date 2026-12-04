"""Disposable CPU executor for the isolated llm-d transport test."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n")

    def do_POST(self):
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            chunks = bytearray()
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip(), 16)
                if not size:
                    break
                chunks.extend(self.rfile.read(size))
                self.rfile.read(2)
            body = json.loads(chunks)
        else:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        port = self.server.server_port
        if self.path != "/v1/slo/execute" or self.headers.get("Idempotency-Key") != body["task_id"]:
            self.send_error(400)
            return
        response = {"task_id":body["task_id"], "executor":f"cpu-probe-{port}",
                    "outputs":[{"type":"routing_probe","request_id":self.headers.get("X-Request-Id"),
                                "task_type":body["task_type"],"prompt":body["parameters"]["prompt"]}]}
        if os.getenv("GPU_BENCH_DIR"):
            from gpu_probe import generate
            response = generate(body)
        else:
            import time
            time.sleep(float(os.getenv("PROBE_DELAY", "0")))
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(json.dumps(response).encode())

ThreadingHTTPServer(("127.0.0.1",int(os.environ["PORT"])), Handler).serve_forever()
