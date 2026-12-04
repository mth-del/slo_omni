"""Development transport stub. Never accepts or executes generation jobs."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            return self.reply(200, {"status": "ok", "mode": "development-stub"})
        self.unavailable()

    def do_DELETE(self):
        self.unavailable()

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        if size > 1048576:
            return self.reply(413, {"error": "body_too_large"})
        try:
            body = json.loads(self.rfile.read(size))
        except (ValueError, UnicodeDecodeError):
            return self.reply(400, {"error": "invalid_json"})
        if not isinstance(body, dict):
            return self.reply(400, {"error": "expected_object"})
        self.unavailable(body)

    def unavailable(self, body=None):
        self.reply(501, {
            "error": "scheduler_not_implemented",
            "accepted": False,
            "request_id": self.headers.get("X-Request-Id"),
            "idempotency_key": self.headers.get("Idempotency-Key"),
            "method": self.command,
            "path": self.path,
            "received": body,
        })

if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
