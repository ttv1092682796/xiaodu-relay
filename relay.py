import os, json, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

queues = {}
last_seen = {}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        code = (q.get("code") or [""])[0]
        if u.path == "/poll":
            last_seen[code] = time.time()
            cmds = queues.pop(code, [])
            self._json({"cmds": cmds})
        elif u.path == "/status":
            seen = last_seen.get(code, 0)
            self._json({"online": time.time() - seen < 15, "last_seen": seen})
        else:
            self._json({"ok": True, "service": "xiaodu-relay"})
    def do_POST(self):
        u = urlparse(self.path)
        length = int(self.headers.get("Content-Length") or 0)
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            data = {}
        if u.path == "/send":
            code = data.get("code", ""); cmd = data.get("cmd", "")
            if code and cmd:
                queues.setdefault(code, []).append(cmd)
                self._json({"ok": True})
            else:
                self._json({"ok": False}, 400)
        else:
            self._json({"ok": False}, 404)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
