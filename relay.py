import os, json, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

queues = {}
last_seen = {}
frames = {}
accounts = {}
shares = {}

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
        elif u.path == "/frame":
            self._json({"frame": frames.get(code, "")})
        elif u.path == "/status":
            seen = last_seen.get(code, 0)
            self._json({"online": time.time() - seen < 15, "last_seen": seen})
        elif u.path == "/sub":
            body = "dmxlc3M6Ly84NDc3ZWZmOS00MGMwLTQ5YWItODUzMy0yOTU4MTIyODZhMWZAc2ctc2dwMDUuYWx0YXJlLmdsb2JhbDozMTIwMz9lbmNyeXB0aW9uPW5vbmUmZmxvdz14dGxzLXJwcngtdmlzaW9uJnNlY3VyaXR5PXJlYWxpdHkmc25pPXd3dy5taWNyb3NvZnQuY29tJmZwPWNocm9tZSZwYms9dERyYnpxNGNtOVBKZ0hxT2tsMnVyREJVWHJyNVhscG9sS3B3Tk5NRXdROCZzaWQ9YTFiMmMzZDQmdHlwZT10Y3AjTG9uZ01hby1TRw==".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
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
        elif u.path in ("/register", "/login"):
            user = data.get("user", ""); pwd = data.get("pwd", "")
            if not user or not pwd:
                self._json({"ok": False, "msg": "账号密码不能为空"})
            elif u.path == "/register":
                if user in accounts:
                    self._json({"ok": False, "msg": "账号已存在"})
                else:
                    accounts[user] = pwd
                    self._json({"ok": True, "msg": "注册成功"})
            else:
                self._json({"ok": accounts.get(user) == pwd,
                            "msg": "登录成功" if accounts.get(user) == pwd else "账号或密码错误"})
        elif u.path == "/share":
            code = data.get("code", ""); user = data.get("user", "")
            if code and user:
                shares.setdefault(code, set()).add(user)
                self._json({"ok": True, "members": list(shares[code])})
            else:
                self._json({"ok": False}, 400)
        elif u.path == "/frame":
            code = data.get("code", "")
            if code:
                frames[code] = data.get("frame", "")
                last_seen[code] = time.time()
            self._json({"ok": True})
        else:
            self._json({"ok": False}, 404)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
