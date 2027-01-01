import os, json, time, base64, threading, uuid, gzip
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

queues = {}
last_seen = {}
frames = {}
accounts = {}
shares = {}
# --- PlanYourTV remote tunnel ---
tv_lock = threading.Lock()
tv_queues = {}    # code -> deque of request dicts
tv_pending = {}   # id -> {event, resp}
tv_waiters = {}   # code -> threading.Event (signalled when a request arrives)
tv_cache = {}     # (code,path,query) -> (ts,status,ct,headers,data) static assets only
CACHE_EXT = ('.css','.js','.png','.jpg','.jpeg','.gif','.svg','.webp','.woff','.woff2','.ttf','.ico','.mp3','.wav')
CACHE_TTL = 3600; CACHE_MAX = 200

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def _tv_tunnel(self, method):
        # /tv/<code>/<rest...> -> forward to TV as /<code>/<rest...>
        u = urlparse(self.path)
        parts = u.path.split('/', 3)  # ['', 'tv', code, rest]
        code = parts[2] if len(parts) > 2 else ''
        rest = parts[3] if len(parts) > 3 else ''
        if not code:
            self._json({"ok": False, "msg": "missing code"}, 404); return
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b''
        cache_key = None
        if method == "GET" and rest.lower().endswith(CACHE_EXT):
            cache_key = (code, rest, u.query)
            with tv_lock:
                hit = tv_cache.get(cache_key)
            if hit and time.time() - hit[0] < CACHE_TTL:
                self._send_tv(hit[1], hit[2], hit[3], hit[4], cache=True); return
        rid = uuid.uuid4().hex
        entry = {"event": threading.Event(), "resp": None}
        req = {"id": rid, "method": method,
               "path": "/" + code + ("/" + rest if rest else "/"),
               "query": u.query,
               "headers": {k: v for k, v in self.headers.items()},
               "body_b64": base64.b64encode(body).decode()}
        with tv_lock:
            tv_pending[rid] = entry
            tv_queues.setdefault(code, deque()).append(req)
            w = tv_waiters.get(code)
        if w: w.set()
        if not entry["event"].wait(55):
            with tv_lock:
                tv_pending.pop(rid, None)
                q = tv_queues.get(code)
                if q:
                    try: q.remove(req)
                    except ValueError: pass
            self._json({"ok": False, "msg": "tv offline or timeout"}, 504); return
        resp = entry["resp"] or {}
        data = base64.b64decode(resp.get("body_b64") or "")
        if resp.get("body_gz"):
            try: data = gzip.decompress(data)
            except Exception: pass
        status = int(resp.get("status") or 502)
        if cache_key and status == 200 and len(data) < 4*1024*1024:
            with tv_lock:
                if len(tv_cache) >= CACHE_MAX: tv_cache.pop(next(iter(tv_cache)), None)
                tv_cache[cache_key] = (time.time(), status, resp.get("content_type"), resp.get("headers") or {}, data)
        self._send_tv(status, resp.get("content_type"), resp.get("headers") or {}, data,
                      cache=bool(cache_key), head=(method == "HEAD"))
    def _send_tv(self, status, ct, headers, data, cache=False, head=False):
        gz = (not head and len(data) > 1024 and "gzip" in (self.headers.get("Accept-Encoding") or "")
              and ct and any(t in ct for t in ("text/","javascript","json","svg")))
        if gz: data = gzip.compress(data, 6)
        self.send_response(status)
        if ct: self.send_header("Content-Type", ct)
        for k, v in headers.items():
            if k.lower() not in ("content-length","content-type","transfer-encoding","connection","content-encoding"):
                self.send_header(k, v)
        if gz: self.send_header("Content-Encoding", "gzip")
        if cache: self.send_header("Cache-Control", "public, max-age=3600")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head:
            self.wfile.write(data)
    def _tv_poll(self, code):
        if not code:
            self._json({"req": None}); return
        deadline = time.time() + 20
        while True:
            with tv_lock:
                q = tv_queues.get(code)
                if q:
                    n = min(len(q), 16); reqs = [q.popleft() for _ in range(n)]
                    last_seen[code] = time.time()
                    self._json({"req": reqs[0], "reqs": reqs}); return
                w = tv_waiters.setdefault(code, threading.Event())
                w.clear()
            remain = deadline - time.time()
            if remain <= 0:
                last_seen[code] = time.time()
                self._json({"req": None}); return
            w.wait(min(remain, 5))
    def do_GET(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        code = (q.get("code") or [""])[0]
        if u.path.startswith("/tv/"):
            self._tv_tunnel("GET")
        elif u.path == "/tvpoll":
            self._tv_poll(code)
        elif u.path == "/poll":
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
        if u.path.startswith("/tv/"):
            self._tv_tunnel("POST"); return
        length = int(self.headers.get("Content-Length") or 0)
        try:
            data = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            data = {}
        if u.path == "/tvresp":
            rid = data.get("id", "")
            with tv_lock:
                entry = tv_pending.pop(rid, None)
            if entry:
                entry["resp"] = data
                entry["event"].set()
                self._json({"ok": True})
            else:
                self._json({"ok": False, "msg": "unknown or expired id"}, 404)
        elif u.path == "/send":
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
