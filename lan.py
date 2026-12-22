#!/usr/bin/env python3
"""Serve the pages to other devices on the home network: python3 lan.py [PORT]

Only the page and the files it reads are served, never mail.json, mine.json, store/ or .git.
Alarms and markers can be changed from there: this passes those requests on to the tracker,
whose own code stays on this computer. Settings can't. The pages show your alarms and markers, so a key is needed: open the printed link once per
device and a cookie remembers it. Delete lan.key and start again to lock every device out.
It listens on the network address the computer has at the start: restart it if that changes."""
import gzip, json, os, re, secrets, socket, sys, urllib.error, urllib.request
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

HERE = os.path.dirname(os.path.realpath(__file__))
KEYF = os.path.join(HERE, "lan.key")
OK = re.compile(r"index\.html|(market|settings|symbols)\.js|(data|hist|quote|mine)-[A-Z0-9^.=-]+\.js")


def key():
    try:
        with open(KEYF) as f:
            k = f.read().strip()
        if k:
            return k
    except FileNotFoundError:
        pass
    k = secrets.token_urlsafe(18)
    with os.fdopen(os.open(KEYF, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(k)
    return k


EDITS = {"/alarm", "/alarm/remove", "/marker", "/marker/remove"}


def tracker():
    """{url, token} of the running tracker's service (api.js), or None."""
    try:
        with open(os.path.join(HERE, "api.js")) as f:
            return json.loads(f.read().split("=", 1)[1].strip().rstrip(";"))
    except (OSError, ValueError, IndexError):
        return None


def lan_ip():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("192.0.2.1", 9))      # sends nothing: only asks which address would be used
        return s.getsockname()[0]


class Page(BaseHTTPRequestHandler):
    timeout = 30

    def reply(self, code, body=b"", ctype="text/plain; charset=utf-8", **headers):
        self.send_response(code)
        if len(body) > 1000 and "gzip" in self.headers.get("Accept-Encoding", ""):
            body = gzip.compress(body, 1)
            self.send_header("Content-Encoding", "gzip")
        for k, v in {"Content-Type": ctype, "Content-Length": str(len(body)), "Cache-Control": "no-store",
                     "Referrer-Policy": "no-referrer", "X-Content-Type-Options": "nosniff",
                     "Cross-Origin-Resource-Policy": "same-origin", **headers}.items():
            self.send_header(k.replace("_", "-"), v)
        self.end_headers()
        self.wfile.write(body)

    def allowed(self, given):
        return secrets.compare_digest(given.encode(), KEY.encode())

    def known(self):
        """Does the request carry the cookie the link sets?"""
        try:
            c = SimpleCookie(self.headers.get("Cookie", "")).get("stockkey")
        except CookieError:
            c = None
        return bool(c) and self.allowed(c.value)

    def do_POST(self):
        def fail(code, msg):
            self.close_connection = True
            self.reply(code, json.dumps({"error": msg}).encode(), "application/json")
        # Origin: only this page may send changes, not another site or service open in the same browser
        if not self.known() or self.headers.get("Origin") != "http://%s:%d" % self.server.server_address[:2]:
            return fail(403, "open the link with the key first")
        if self.path not in EDITS:
            return fail(404, "this can only be changed on the computer")
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if not 0 <= n <= 4096:
                return fail(413, "too large")
            req = json.loads(self.rfile.read(n) or b"{}")
            if not isinstance(req, dict):
                raise ValueError
        except ValueError:
            return fail(400, "bad request")
        t = tracker()
        if not t:
            return fail(503, "the tracker is not running on the computer")
        try:
            with urllib.request.urlopen(urllib.request.Request(
                    t["url"] + self.path, json.dumps({**req, "token": t["token"]}).encode()), timeout=10) as res:
                self.reply(res.status, res.read(), "application/json")
        except urllib.error.HTTPError as ex:
            self.reply(ex.code, ex.read(), "application/json")
        except OSError:
            fail(502, "the tracker does not answer")

    def do_GET(self):
        u = urlsplit(self.path)
        name, q = unquote(u.path).lstrip("/") or "index.html", parse_qs(u.query)
        if "key" in q:                   # the link: remember the key, and take it out of the address
            if not self.allowed(q.pop("key")[0]):
                return self.reply(403, b"Wrong key.")
            return self.reply(303, Location="/index.html" + ("?" + urlencode(q, doseq=True) if q else ""),
                              Set_Cookie=f"stockkey={KEY}; Max-Age=31536000; Path=/; HttpOnly; SameSite=Lax")
        if not self.known():
            return self.reply(403, b"Open the link with the key first.")
        if name == "api.js":
            api = '{url: "", token: ""}' if tracker() else "null"     # changes come here, see do_POST
            return self.reply(200, f"window.API = {api}; window.onLan && onLan();\n".encode(), "text/javascript; charset=utf-8")
        if not OK.fullmatch(name):
            return self.reply(404, b"Not found.")
        try:
            with open(os.path.join(HERE, name), "rb") as f:
                body = f.read()
        except OSError:
            return self.reply(404, b"Not found.")
        self.reply(200, body, ("text/html" if name.endswith("html") else "text/javascript") + "; charset=utf-8")

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    KEY = key()
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8766
    ip = lan_ip()
    srv = ThreadingHTTPServer((ip, port), Page)
    print(f"http://{ip}:{port}/?key={KEY}", flush=True)
    srv.serve_forever()
