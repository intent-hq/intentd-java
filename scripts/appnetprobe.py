#!/usr/bin/env python3
"""Intent apps, privileged step 4: app.network.fetch against a loopback stub (allowPrivateNet):
status and headers, gzip / deflate / chunked bodies, truncation, redirects (same origin, cross
origin without credentials, POST to GET, loops, leaving http), timeouts, unsupported encodings;
the scope and private-network refusals, secret header binding, and the request checks.
Args: sock, scratch dir."""
import base64
import gzip
import http.server
import json
import os
import shutil
import socketserver
import sys
import tempfile
import threading
import time
import zlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from applibprobe import bundle, manifest  # noqa: E402

PORT = [0]


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def send(self, code, body=b"", headers=()):
        self.send_response(code)
        for k, v in headers:
            self.send_header(k, v)
        if not any(k.lower() == "transfer-encoding" for k, _ in headers):
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def handle_any(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        p = self.path
        if p == "/hello":
            self.send(200, b"hi there", [("Content-Type", "text/plain"), ("X-Multi", "a"), ("X-Multi", "b"), ("Set-Cookie", "a=1"), ("Set-Cookie", "b=2")])
        elif p == "/gzip":
            self.send(200, gzip.compress(b"zipped body"), [("Content-Encoding", "gzip")])
        elif p == "/deflate":
            self.send(200, zlib.compress(b"deflated body"), [("Content-Encoding", "deflate")])
        elif p == "/br":
            self.send(200, b"x", [("Content-Encoding", "br")])
        elif p == "/chunked":
            self.send_response(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for part in [b"chunk-one ", b"chunk-two"]:
                self.wfile.write(b"%x\r\n%s\r\n" % (len(part), part))
            self.wfile.write(b"0\r\n\r\n")
        elif p == "/big":
            self.send(200, b"x" * 1000)
        elif p.startswith("/echo"):
            seen = {k: self.headers.get(k) for k in ["authorization", "cookie", "x-key", "user-agent", "accept-encoding", "content-type", "x-app"]}
            self.send(200, json.dumps({"method": self.command, "path": p, "headers": seen, "body": body.decode()}).encode(), [("Content-Type", "application/json")])
        elif p == "/redirect":
            self.send(302, b"", [("Location", "/echo?r=1")])
        elif p == "/cross":
            self.send(302, b"", [("Location", "http://localhost:%d/echo-cross" % PORT[0])])
        elif p == "/see-other":
            self.send(303, b"", [("Location", "/echo-after")])
        elif p == "/loop":
            self.send(302, b"", [("Location", "/loop")])
        elif p == "/ftp":
            self.send(302, b"", [("Location", "ftp://example.com/x")])
        elif p == "/slow":
            time.sleep(3)
            self.send(200, b"late")
        elif p == "/notfound":
            self.send(404, b"nope")
        else:
            self.send(500, b"?")

    do_GET = do_POST = do_HEAD = do_PUT = handle_any


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def main():
    srv = Server(("127.0.0.1", 0), Handler)
    PORT[0] = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    port = PORT[0]
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(prefix="appnet-")
    base = "http://127.0.0.1:%d" % port
    other = "http://localhost:%d" % port
    origins = [base, other]
    perms = {"level": 3, "features": ["network", "secrets"],
             "scopes": {"network": {"origins": origins, "methods": ["GET", "HEAD", "POST"], "allowPrivateNet": True},
                        "secrets": {"names": ["API_KEY", "OTHER_KEY"], "bindings": {"OTHER_KEY": {"origins": [other]}}}}}
    bundle(root, "app", manifest(id="net-app", permissions=perms))
    bundle(root, "closed", manifest(id="closed-app", permissions={"level": 3, "features": ["network"], "scopes": {"network": {"origins": origins}}}))
    ws = call("workspace.create", title="Net", repositoryPath=root, skipWorktree=True)["workspace"]["id"]
    out = {}

    def open_app(app_id, grant, feats):
        h = call("app.install", workspaceId=ws, path="app" if app_id == "net-app" else "closed")["app"]["bundleHash"]
        call("app.approve", appId=app_id, bundleHash=h, level=3, features=feats, grantedScopes=grant, riskAcknowledged=True)
        tok = call("app.session.open", appId=app_id)["token"]
        a = Conn(sys.argv[1])
        a.call("app.session.attach", {"token": tok})
        return lambda m, **p: res(a.call(m, p))

    acall = open_app("net-app", {"network": {"origins": origins, "methods": ["GET", "HEAD", "POST"], "allowPrivateNet": True},
                                 "secrets": {"names": ["API_KEY", "OTHER_KEY"]}}, ["network", "secrets"])

    def fetch(**p):
        r = acall("app.network.fetch", **p)
        if isinstance(r, dict):
            r = dict(r)
            r["body"] = base64.b64decode(r.pop("bodyBase64")).decode("utf-8", "replace")
            r["headers"] = {k: v for k, v in r["headers"].items() if k in ("content-type", "x-multi", "set-cookie", "content-encoding", "content-length")}
            r["finalUrl"] = r["finalUrl"].replace(str(port), "PORT")
        return r

    out["basic"] = [fetch(url=base + "/hello"), fetch(url=base + "/hello", method="HEAD"), fetch(url=base + "/notfound"),
                    fetch(url=base + "/gzip"), fetch(url=base + "/deflate"), fetch(url=base + "/chunked"),
                    fetch(url=base + "/big", maxResponseBytes=10)]
    echo = fetch(url=base + "/echo", method="POST", bodyText="payload", headers={"Authorization": "Bearer t", "X-App": "1", "Content-Type": "text/plain"})
    out["echo"] = json.loads(echo["body"])
    out["redirects"] = [json.loads(fetch(url=base + "/redirect")["body"])["path"], fetch(url=base + "/redirect")["finalUrl"],
                        json.loads(fetch(url=base + "/cross", headers={"Authorization": "Bearer t", "Cookie": "c=1", "X-App": "kept"})["body"])["headers"],
                        json.loads(fetch(url=base + "/see-other", method="POST", bodyText="gone", headers={"Content-Type": "text/plain"})["body"]),
                        fetch(url=base + "/loop"), fetch(url=base + "/ftp")]
    out["failures"] = [fetch(url=base + "/br"), fetch(url=base + "/slow", timeoutMs=1000)]
    out["scope"] = [fetch(url="http://127.0.0.2:%d/hello" % port), fetch(url=base + "/hello", method="PUT")]
    out["secrets"] = [fetch(url=base + "/echo", secretHeaders={"x-key": "k {{API_KEY}}"}), fetch(url=base + "/echo", secretHeaders={"x-key": "{{OTHER_KEY}}"}),
                      fetch(url=base + "/echo", secretHeaders={"x-key": "{{NOPE}}"}), fetch(url=base + "/echo", headers={"X-Key": "a"}, secretHeaders={"x-key": "b"})]
    out["params"] = [fetch(), fetch(url=5), fetch(url="relative/path"), fetch(url="ftp://example.com/"), fetch(url="http://user:pw@127.0.0.1/"),
                     fetch(url=base, method="BAD METHOD"), fetch(url=base, headers={"Host": "x"}), fetch(url=base, headers={"a b": "x"}),
                     fetch(url=base, headers={"Proxy-Authorization": "x"}), fetch(url=base, bodyText="x"),
                     fetch(url=base, method="POST", bodyText="x", bodyBase64="eA=="), fetch(url=base, method="POST", bodyBase64="!!"),
                     fetch(url=base, timeoutMs=500), fetch(url=base, maxResponseBytes=0), fetch(url=base, headers={"x": 1})]
    ccall = open_app("closed-app", {"network": {"origins": origins, "methods": ["GET", "HEAD"]}}, ["network"])
    blocked = ccall("app.network.fetch", url=base + "/hello")
    out["private"] = [blocked, ccall("app.network.fetch", url=other + "/hello")[2]["code"], ccall("app.network.fetch", url="http://[::1]:%d/x" % port)]
    audit = call("app.audit.list", appId="net-app", limit=500)["entries"]
    out["audit"] = sorted(set((e["outcome"], e["code"]) for e in audit if e["action"] == "app.network.fetch"))
    out["auditSummary"] = [e["summary"].replace(str(port), "PORT") for e in audit if e["action"] == "app.network.fetch"][-3:]
    call("app.uninstall", appId="net-app")
    call("app.uninstall", appId="closed-app")
    srv.shutdown()
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(str(port), "PORT").replace(ws, "WS"))


if __name__ == "__main__":
    main()
