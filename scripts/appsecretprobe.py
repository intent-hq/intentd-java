#!/usr/bin/env python3
"""Intent apps, privileged step 5: app secrets kept in memory (no OS credential store in this
port: persisted false). app.secrets.request (events, the pending requestId on App.secrets, the
four-request cap), app.secrets.provide / dismiss / forget, app.secrets.list with bindings, the
value injected into app.exec.run secretEnv and app.network.fetch secretHeaders, redaction in exec
output and audit summaries, and drops on a narrower approval. Args: sock, scratch dir."""
import http.server
import json
import os
import re
import shutil
import socketserver
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from applibprobe import bundle, manifest  # noqa: E402


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        body = json.dumps({"x-key": self.headers.get("x-key")}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def main():
    srv = Server(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["app:*"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(prefix="appsecret-")
    origin = "http://127.0.0.1:%d" % port
    names = ["API_KEY", "B_KEY", "C_KEY", "D_KEY", "E_KEY"]
    perms = {"level": 3, "features": ["exec", "network", "secrets"],
             "scopes": {"exec": {"commands": ["printenv", "echo"]}, "network": {"origins": [origin], "allowPrivateNet": True},
                        "secrets": {"names": names, "bindings": {"B_KEY": {"commands": ["echo"]}}}}}
    bundle(root, "app", manifest(id="secret-app", permissions=perms))
    ws = call("workspace.create", title="Secrets", repositoryPath=root, skipWorktree=True)["workspace"]["id"]
    h = call("app.install", workspaceId=ws, path="app")["app"]["bundleHash"]
    grant = {"exec": {"commands": ["printenv", "echo"]}, "network": {"origins": [origin], "methods": ["GET"], "allowPrivateNet": True},
             "secrets": {"names": names}}
    feats = ["exec", "network", "secrets"]
    call("app.approve", appId="secret-app", bundleHash=h, level=3, features=feats, grantedScopes=grant, riskAcknowledged=True)
    tok = call("app.session.open", appId="secret-app")["token"]
    a = Conn(sys.argv[1])
    a.call("app.session.attach", {"token": tok})
    acall = lambda m, **p: res(a.call(m, p))
    out = {}
    sub.events(0.3)
    req = acall("app.secrets.request", name="API_KEY", reason="to call the API")
    again = acall("app.secrets.request", name="API_KEY")
    evs = [(e["event"]["type"], {k: v for k, v in e["event"]["data"].items() if k != "requestId"}) for e in sub.events(0.5)]
    app = call("app.get", appId="secret-app")["app"]
    out["request"] = [sorted(req), req["provided"], req["requestId"].startswith("asreq_"), again["requestId"] == req["requestId"], evs,
                      [s for s in app["secrets"] if s["name"] == "API_KEY"][0]["requestId"] == req["requestId"],
                      acall("app.secrets.request", name="NOPE"), acall("app.secrets.request", name="API_KEY", reason="x" * 281), acall("app.secrets.request")]
    for n in ["B_KEY", "C_KEY", "D_KEY"]:
        acall("app.secrets.request", name=n)
    out["cap"] = acall("app.secrets.request", name="E_KEY")
    sub.events(0.3)
    out["provide"] = [call("app.secrets.provide", appId="secret-app", name="API_KEY", value="s3cr3t-value", requestId=req["requestId"]),
                      call("app.secrets.provide", appId="secret-app", name="NOPE", value="x"),
                      call("app.secrets.provide", appId="secret-app", name="API_KEY", value=""),
                      call("app.secrets.provide", appId="secret-app", name="API_KEY", value="x" * 8193),
                      call("app.secrets.provide", appId="secret-app", name="API_KEY", value=5),
                      call("app.secrets.provide", appId="nope", name="API_KEY", value="x"),
                      [(e["event"]["type"], e["event"]["data"]) for e in sub.events(0.5)]]
    call("app.secrets.provide", appId="secret-app", name="B_KEY", value="bee-value")
    out["list"] = acall("app.secrets.list")
    out["wire"] = call("app.get", appId="secret-app")["app"]["secrets"]
    out["requested"] = acall("app.secrets.request", name="API_KEY")
    out["exec"] = [acall("app.exec.run", command="printenv", args=["MY_KEY"], secretEnv={"MY_KEY": "API_KEY"})["stdout"],
                   acall("app.exec.run", command="echo", args=["s3cr3t-value", "and", "bee-value"])["stdout"],
                   acall("app.exec.run", command="echo", args=["x"], secretEnv={"K": "B_KEY"})["exitCode"],
                   acall("app.exec.run", command="printenv", args=["K"], secretEnv={"K": "B_KEY"})]
    fetched = acall("app.network.fetch", url=origin + "/x", secretHeaders={"x-key": "Bearer {{API_KEY}}"})
    import base64
    out["fetch"] = json.loads(base64.b64decode(fetched["bodyBase64"]))
    audit = call("app.audit.list", appId="secret-app", limit=500)["entries"]
    out["audit"] = [[e["action"], e["summary"]] for e in reversed(audit) if e["action"] in ("secret-provide", "secret-forget") or "s3cr3t" in e["summary"] or "REDACTED" in e["summary"]]
    out["dismiss"] = [call("app.secrets.dismiss", appId="secret-app", requestId=[r for r in [acall("app.secrets.request", name="C_KEY")["requestId"]]][0]),
                      call("app.secrets.dismiss", appId="secret-app", requestId="asreq_nope"), call("app.secrets.dismiss", appId="nope", requestId="x")]
    out["forget"] = [call("app.secrets.forget", appId="secret-app", name="B_KEY"), [s["name"] for s in acall("app.secrets.list")["secrets"] if s["provided"]],
                     call("app.secrets.forget", appId="nope")]
    call("app.approve", appId="secret-app", bundleHash=h, level=3, features=feats, riskAcknowledged=True,
         grantedScopes=dict(grant, secrets={"names": ["B_KEY"]}))
    out["narrowed"] = [[(s["name"], s["provided"]) for s in call("app.get", appId="secret-app")["app"]["secrets"]],
                       call("app.secrets.forget", appId="secret-app")]
    call("app.uninstall", appId="secret-app")
    srv.shutdown()
    shutil.rmtree(root, ignore_errors=True)
    print(re.sub(r"asreq_[0-9a-f]{32}", "asreq_X", json.dumps(out).replace(str(port), "PORT").replace(ws, "WS")))


if __name__ == "__main__":
    main()
