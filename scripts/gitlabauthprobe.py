#!/usr/bin/env python3
"""sourceControl.authStatus / connect / cancelAuth / revoke / getUser for GitLab against a
loopback GitLab stub bound through sourceControl.gitlab.apiBaseUrl (the bound host stays
gitlab.com, so the default device-grant client id applies): param errors, a PAT that is
rejected, lacks the api scope or connects, an unbound host that never gets a request, the
device grant (reuse, cancel, authorize with a refresh token), the 401-triggered and the
proactive refresh, a refused refresh that expires the connection, revoke, and an instance
without the device grant. Args: sock."""
import json
import os
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
USER = {"id": 42, "username": "gl-user", "name": "GL User", "avatar_url": "https://gl.example/a.png"}
STATE = {
    "tokens": {"glpat-good": "ok", "glpat-noscope": "ok"},
    "scopes": {"glpat-good": ["api", "read_user"], "glpat-noscope": ["read_api"]},
    "device": [],
    "refresh": {},
    "unsupported": False,
    "n": 0,
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        auth = self.headers.get("Authorization", "")
        token = auth[len("Bearer "):] if auth.startswith("Bearer ") else None
        LOG.append(["GET", self.path, token])
        if self.path == "/api/v4/user":
            if STATE["tokens"].get(token) == "ok":
                return self.reply(200, USER)
            return self.reply(401, {"message": "401 Unauthorized"})
        if self.path == "/api/v4/personal_access_tokens/self":
            if token in STATE["scopes"]:
                return self.reply(200, {"scopes": STATE["scopes"][token]})
            return self.reply(404, {"message": "404 Not Found"})
        return self.reply(404, {"message": "404 Not Found"})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        form = dict(urllib.parse.parse_qsl(self.rfile.read(n).decode()))
        LOG.append(["POST", self.path, form])
        if self.path == "/oauth/authorize_device":
            if STATE["unsupported"]:
                return self.reply(404, {"error": "not_found"})
            STATE["n"] += 1
            k = STATE["n"]
            return self.reply(200, {"device_code": f"dev{k}", "user_code": f"GL-{k}",
                                    "verification_uri": "https://gitlab.com/oauth/device",
                                    "verification_uri_complete": f"https://gitlab.com/oauth/device?user_code=GL-{k}",
                                    "expires_in": 600, "interval": 1})
        if self.path == "/oauth/token":
            if form.get("grant_type") == "refresh_token":
                plan = STATE["refresh"].get(form.get("refresh_token"))
                if plan is None:
                    return self.reply(400, {"error": "invalid_grant", "error_description": "The provided authorization grant is invalid"})
                access, rotated, expires = plan
                STATE["tokens"][access] = "ok"
                return self.reply(200, {"access_token": access, "refresh_token": rotated, "expires_in": expires,
                                        "token_type": "Bearer", "scope": "api"})
            step = STATE["device"].pop(0) if len(STATE["device"]) > 1 else (STATE["device"][0] if STATE["device"] else "authorization_pending")
            if isinstance(step, list):
                access, refresh, expires = step
                STATE["tokens"][access] = "ok"
                return self.reply(200, {"access_token": access, "refresh_token": refresh, "expires_in": expires,
                                        "token_type": "Bearer", "scope": "api"})
            return self.reply(400, {"error": step})
        return self.reply(404, {"error": "not_found"})


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["sourceControl:auth-changed"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    gl = lambda m, **p: call(m, provider="gitlab", **p)

    def events(want, timeout=10):
        got = []
        end = time.time() + timeout
        while time.time() < end and len(got) < want:
            got += [e["event"]["data"] for e in sub.events(0.3)]
        return got

    def status():
        s = gl("sourceControl.authStatus")
        if isinstance(s, dict) and isinstance(s.get("deviceFlow"), dict):
            s["deviceFlow"] = {k: v for k, v in s["deviceFlow"].items() if k != "expiresIn"}
        return s

    def paths():
        out = [[e[0], e[1], e[2] if e[0] == "GET" else {k: v for k, v in e[2].items() if k != "client_id"}] for e in LOG]
        LOG.clear()
        return out

    out = {}
    origin = f"http://127.0.0.1:{port}"
    upd = call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl", "value": origin}])
    out["setup"] = "error" not in c.call("settings.get", {"path": "sourceControl.gitlab.apiBaseUrl"}) and not isinstance(upd, list)
    out["errors"] = [
        call("sourceControl.authStatus"),
        call("sourceControl.authStatus", provider="bitbucket"),
        call("sourceControl.authStatus", provider=7),
        gl("sourceControl.authStatus", host="gitlab.com/group"),
        gl("sourceControl.authStatus", host="https://gitlab.com"),
        gl("sourceControl.authStatus", host="  "),
        gl("sourceControl.revoke", host=123),
        call("sourceControl.getUser", provider="github", host="github.com"),
        call("sourceControl.getUser", provider="github", instanceBaseUrl="https://gitlab.com"),
        gl("sourceControl.getUser", instanceBaseUrl="http://gitlab.com"),
        gl("sourceControl.getUser", instanceBaseUrl="https://gitlab.com/a/../b"),
        gl("sourceControl.getUser", host="other.example", instanceBaseUrl="https://gitlab.com"),
        gl("sourceControl.connect", method="oauth"),
        gl("sourceControl.connect", method="device", token="x"),
        gl("sourceControl.connect", method="pat"),
        gl("sourceControl.connect", method="pat", token="   "),
        call("sourceControl.connect", provider="github", method="pat", token="ghp_x"),
        gl("sourceControl.connect", method=5),
    ]
    out["before"] = [status(), gl("sourceControl.getUser"), gl("sourceControl.revoke"), paths()]
    out["unbound"] = [gl("sourceControl.authStatus", host="GitLab.Example.org:443"),
                      gl("sourceControl.getUser", host="gitlab.example.org"),
                      gl("sourceControl.revoke", host="gitlab.example.org"),
                      gl("sourceControl.cancelAuth", host="gitlab.example.org"), paths()]
    out["pat"] = [gl("sourceControl.connect", method="pat", token="glpat-bad"),
                  gl("sourceControl.connect", method="pat", token="glpat-noscope"),
                  paths(), events(1, 1)]
    out["patOk"] = [gl("sourceControl.connect", method=" pat ", token="glpat-good"), events(1), paths()]
    out["patStatus"] = [status(), gl("sourceControl.getUser"),
                        call("settings.get", path="sourceControl.gitlab.host").get("value"), paths()]
    # The device grant: reuse while live, cancel, then authorize with a refresh token.
    STATE["device"] = ["authorization_pending"]
    first = gl("sourceControl.connect")
    again = gl("sourceControl.connect", method="device")
    st = status()
    out["device"] = [{k: v for k, v in first.items() if k not in ("expiresIn", "flowId")}, again.get("flowId") == first.get("flowId"),
                     st["deviceFlow"], st["oauthUrl"], st["method"],
                     gl("sourceControl.cancelAuth"), gl("sourceControl.cancelAuth"), status()["deviceFlow"]]
    time.sleep(1.5)
    paths()
    STATE["device"] = ["authorization_pending", "slow_down", ["gla-dev1", "glrt-1", 7200]]
    second = gl("sourceControl.connect")
    out["authorized"] = [second["userCode"], second["flowId"] != first["flowId"], events(1, 25)]
    polls = [p for p in paths() if p[1] == "/oauth/token"]
    st = status()
    out["deviceStatus"] = [len(polls), polls[0], st["method"], st["isConfigured"], st["deviceFlow"], st["user"]]
    paths()
    # A 401 on the device token refreshes once and retries with the rotated pair.
    STATE["tokens"]["gla-dev1"] = "revoked"
    STATE["refresh"]["glrt-1"] = ["gla-dev2", "glrt-2", 7200]
    out["refresh401"] = [gl("sourceControl.getUser"), paths(), gl("sourceControl.getUser"), paths()]
    # A grant inside the refresh leeway is refreshed before the request.
    STATE["refresh"]["glrt-2"] = ["gla-dev3", "glrt-3", 60]
    STATE["tokens"]["gla-dev2"] = "revoked"
    gl("sourceControl.getUser")
    paths()
    STATE["refresh"]["glrt-3"] = ["gla-dev4", "glrt-4", 7200]
    out["proactive"] = [gl("sourceControl.getUser"), paths()]
    # A refused refresh expires the connection.
    STATE["tokens"]["gla-dev4"] = "revoked"
    out["expired"] = [gl("sourceControl.getUser"), events(1), paths(), status()["isConfigured"],
                      gl("sourceControl.revoke"), events(1, 1)]
    # Revoke a live PAT connection.
    gl("sourceControl.connect", method="pat", token="glpat-good")
    events(1)
    paths()
    out["revoke"] = [gl("sourceControl.revoke"), events(1), gl("sourceControl.getUser"), paths()]
    # An instance without the device grant.
    STATE["unsupported"] = True
    out["unsupported"] = [gl("sourceControl.connect"), status()["deviceGrantSupported"],
                          gl("sourceControl.connect"), [p[1] for p in paths()]]
    gh = call("sourceControl.authStatus", provider="github")
    out["github"] = [sorted(gh), gh["provider"], gh["host"], gh["deviceGrantSupported"],
                     call("sourceControl.cancelAuth", provider="github")]
    call("settings.reset", path="sourceControl.gitlab.apiBaseUrl")
    call("settings.reset", path="sourceControl.gitlab.host")
    print(json.dumps(out).replace(origin, "ORIGIN"))
    srv.shutdown()


if __name__ == "__main__":
    main()
