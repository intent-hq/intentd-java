#!/usr/bin/env python3
"""identity.* (the collaboration identity) against loopback stubs: GitHub on the e2e GitHub port
(INTENTD_GITHUB_LOGIN_BASE_URI / INTENTD_GITHUB_API_BASE_URI) and GitLab bound through
sourceControl.gitlab.apiBaseUrl. Param errors; nothing connected; a GitLab PAT kept apart from
the repository credential; identity.select makes it the primary person's identity; the GitHub
device flow with the gist scope (reuse, cancel by flowId, authorize); a missing scope; a
rejected token expires the connection; the GitLab device grant with a 401-triggered refresh;
revoke. This probe changes the primary principal's identity: keep it last in e2e.sh.
Args: sock, GitHub stub port."""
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
GH = {"plan": {}, "n": 0, "tokens": {"gho_collab": "gist, repo"}}
GL = {"tokens": {"glpat-collab": ["api"]}, "device": [], "refresh": {}}
GL_USER = {"id": 77, "username": "gl-collab", "name": "GL Collab", "avatar_url": None}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body, headers=None):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n).decode() if n else ""
        if self.headers.get("Content-Type", "").startswith("application/json"):
            return json.loads(raw) if raw else {}
        return dict(urllib.parse.parse_qsl(raw))

    def bearer(self):
        a = self.headers.get("Authorization", "")
        return a[len("Bearer "):] if a.startswith("Bearer ") else a


class GitHubHandler(Handler):
    def do_GET(self):
        token = self.bearer()
        LOG.append(["gh", "GET", self.path, token])
        if self.path == "/user":
            scopes = GH["tokens"].get(token)
            if scopes is None:
                return self.reply(401, {"message": "Bad credentials"})
            return self.reply(200, {"login": "gh-collab", "id": 4242, "name": "GH Collab",
                                    "avatar_url": "https://gh.example/a.png"}, {"X-OAuth-Scopes": scopes})
        return self.reply(404, {"message": "Not Found"})

    def do_POST(self):
        body = self.body()
        LOG.append(["gh", "POST", self.path, {k: v for k, v in body.items() if k != "client_id"}])
        if self.path == "/login/device/code":
            GH["n"] += 1
            dc = f"ghdc{GH['n']}"
            GH["plan"].setdefault(dc, ["authorization_pending"])
            return self.reply(200, {"device_code": dc, "user_code": f"GH-{GH['n']}",
                                    "verification_uri": "https://github.com/login/device",
                                    "expires_in": 900, "interval": 1})
        if self.path == "/login/oauth/access_token":
            plan = GH["plan"].get(body.get("device_code"), ["authorization_pending"])
            step = plan.pop(0) if len(plan) > 1 else plan[0]
            if step == "token":
                return self.reply(200, {"access_token": "gho_collab", "token_type": "bearer", "scope": "gist"})
            return self.reply(200, {"error": step})
        return self.reply(404, {"message": "Not Found"})


class GitLabHandler(Handler):
    def do_GET(self):
        token = self.bearer()
        LOG.append(["gl", "GET", self.path, token])
        if self.path == "/api/v4/user":
            if token in GL["tokens"]:
                return self.reply(200, GL_USER)
            return self.reply(401, {"message": "401 Unauthorized"})
        if self.path == "/api/v4/personal_access_tokens/self" and token in GL["tokens"]:
            return self.reply(200, {"scopes": GL["tokens"][token]})
        return self.reply(404, {"message": "404 Not Found"})

    def do_POST(self):
        form = self.body()
        LOG.append(["gl", "POST", self.path, {k: v for k, v in form.items() if k != "client_id"}])
        if self.path == "/oauth/authorize_device":
            return self.reply(200, {"device_code": "gldev", "user_code": "GLC-1",
                                    "verification_uri": "https://gitlab.com/oauth/device",
                                    "expires_in": 600, "interval": 1})
        if self.path == "/oauth/token":
            if form.get("grant_type") == "refresh_token":
                plan = GL["refresh"].get(form.get("refresh_token"))
                if plan is None:
                    return self.reply(400, {"error": "invalid_grant"})
                GL["tokens"][plan[0]] = ["api"]
                return self.reply(200, {"access_token": plan[0], "refresh_token": plan[1], "expires_in": 7200,
                                        "scope": "api"})
            step = GL["device"].pop(0) if len(GL["device"]) > 1 else (GL["device"][0] if GL["device"] else "authorization_pending")
            if isinstance(step, list):
                GL["tokens"][step[0]] = ["api"]
                return self.reply(200, {"access_token": step[0], "refresh_token": step[1], "expires_in": 7200,
                                        "scope": "api"})
            return self.reply(400, {"error": step})
        return self.reply(404, {"error": "not_found"})


def main():
    gh = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), GitHubHandler)
    gl = ThreadingHTTPServer(("127.0.0.1", 0), GitLabHandler)
    for s in (gh, gl):
        threading.Thread(target=s.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["identity:auth-changed", "principal:identity-changed",
                                                 "sourceControl:auth-changed"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    gls = lambda m, **p: call(m, provider="gitlab", **p)
    ghs = lambda m, **p: call(m, provider="github", **p)

    def events(want, timeout=10):
        got = []
        end = time.time() + timeout
        while time.time() < end and len(got) < want:
            got += [[e["event"]["type"], {k: (bool(v) if k in ("flowId", "principalId") else v)
                                         for k, v in e["event"]["data"].items()}] for e in sub.events(0.3)]
        return got

    def slim(r):
        if not isinstance(r, dict):
            return r
        r = {k: v for k, v in r.items() if k != "expiresIn"}
        if "flowId" in r:
            r["flowId"] = len(r["flowId"]) == 36
        if isinstance(r.get("deviceFlow"), dict):
            r["deviceFlow"] = {k: v for k, v in r["deviceFlow"].items() if k != "expiresIn"}
        return r

    def log():
        out = list(LOG)
        LOG.clear()
        return out

    out = {}
    origin = f"http://127.0.0.1:{gl.server_address[1]}"
    call("settings.update", changes=[{"path": "sourceControl.gitlab.apiBaseUrl", "value": origin}])
    out["errors"] = [
        call("identity.authStatus"),
        call("identity.authStatus", provider="bitbucket"),
        ghs("identity.authStatus", host="github.com"),
        gls("identity.connect", method="oauth"),
        ghs("identity.connect", method="pat", token="x"),
        gls("identity.connect", method="device", token=""),
        gls("identity.connect", method="pat", token=" "),
        gls("identity.cancelAuth"),
        gls("identity.select"),
        gls("identity.revoke", host=5),
    ]
    out["before"] = [slim(gls("identity.authStatus")), gls("identity.getUser"), gls("identity.revoke"),
                     slim(ghs("identity.authStatus")), gls("identity.select", externalUserId="77"), log(), events(1, 1)]
    out["gitlabPat"] = [gls("identity.connect", method="pat", token="glpat-wrong"),
                        gls("identity.connect", method="pat", token="glpat-collab"), events(1), log()]
    out["gitlabStatus"] = [slim(gls("identity.authStatus")), gls("identity.getUser"),
                           gls("sourceControl.authStatus")["isConfigured"], log()]
    sel = gls("identity.select", externalUserId="77")
    if isinstance(sel, dict):
        sel["principal"]["id"] = bool(sel["principal"].get("id"))
    out["select"] = [gls("identity.select", externalUserId="78"), sel,
                     events(1), call("principal.me").get("identity")]
    log()
    # The GitHub device flow: reuse, cancel by flowId only, then authorize.
    GH["plan"]["ghdc1"] = ["authorization_pending"]
    first = ghs("identity.connect")
    again = ghs("identity.connect", method="device")
    st = ghs("identity.authStatus")
    out["githubFlow"] = [slim(first), again["flowId"] == first["flowId"], slim(st)["deviceFlow"], st["oauthUrl"],
                         ghs("identity.cancelAuth", flowId="other"), ghs("identity.cancelAuth", flowId=first["flowId"]),
                         ghs("identity.cancelAuth", flowId=first["flowId"]), ghs("identity.authStatus")["deviceFlow"]]
    time.sleep(1.5)
    log()
    GH["plan"]["ghdc2"] = ["authorization_pending", "token"]
    second = ghs("identity.connect")
    out["githubAuthorized"] = [second["userCode"], second["flowId"] != first["flowId"], events(1, 20)]
    st = slim(ghs("identity.authStatus"))
    out["githubStatus"] = [st, [e[1:3] for e in log()]]
    GH["tokens"]["gho_collab"] = "repo"
    out["githubScope"] = [ghs("identity.authStatus"), ghs("identity.getUser")]
    del GH["tokens"]["gho_collab"]
    out["githubExpired"] = [ghs("identity.getUser"), events(1), ghs("identity.authStatus")["isConfigured"],
                            ghs("identity.revoke"), events(1, 1)]
    log()
    # The GitLab device grant replaces the PAT; a 401 refreshes once.
    GL["device"] = ["authorization_pending", ["gla-c1", "glrt-c1"]]
    d = gls("identity.connect")
    out["gitlabDevice"] = [slim(d), events(1, 20), gls("identity.authStatus")["method"]]
    log()
    del GL["tokens"]["gla-c1"]
    GL["refresh"]["glrt-c1"] = ["gla-c2", "glrt-c2"]
    out["gitlabRefresh"] = [gls("identity.getUser"), log()]
    out["revoke"] = [gls("identity.revoke"), events(1), gls("identity.revoke"), events(1, 1),
                     slim(gls("identity.authStatus"))]
    call("settings.reset", path="sourceControl.gitlab.apiBaseUrl")
    print(json.dumps(out).replace(origin, "ORIGIN"))
    gh.shutdown()
    gl.shutdown()


if __name__ == "__main__":
    main()
