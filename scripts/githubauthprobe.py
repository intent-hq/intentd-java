#!/usr/bin/env python3
"""github.connect / cancelAuth / revoke (the OAuth device flow) against the loopback GitHub
stub of githubprobe.py, which also serves the login endpoints (INTENTD_GITHUB_LOGIN_BASE_URI):
a flow is reused while live, authorizes after a pending poll and stores the token (later calls
use it), a denied flow stays on authStatus until the next connect, cancel is scoped to its
flowId, revoke forgets the token; github:auth-changed and sourceControl:auth-changed carry
every transition. Args: sock, stub port, expected token."""
import json
import os
import sys
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402

BASE_ROUTE = githubprobe.route
FLOWS = {"n": 0, "plan": {}}


def route(method, path, q, body):
    if path == "/login/device/code":
        FLOWS["n"] += 1
        dc = f"dc{FLOWS['n']}"
        FLOWS["plan"].setdefault(dc, ["authorization_pending", "token"])
        return 200, {"device_code": dc, "user_code": f"CODE-{FLOWS['n']}", "verification_uri": "https://github.com/login/device",
                     "expires_in": 900, "interval": 1}, {}
    if path == "/login/oauth/access_token":
        plan = FLOWS["plan"].get(body["device_code"], ["authorization_pending"])
        step = plan.pop(0) if len(plan) > 1 else plan[0]
        if step == "token":
            return 200, {"access_token": "gho_newtoken", "token_type": "bearer", "scope": "repo,gist"}, {}
        return 200, {"error": step}, {}
    return BASE_ROUTE(method, path, q, body)


def wait_events(sub, want, timeout=10):
    got = []
    end = time.time() + timeout
    while time.time() < end and len(got) < want:
        got += [[e["event"]["type"], e["event"]["data"]] for e in sub.events(0.5)]
    return got


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log = githubprobe.LOG
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["github:auth-changed", "sourceControl:auth-changed"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    slim = lambda r: {k: v for k, v in r.items() if k != "expiresIn"} if isinstance(r, dict) else r
    out = {}
    first = call("github.connect")
    again = call("github.connect")
    st = call("github.authStatus")
    out["connect"] = [slim(first), again["flowId"] == first["flowId"], 0 < first["expiresIn"] <= 900,
                      [st["oauthUrl"], slim(st["deviceFlow"])],
                      [e["body"] for e in log if e["p"] == "/login/device/code"]]
    out["authorized"] = wait_events(sub, 2)
    polls = [e["body"] for e in log if e["p"] == "/login/oauth/access_token"]
    out["polls"] = [len(polls), polls[0]]
    log.clear()
    st = call("github.authStatus")
    call("github.getUser")
    out["after"] = [st["isConfigured"], st["deviceFlow"], log[-1]["auth"]]
    # A denied flow stays visible until the next connect.
    FLOWS["plan"]["dc2"] = ["access_denied"]
    d = call("github.connect")
    out["denied"] = [d["userCode"], wait_events(sub, 2)]
    st = call("github.authStatus")
    out["deniedStatus"] = [slim(st["deviceFlow"]), st["oauthUrl"], call("github.cancelAuth", flowId=d["flowId"])]
    # Cancel: a stale id is a no-op, the live id cancels.
    FLOWS["plan"]["dc3"] = ["authorization_pending"]
    n = call("github.connect")
    out["cancel"] = [n["userCode"], n["flowId"] != d["flowId"], call("github.cancelAuth", flowId=d["flowId"]),
                     call("github.cancelAuth", flowId=n["flowId"]), call("github.authStatus")["deviceFlow"],
                     call("github.cancelAuth"), call("github.cancelAuth", flowId=None), call("github.cancelAuth", flowId=3)]
    log.clear()
    out["revoke"] = [call("github.revoke"), wait_events(sub, 2)]
    call("github.getUser")
    out["afterRevoke"] = log[-1]["auth"]
    print(json.dumps(out).replace(sys.argv[3], "TOKEN"))
    srv.shutdown()


if __name__ == "__main__":
    main()
