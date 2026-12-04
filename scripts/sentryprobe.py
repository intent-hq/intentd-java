#!/usr/bin/env python3
"""sentry.* against a loopback Sentry REST stub (the daemon runs with INTENTD_TEST_SENTRY_API_URL,
SENTRY_ORG=acme and SENTRY_API_TOKEN): auth status, issue listing with the status query and the
Link cursor, search, projects, get by id and by short id, resolve/ignore/assign bodies, the
encoded issue id (bugs note #44), and the error mapping and param errors.
Args: sock, stub port."""
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
STATE = {"auth": 200}


def issue(i, **kw):
    d = {"id": str(i), "shortId": f"WEB-{i}", "title": f"Boom {i}", "culprit": "app.js", "status": "unresolved", "level": "error",
         "count": "12", "userCount": 3, "firstSeen": "f", "lastSeen": "l", "project": {"name": "Web", "slug": "web"},
         "permalink": f"https://sentry.io/organizations/acme/issues/{i}/", "metadata": {"type": "TypeError", "value": "x is undefined"}}
    d.update(kw)
    return d


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body, headers=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_any(self):
        u = urlsplit(self.path)
        q = dict(parse_qsl(u.query))
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n)) if n else None
        LOG.append({"m": self.command, "raw": self.path, "q": q, "body": body, "auth": self.headers.get("Authorization")})
        if STATE["auth"] != 200:
            return self.reply(STATE["auth"], {"detail": "no"})
        p = u.path
        if p == "/api/0/organizations/acme/":
            return self.reply(200, {"slug": "acme"})
        if p == "/api/0/organizations/acme/issues/":
            if q.get("query") == "WEB-404":
                return self.reply(200, [])
            if q.get("cursor") == "0:100:0":
                return self.reply(200, [issue(3)], {"Link": '<x>; rel="next"; results="false"; cursor="0:200:0"'})
            return self.reply(200, [issue(1), issue(2, status="weird"), issue(4, count=7)],
                              {"Link": '<x>; rel="previous"; results="false"; cursor="0:0:1", <x>; rel="next"; results="true"; cursor="0:100:0"'})
        if p == "/api/0/organizations/acme/projects/":
            return self.reply(200, [{"id": "1", "slug": "web", "name": "Web", "platform": "javascript", "isMember": True}, {"id": "2"}])
        if p.startswith("/api/0/organizations/acme/issues/"):
            iid = p[len("/api/0/organizations/acme/issues/"):-1]
            if iid == "999":
                return self.reply(404, {"detail": "missing"})
            if iid == "500":
                return self.reply(500, {"detail": "boom"})
            if self.command == "PUT":
                return self.reply(200, issue(iid, **{k: v for k, v in (body or {}).items() if k == "status"}))
            return self.reply(200, issue(iid))
        return self.reply(404, {"detail": "unknown " + p})

    do_GET = do_PUT = handle_any


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {"auth": [call("sentry.authStatus"), LOG[-1]["auth"]]}
    first = call("sentry.listIssues", project="web", limit=500)
    out["list"] = [first, LOG[-1]["q"]]
    second = call("sentry.listIssues", status="all", query=" err ", nextToken=first["nextToken"])
    out["list2"] = [second, LOG[-1]["q"]]
    out["search"] = [call("sentry.searchIssues", query="TypeError")["issues"][0]["id"], LOG[-1]["q"]]
    out["projects"] = [call("sentry.listProjects", limit=5), LOG[-1]["q"]]
    out["get"] = [call("sentry.getIssue", id="42")["id"], call("sentry.getIssue", shortId="WEB-7")["id"], LOG[-1]["q"],
                  call("sentry.getIssue", id="WEB-404"), call("sentry.getIssue", id="999"), call("sentry.getIssue", id="500"),
                  call("sentry.getIssue", id="1/../../projects")]
    out["encoded"] = LOG[-1]["raw"]
    out["mutate"] = [call("sentry.resolveIssue", id="5")["status"], LOG[-1]["body"], LOG[-1]["m"],
                     call("sentry.ignoreIssue", id="5")["status"], LOG[-1]["body"],
                     call("sentry.assignIssue", id="5", assignedTo="ann")["id"], LOG[-1]["body"],
                     call("sentry.assignIssue", id="5")["id"], LOG[-1]["body"]]
    out["errors"] = [call("sentry.listIssues", status="open"), call("sentry.searchIssues"), call("sentry.getIssue"),
                     call("sentry.resolveIssue", id=" "), call("sentry.assignIssue")]
    STATE["auth"] = 401
    out["unauthorized"] = [call("sentry.authStatus"), call("sentry.listProjects")]
    print(json.dumps(out))
    srv.shutdown()


if __name__ == "__main__":
    main()
