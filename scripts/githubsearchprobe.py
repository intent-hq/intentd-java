#!/usr/bin/env python3
"""github.pulls.search (repo scope with extras, involvement, free text, the plain listing, an
org scope) and github.issues.search against the loopback GitHub stub of githubprobe.py, with
the unsearchable-repo retry and the bugs note #43 fix (state "all" searches every state).
Args: sock, stub port, expected token."""
import json
import os
import sys
import threading
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402

BASE_ROUTE = githubprobe.route


def route(method, path, q, body):
    if path == "/search/issues":
        query = q["q"]
        if "repo:o/secret" in query:
            return 422, {"message": "Validation Failed", "errors": [
                {"message": "The listed users and repositories cannot be searched either because the resources do not exist or you do not have permission to view them."}]}, {}
        if "user:acme" in query:
            if "broken" in query:
                return 200, {"incomplete_results": True, "items": []}, {}
            if "evil" in query:
                return 200, {"items": [githubprobe.pull(3, html_url="https://github.com/other/x/pull/3")]}, {}
            return 200, {"incomplete_results": False, "items": [
                githubprobe.pull(1, html_url="https://github.com/Acme/web/pull/1")]}, {}
        if query.startswith("is:issue"):
            return 200, {"items": [githubprobe.issue(4, html_url="https://github.com/o/r2/issues/4"),
                                   githubprobe.issue(5, pull_request={})]}, {}
        return 200, {"items": [githubprobe.pull(1),
                               githubprobe.pull(2, html_url="https://github.com/O/R2/pull/2"),
                               githubprobe.pull(3, html_url="https://github.com/z/y/pull/3")]}, {}
    if path == "/repos/o/secret":
        return 404, {"message": "Not Found"}, {}
    if path == "/repos/o/r2":
        return 200, githubprobe.repo("r2"), {}
    return BASE_ROUTE(method, path, q, body)


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log = githubprobe.LOG
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    slim = lambda r: [[x["number"], x["owner"], x["repo"], x["state"]] for x in r["pulls"]] + [r["nextToken"]] if isinstance(r, dict) else r
    out = {}
    r = call("github.pulls.search", owner="o", repo="r", filter="review-requested", query='fix  "a" OR b:c',
             repos=[{"owner": "O", "repo": "R"}, {"owner": "o", "repo": "r2"}], perPage=3)
    out["scoped"] = [slim(r), log[-1]["q"]]
    r = call("github.pulls.search", owner="o", repo="r", filter="created", state="all")
    out["allState"] = [slim(r), log[-1]["q"]["q"]]
    r = call("github.pulls.search", owner="o", repo="r", state="closed", query="x")
    out["closed"] = log[-1]["q"]["q"]
    log.clear()
    r = call("github.pulls.search", owner="o", repo="r", query="q", repos=[{"owner": "o", "repo": "secret"}, {"owner": "o", "repo": "r2"}])
    out["retry"] = [slim(r), [[e["p"], e["q"].get("q")] for e in log]]
    r = call("github.pulls.search", owner="o", repo="r", limit=2)
    out["plain"] = [slim(r), log[-1]["p"], log[-1]["q"]]
    out["org"] = [slim(call("github.pulls.search", org="acme", filter="involves")), log[-1]["q"]["q"],
                  call("github.pulls.search", org="acme", query="broken"),
                  call("github.pulls.search", org="acme", query="evil"),
                  call("github.pulls.search", org="acme", repo="r"),
                  call("github.pulls.search", org="a/b")]
    out["errors"] = [call("github.pulls.search", owner="o", repo="r", filter="mine"),
                     call("github.pulls.search", owner="o", repo="r", state="draft"),
                     call("github.pulls.search", owner="o", repo="r", repos="o/x"),
                     call("github.pulls.search", owner="o", repo="r", repos=[{"owner": "o"}]),
                     call("github.pulls.search", owner="o", repo="r", repos=[{"owner": "o", "repo": f"r{i}"} for i in range(6)]),
                     call("github.pulls.search", repo="r")]
    r = call("github.issues.search", owner="o", repo="r", query="crash", state="closed", repos=[{"owner": "o", "repo": "r2"}])
    out["issues"] = [r, log[-1]["q"]["q"]]
    r = call("github.issues.search", owner="o", repo="r")
    out["issuesPlain"] = [[i["number"] for i in r["issues"]], log[-1]["p"], log[-1]["q"]]
    out["issueErrors"] = [call("github.issues.search", owner="o", repo="r", filter="review-requested"),
                          call("github.issues.search", owner="o", repo="r", state="merged")]
    print(json.dumps(out).replace(sys.argv[3], "TOKEN"))
    srv.shutdown()


if __name__ == "__main__":
    main()
