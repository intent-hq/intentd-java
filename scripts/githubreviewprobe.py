#!/usr/bin/env python3
"""github.pulls.checks/reviews/files, listReviewComments, replyReviewComment, getReviewThreads
and resolve/unresolveThread (GraphQL) against the loopback GitHub stub of githubprobe.py.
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
HEAD = {"sha": "abc"}


def check(i, **kw):
    c = {"name": f"c{i}", "status": "completed", "conclusion": "success", "html_url": f"https://ci/{i}"}
    c.update(kw)
    return c


def route(method, path, q, body):
    if path == "/repos/o/r/pulls/7" and method == "GET":
        p = githubprobe.pull(7)
        p["head"] = {"ref": "feat", "sha": HEAD["sha"]}
        if q.get("bump"):
            pass
        return 200, p, {}
    if path == "/repos/o/r/pulls/6" and method == "GET":
        return 200, githubprobe.pull(6, head={"ref": "x", "sha": ""}), {}
    if path == "/repos/o/r/commits/abc/check-runs":
        return 200, {"total_count": 5, "check_runs": [
            check(1), check(2, status="in_progress", conclusion=None), check(3, conclusion="neutral"),
            check(4, conclusion="timed_out", html_url=None, details_url="https://d/4"),
            check(5, conclusion=None)]}, {}
    if path == "/repos/o/r/pulls/7/reviews":
        return 200, [{"id": 11, "user": {"login": "bob"}, "state": "APPROVED", "body": "ok",
                      "submitted_at": "s", "html_url": "https://r/11"},
                     {"id": 12, "user": None, "state": "DISMISSED", "body": None}], {}
    if path == "/repos/o/r/pulls/7/files":
        page = int(q.get("page", "1"))
        if page == 1:
            HEAD["sha"] = "abc"
            return 200, [{"filename": "a.txt", "status": "added", "additions": 1, "deletions": 0, "changes": 1,
                          "patch": "@@ -0,0 +1 @@\n+a", "blob_url": "https://b/a"},
                         {"filename": "b.png", "previous_filename": "old.png", "status": "renamed",
                          "additions": 0, "deletions": 0, "changes": 0}], {}
        HEAD["sha"] = "moved"
        return 200, [], {}
    if path == "/repos/o/r/pulls/7/comments" and method == "GET":
        return 200, [{"id": 21, "body": "nit", "path": "a.txt", "line": 3, "user": {"login": "bob"},
                      "created_at": "c", "updated_at": "u", "in_reply_to_id": None, "html_url": "https://c/21"},
                     {"id": 22}], {}
    if path == "/repos/o/r/pulls/7/comments" and method == "POST":
        return 201, {"id": 23, "body": body["body"], "path": "a.txt", "line": None, "user": {"login": "alice"},
                     "in_reply_to_id": body["in_reply_to"], "html_url": "https://c/23"}, {}
    if path == "/graphql":
        qy, v = body["query"], body["variables"]
        if "GetReviewThreads" in qy:
            if v["prNumber"] == 8:
                return 200, {"errors": [{"message": "Could not resolve to a PullRequest"}], "data": None}, {}
            if v["prNumber"] == 9:
                return 200, {"errors": [{"message": "API rate limit exceeded"}]}, {}
            if v["after"] is None:
                return 200, {"data": {"repository": {"pullRequest": {"reviewThreads": {
                    "pageInfo": {"hasNextPage": True, "endCursor": "CUR1"},
                    "nodes": [{"id": "T1", "isResolved": False, "comments": {"nodes": [
                        {"id": "C1", "body": "fix", "author": {"login": "bob"}, "path": "a.txt", "line": 2,
                         "createdAt": "c"}]}}]}}}}}, {}
            return 200, {"data": {"repository": {"pullRequest": {"reviewThreads": {
                "pageInfo": {"hasNextPage": False, "endCursor": "CUR2"},
                "nodes": [{"id": "T2", "isResolved": True, "comments": {"nodes": [{"author": None}]}}]}}}}}, {}
        if "resolveReviewThread" in qy and "unresolve" not in qy:
            return 200, {"data": {"resolveReviewThread": {"thread": {"id": v["id"], "isResolved": True}}}}, {}
        if "unresolveReviewThread" in qy:
            return 200, {"data": None}, {}
    return BASE_ROUTE(method, path, q, body)


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log = githubprobe.LOG
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    out["checks"] = [call("github.pulls.checks", owner="o", repo="r", number=7),
                     call("github.pulls.checks", owner="o", repo="r", number=6),
                     call("github.pulls.checks", owner="o", repo="r/x", number=7)]
    out["reviews"] = [call("github.pulls.reviews", owner="o", repo="r", number=7, perPage=2), log[-1]["q"]]
    log.clear()
    f1 = call("github.pulls.files", owner="o", repo="r", number=7, limit=2, expectedHeadSha="abc")
    out["files"] = [f1, [e["p"] for e in log],
                    call("github.pulls.files", owner="o", repo="r", number=7, expectedHeadSha="zzz"),
                    call("github.pulls.files", owner="o", repo="r", number=7, nextToken=f1["nextToken"])]
    HEAD["sha"] = "abc"
    out["comments"] = [call("github.listReviewComments", owner="o", repo="r", number=7, limit=2), log[-1]["q"],
                       call("github.replyReviewComment", owner="o", repo="r", number=7, commentId=21, body="done"),
                       log[-1]["body"],
                       call("github.replyReviewComment", owner="o", repo="r", number=7, body="x")]
    t1 = call("github.getReviewThreads", owner="o", repo="r", number=7, limit=1)
    v1 = log[-1]["body"]["variables"]
    t2 = call("github.getReviewThreads", owner="o", repo="r", number=7, nextToken=t1["nextToken"])
    v2 = log[-1]["body"]["variables"]
    out["threads"] = [t1, v1, t2, v2, log[-1]["p"],
                      call("github.getReviewThreads", owner="o", repo="r", number=8),
                      call("github.getReviewThreads", owner="o", repo="r", number=9)]
    out["resolve"] = [call("github.resolveThread", threadId="T1"), log[-1]["body"],
                      call("github.unresolveThread", threadId="T1"),
                      call("github.resolveThread")]
    print(json.dumps(out).replace(sys.argv[3], "TOKEN"))
    srv.shutdown()


if __name__ == "__main__":
    main()
