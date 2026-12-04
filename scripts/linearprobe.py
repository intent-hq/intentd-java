#!/usr/bin/env python3
"""linear.* against a loopback Linear GraphQL stub (the daemon runs with
INTENTD_TEST_LINEAR_API_URL and LINEAR_API_KEY=lin_api_...): auth status, issue listing with the
filter and cursor, search, get by id and by KEY-n, viewer, the four listings, create and update
inputs, and the error mapping (GraphQL error, 401, not found) and param errors.
Args: sock, stub port."""
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

LOG = []
STATE = {"auth": 200}


def issue(n, **kw):
    i = {"id": f"id-{n}", "identifier": f"ENG-{n}", "title": f"Issue {n}", "description": None, "url": f"https://linear.app/x/issue/ENG-{n}",
         "priority": 2, "createdAt": "c", "updatedAt": "u", "team": {"key": "ENG", "name": "Engineering"}, "state": {"name": "Todo"},
         "assignee": None, "creator": {"name": "Ann"}, "project": None, "labels": {"nodes": [{"name": "bug"}, {}]}}
    i.update(kw)
    return i


def answer(q, v):
    if "viewer { id name email }" in q:
        return {"data": {"viewer": {"id": "u1", "name": None, "email": "ann@x.io"}}}
    if "query Issues(" in q:
        if v.get("after") == "CUR":
            return {"data": {"issues": {"nodes": [issue(3)], "pageInfo": {"endCursor": "END", "hasNextPage": False}}}}
        return {"data": {"issues": {"nodes": [issue(1), issue(2, assignee={"name": "Bo"})], "pageInfo": {"endCursor": "CUR", "hasNextPage": True}}}}
    if "query Search(" in q:
        if v["term"] == "boom":
            return {"errors": [{"message": "Search is down"}]}
        return {"data": {"searchIssues": {"nodes": [issue(9)], "pageInfo": {"endCursor": "X", "hasNextPage": False}}}}
    if "query IssueByKey(" in q:
        return {"data": {"issues": {"nodes": [issue(v["number"])] if v["key"] == "ENG" else []}}}
    if "query Issue(" in q:
        return {"data": {"issue": issue(4, id=v["id"]) if v["id"] == "abc" else None}}
    if "viewer { id name displayName" in q:
        return {"data": {"viewer": {"id": "u1", "name": "Ann", "displayName": "ann", "email": None, "avatarUrl": "https://a"}}}
    if "query Teams(" in q:
        return {"data": {"teams": {"nodes": [{"id": "t1", "key": "ENG", "name": "Engineering", "description": None}, {}]}}}
    if "query WorkflowStates(" in q:
        return {"data": {"workflowStates": {"nodes": [{"id": "s1", "name": "Todo", "type": "unstarted", "color": "#fff"}]}}}
    if "query Projects(" in q:
        return {"data": {"projects": {"nodes": [{"id": "p1", "name": "Apollo", "state": "started"}, {"id": "p2", "name": "B"}]}}}
    if "query Labels(" in q:
        return {"data": {"issueLabels": {"nodes": [{"id": "l1", "name": "bug", "color": "#f00"}]}}}
    if "mutation CreateIssue(" in q:
        return {"data": {"issueCreate": {"success": True, "issue": issue(10, title=v["input"]["title"])}}}
    if "mutation UpdateIssue(" in q:
        if v["id"] == "gone":
            return {"data": {"issueUpdate": {"success": False, "issue": None}}}
        return {"data": {"issueUpdate": {"success": True, "issue": issue(11, id=v["id"])}}}
    return {"data": None}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n))
        LOG.append({"auth": self.headers.get("Authorization"), "vars": body["variables"], "q": body["query"]})
        if STATE["auth"] != 200:
            self.send_response(STATE["auth"])
            self.end_headers()
            return
        data = json.dumps(answer(body["query"], body["variables"])).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    out = {"auth": call("linear.authStatus"), "header": LOG[-1]["auth"]}
    first = call("linear.listIssues", filter="team", limit=2)
    out["list"] = [first, LOG[-1]["vars"]]
    second = call("linear.listIssues", nextToken=first["nextToken"])
    out["list2"] = [second, LOG[-1]["vars"]]
    out["search"] = [call("linear.searchIssues", query="crash", limit=500), LOG[-1]["vars"], call("linear.searchIssues", query="boom")]
    out["get"] = [call("linear.getIssue", identifier="ENG-42")["identifier"], LOG[-1]["vars"], call("linear.getIssue", id="abc")["id"],
                  call("linear.getIssue", id="XY-1"), call("linear.getIssue", id="zzz")]
    out["viewer"] = call("linear.viewer")
    out["lists"] = [call("linear.listTeams", limit=-1), LOG[-1]["vars"], call("linear.listWorkflowStates", limit=3), LOG[-1]["vars"],
                    call("linear.listProjects", limit=500), LOG[-1]["vars"], call("linear.listLabels")]
    out["create"] = [call("linear.createIssue", title="New", teamId="t1", priority=1, labelIds=["l1"], workspaceId="ws-x")["title"],
                     LOG[-1]["vars"],
                     call("linear.createIssue", title=" ", teamId="t1"), call("linear.createIssue", title="x"),
                     call("linear.createIssue", title="x", teamId="t", priority="high")]
    out["update"] = [call("linear.updateIssue", issueId="id-5", stateId="s2")["id"], LOG[-1]["vars"],
                     call("linear.updateIssue", issueId="gone"), call("linear.updateIssue", title="x")]
    out["errors"] = [call("linear.listIssues", filter="mine"), call("linear.searchIssues"), call("linear.getIssue")]
    STATE["auth"] = 401
    out["unauthorized"] = [call("linear.authStatus"), call("linear.viewer")]
    print(json.dumps(out))
    srv.shutdown()


if __name__ == "__main__":
    main()
