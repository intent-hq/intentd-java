#!/usr/bin/env python3
"""ws.pr.snapshot from an agent (mock rule "wsapi-prsnap") against the loopback GitHub stub of
githubprobe.py: the full read (paged GraphQL check rollup with required checks and a
superseded duplicate, branch rules, reviews and the provider decision, review threads,
conversation comments, merge-queue ejection) and a degraded read (probe and thread GraphQL
fail: REST check runs, aggregate decision, REST review comments), plus the error texts.
Args: sock, stub port, expected token, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402

BASE_ROUTE = githubprobe.route


def run(name, status, conclusion=None, required=False, started="2026-01-01T00:00:00Z", url=None):
    return {"__typename": "CheckRun", "name": name, "status": status, "conclusion": conclusion,
            "startedAt": started, "detailsUrl": url, "isRequired": required}


def rollup_page(nodes, more, cursor, total):
    return {"pageInfo": {"hasNextPage": more, "endCursor": cursor}, "totalCount": total, "nodes": nodes}


def mr_data(after):
    if after is None:
        contexts = rollup_page([
            run("build", "COMPLETED", "SUCCESS", True, url="https://github.com/o/snap/actions/runs/5/job/100"),
            run("lint", "COMPLETED", "FAILURE", url="https://github.com/o/snap/actions/runs/5/job/101"),
            run("lint", "IN_PROGRESS", None, started="2026-01-01T00:05:00Z", url="https://github.com/o/snap/actions/runs/6/job/102"),
        ], True, "C1", 4)
    else:
        contexts = rollup_page([{"__typename": "StatusContext", "context": "ci/x", "state": "PENDING",
                                 "targetUrl": "https://ci/x", "isRequired": True}], False, "C2", 4)
    return {"data": {"repository": {"pullRequest": {
        "headRefOid": "h1", "mergeStateStatus": "BLOCKED", "isInMergeQueue": False, "mergeQueueEntry": None,
        "timelineItems": {"nodes": [{"createdAt": "2026-01-02T00:00:00Z", "reason": "FAILED_CHECKS"}]},
        "reviewDecision": "REVIEW_REQUIRED", "baseRefName": "main",
        "commits": {"nodes": [{"commit": {"oid": "h1", "committedDate": "2026-01-01T00:00:00Z",
                                          "statusCheckRollup": {"contexts": contexts}}}]}}}}}


def route(method, path, q, body):
    if path == "/graphql":
        v = body.get("variables") or {}
        if v.get("repo") == "snap":
            qy = body["query"]
            if v.get("prNumber") == 8:
                return 200, {"errors": [{"message": "Something went wrong"}]}, {}
            if "GetMergeRequirements" in qy:
                return 200, mr_data(v.get("checksCursor")), {}
            if "GetReviewThreads" in qy:
                return 200, {"data": {"repository": {"pullRequest": {"reviewThreads": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": [{"id": "T1", "isResolved": False, "comments": {"nodes": [{}, {}]}},
                              {"id": "T2", "isResolved": True, "comments": {"nodes": [{}]}}]}}}}}, {}
    if path == "/repos/o/snap/pulls/7" or path == "/repos/o/snap/pulls/8":
        n = int(path.rsplit("/", 1)[1])
        return 200, githubprobe.pull(n, html_url=f"https://github.com/o/snap/pull/{n}", mergeable=True,
                                     mergeable_state="blocked", head={"ref": "feat", "sha": "h1"},
                                     user={"login": "alice"}), {}
    if path == "/repos/o/snap/pulls/9":
        return 404, {"message": "Not Found"}, {}
    if path == "/repos/o/snap/rules/branches/main":
        return 200, [{"type": "pull_request", "parameters": {"required_approving_review_count": 2,
                                                             "required_review_thread_resolution": True}},
                     {"type": "required_status_checks", "parameters": {"required_status_checks": [{"context": "build"}]}}], {}
    if path in ("/repos/o/snap/pulls/7/reviews", "/repos/o/snap/pulls/8/reviews"):
        return 200, [{"id": 1, "user": {"login": "bob"}, "state": "APPROVED", "submitted_at": "2026-01-01T01:00:00Z", "commit_id": "h0"},
                     {"id": 2, "user": {"login": "carol"}, "state": "CHANGES_REQUESTED", "submitted_at": "2026-01-01T02:00:00Z", "commit_id": "h1"},
                     {"id": 3, "user": {"login": "carol"}, "state": "COMMENTED", "submitted_at": "2026-01-01T03:00:00Z"},
                     {"id": 4, "user": {"login": "alice"}, "state": "APPROVED", "submitted_at": "2026-01-01T04:00:00Z"}], {}
    if path in ("/repos/o/snap/issues/7/comments", "/repos/o/snap/issues/8/comments"):
        return 200, [{"id": 1}, {"id": 2}], {}
    if path == "/repos/o/snap/commits/h1/check-runs":
        return 200, {"check_runs": [{"name": "rest-check", "status": "completed", "conclusion": "skipped"}]}, {}
    if path == "/repos/o/snap/pulls/8/comments":
        return 200, [{"id": 1}, {"id": 2}, {"id": 3}], {}
    return BASE_ROUTE(method, path, q, body)


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    os.makedirs(sys.argv[4], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[4])
    git("init", "-q", "-b", "main", repo)
    ws = call("workspace.create", title="Snapshot", repositoryPath=repo, skipWorktree=True,
              repositoryOwner="o", repositoryName="snap")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Reader")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-prsnap now")
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(1)
    notes = call("note.list", workspaceId=ws)["notes"]
    nid = next((n["id"] for n in notes if n.get("title") == "pr snapshot result"), None)
    text = call("note.get", workspaceId=ws, noteId=nid)["note"]["content"] if nid else "missing"
    try:
        out = json.loads(text)
    except ValueError:
        out = {"raw": text[:3000]}
    print(json.dumps(out).replace(ws, "WS"))
    srv.shutdown()


if __name__ == "__main__":
    main()
