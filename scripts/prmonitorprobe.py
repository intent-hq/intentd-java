#!/usr/bin/env python3
"""The PR monitor against the loopback GitHub stub of githubprobe.py (GraphQL fails for this
repo, so the read is the REST path): ws.pr.monitor registers with a baseline and re-arms,
ws.pr.monitors lists, a second agent is refused (one monitor per PR per workspace), a change
(new approval, a failing check, a comment) flushed with prMonitor.flush {check} wakes the owner
with the change lines and the checklist, a merged PR completes the monitor with a terminal
wake, and prMonitor.cancel from the app notifies the owner. Mock rules wsapi-prmon-*.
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
S = {"reviews": [], "runs": [{"name": "build", "status": "completed", "conclusion": "success"}], "comments": 0,
     "state": {}}


def pull(n):
    st = S["state"].get(n, {})
    return githubprobe.pull(n, html_url=f"https://github.com/o/mon/pull/{n}", title=f"Monitored {n}", mergeable=True,
                            mergeable_state="clean", head={"ref": "feat", "sha": "abcdef0123456789"},
                            user={"login": "alice"}, **st)


def route(method, path, q, body):
    if path == "/graphql" and (body.get("variables") or {}).get("repo") == "mon":
        return 200, {"errors": [{"message": "Something went wrong"}]}, {}
    for n in (7, 8):
        base = f"/repos/o/mon/pulls/{n}"
        if path == base:
            return 200, pull(n), {}
        if path == base + "/reviews":
            return 200, S["reviews"], {}
        if path == f"/repos/o/mon/issues/{n}/comments":
            return 200, [{"id": i} for i in range(S["comments"])], {}
        if path == base + "/comments":
            return 200, [], {}
    if path == "/repos/o/mon/commits/abcdef0123456789/check-runs":
        return 200, {"check_runs": S["runs"]}, {}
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
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    os.makedirs(sys.argv[4], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[4])
    git("init", "-q", "-b", "main", repo)
    ws = call("workspace.create", title="Monitor", repositoryPath=repo, skipWorktree=True,
              repositoryOwner="o", repositoryName="mon")["workspace"]["id"]

    def turn(agent, content):
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
        deadline = time.time() + 90
        while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
            pass
        time.sleep(0.5)

    def note(title):
        notes = call("note.list", workspaceId=ws)["notes"]
        nid = next((n["id"] for n in notes if n.get("title") == title), None)
        return json.loads(call("note.get", workspaceId=ws, noteId=nid)["note"]["content"]) if nid else "missing"

    def wakes(agent):
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
        return ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in conv
                if m["role"] == "user" and "[PR monitor" in "".join(b.get("text", "") for b in m["contentBlocks"])]

    def wait_wakes(agent, n, timeout=30):
        end = time.time() + timeout
        while time.time() < end:
            w = wakes(agent)
            if len(w) >= n:
                return w
            time.sleep(0.5)
        return wakes(agent)

    owner = call("agent.create", workspaceId=ws, provider="mock", name="Owner")["agent"]["id"]
    other = call("agent.create", workspaceId=ws, provider="mock", name="Other")["agent"]["id"]
    out = {}
    turn(owner, "wsapi-prmon-own now")
    out["own"] = note("pr monitor own")
    turn(other, "wsapi-prmon-other now")
    out["other"] = note("pr monitor other")
    listed = call("prMonitor.list", workspaceId=ws)["monitors"]
    mid = listed[0]["monitorId"]
    out["list"] = [[m["repo"], m["prNumber"], m["state"], m["agentId"] == owner, m["title"], m["lastSnapshot"]["approvals"]]
                   for m in listed]
    # A change: a new approval, a failing check, a conversation comment.
    S["reviews"] = [{"id": 1, "user": {"login": "bob"}, "state": "APPROVED", "submitted_at": "2026-01-01T01:00:00Z",
                     "commit_id": "abcdef0123456789"}]
    S["runs"] = [{"name": "build", "status": "completed", "conclusion": "failure", "html_url": "https://ci/b"}]
    S["comments"] = 1
    out["flush"] = res(c.call("prMonitor.flush", {"workspaceId": ws, "monitorId": mid, "check": True}))
    w = wait_wakes(owner, 1)
    out["changeWake"] = w[0] if w else None
    m = call("prMonitor.list", workspaceId=ws)["monitors"][0]
    out["afterChange"] = [m["state"], m["hasPendingChanges"], m["lastSnapshot"]["checks"], m["lastSnapshot"]["approvals"]["have"]]
    out["quiet"] = res(c.call("prMonitor.flush", {"workspaceId": ws, "monitorId": mid}))
    # Merged: the monitor completes with a terminal wake.
    S["state"][7] = {"state": "closed", "merged": True, "merged_at": "2026-01-03T00:00:00Z"}
    out["merge"] = res(c.call("prMonitor.flush", {"workspaceId": ws, "monitorId": mid, "check": True}))
    w = wait_wakes(owner, 2)
    out["terminalWake"] = w[1] if len(w) > 1 else None
    out["completed"] = [m["state"] for m in call("prMonitor.list", workspaceId=ws)["monitors"] if m["monitorId"] == mid]
    turn(owner, "wsapi-prmon-eight now")
    out["eight"] = note("pr monitor eight")
    eight = next(m["monitorId"] for m in call("prMonitor.list", workspaceId=ws)["monitors"] if m["prNumber"] == 8)
    cancelled = res(c.call("prMonitor.cancel", {"workspaceId": ws, "monitorId": eight}))
    out["cancel"] = [cancelled["ok"], cancelled["monitor"]["state"]] if isinstance(cancelled, dict) else cancelled
    w = wait_wakes(owner, 3)
    out["cancelWake"] = w[2] if len(w) > 2 else None
    out["errors"] = [res(c.call("prMonitor.cancel", {"workspaceId": ws, "monitorId": eight})),
                     res(c.call("prMonitor.cancel", {"workspaceId": ws, "monitorId": "nope"})),
                     res(c.call("prMonitor.flush", {"workspaceId": ws})),
                     res(c.call("prMonitor.list", {}))]
    conv = call("agent.getConversation", agentId=owner, workspaceId=ws)["messages"]
    out["roles"] = [[m["role"], "".join(b.get("text", "") for b in m["contentBlocks"])[:60]] for m in conv]
    print(json.dumps(out).replace(ws, "WS").replace(owner, "OWNER").replace(other, "OTHER").replace(mid, "MID").replace(eight, "MID8"))
    srv.shutdown()


if __name__ == "__main__":
    main()
