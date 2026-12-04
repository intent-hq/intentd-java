#!/usr/bin/env python3
"""accept-changes create-pr and mergePR against the loopback GitHub stub (githubprobe.py):
create-pr opens a PR from the workspace branch (prTitle, prBody, targetBranch), saves the link
and emits pr:linked; a second create-pr reuses it; mergePR of another number leaves the active
PR open (bugs note #42); mergePR of the linked PR marks it merged with pr:updated; a refused
merge is a failed step. Args: sock, stub port, expected token, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from githubprobe import LOG, Handler  # noqa: E402


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def main():
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[4], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[4])
    git("init", "-q", "-b", "main", repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.com", cwd=repo)
    created = call("workspace.create", title="PR", repositoryPath=repo, skipWorktree=True,
                   repositoryOwner="o", repositoryName="r")["workspace"]
    ws, branch = created["id"], created["branch"]
    sub.call("events.subscribe", {"eventTypes": ["pr:linked", "pr:updated"], "workspaceId": ws})
    ex = lambda action, **p: call("accept-changes.execute", workspaceId=ws, action=action, **p)
    steps = lambda r: [[s["id"], s["status"], s.get("message"), s.get("error")] for s in r["steps"]]
    out = {"remote": [created.get("repositoryOwner"), created.get("repositoryName")]}
    LOG.clear()
    r = ex("create-pr", prTitle="My title", prBody="Body", targetBranch="dev")
    out["create"] = [r["success"], steps(r), r.get("result"), LOG[-1]["m"], LOG[-1]["p"], LOG[-1]["body"]]
    evs = sub.events(1.0)
    out["linked"] = [[e["event"]["type"], e["event"]["data"]] for e in evs]
    w = call("workspace.get", workspaceId=ws)["workspace"]
    out["workspace"] = [w.get("prNumber"), w.get("prUrl"), w.get("prStatus"), w.get("activePullRequest"), w.get("pullRequests")]
    n = len(LOG)
    r = ex("create-pr")
    out["reuse"] = [r["success"], r["result"], len(LOG) == n]
    r = call("accept-changes.mergePR", workspaceId=ws, prNumber=12)
    w = call("workspace.get", workspaceId=ws)["workspace"]
    out["mergeOther"] = [r["success"], steps(r), r["result"], w.get("prStatus"), w["activePullRequest"]["status"]]
    sub.events(0.5)
    r = call("accept-changes.mergePR", workspaceId=ws, prNumber=7, mergeMethod="squash", commitTitle="T", commitMessage="M")
    out["merge"] = [r["success"], steps(r), r["result"], LOG[-1]["body"]]
    evs = sub.events(1.0)
    out["updated"] = [[e["event"]["type"], e["event"]["data"]] for e in evs]
    w = call("workspace.get", workspaceId=ws)["workspace"]
    out["merged"] = [w.get("prStatus"), w["activePullRequest"]["status"], [p["status"] for p in w["pullRequests"]]]
    r = call("accept-changes.mergePR", workspaceId=ws, prNumber=99)
    out["refused"] = [r["success"], steps(r), r.get("error"), r.get("result")]
    print(json.dumps(out).replace(ws, "WS").replace(branch, "BRANCH"))
    srv.shutdown()


if __name__ == "__main__":
    main()
