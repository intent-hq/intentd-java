#!/usr/bin/env python3
"""pr.refresh against the loopback GitHub stub of githubprobe.py: discovery links the newest
open PR whose head is the workspace branch in the repository owner's account (forks skipped),
a second refresh is unchanged, a status change updates, a merged PR relinks to a newer open PR
on the same branch, a head that moved elsewhere unlinks, and plain or repo-less workspaces skip.
Args: sock, stub port, expected token, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import githubprobe  # noqa: E402
from eventprobe import Conn  # noqa: E402

BASE_ROUTE = githubprobe.route
S = {"branch": "", "open": [], "detail": {}}


def pr(n, head, owner="o", **kw):
    p = githubprobe.pull(n, html_url=f"https://github.com/o/pr/pull/{n}", head={"ref": head, "sha": f"s{n}", "repo": {"owner": {"login": owner}}})
    p.update(kw)
    return p


def route(method, path, q, body):
    if path == "/repos/o/pr/pulls" and method == "GET":
        return 200, S["open"], {}
    if path.startswith("/repos/o/pr/pulls/") and method == "GET":
        n = int(path.rsplit("/", 1)[1])
        return 200, S["detail"].get(n, pr(n, "gone", state="closed")), {}
    return BASE_ROUTE(method, path, q, body)


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def main():
    githubprobe.route = route
    srv = ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), githubprobe.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[4], exist_ok=True)
    repo = tempfile.mkdtemp(dir=sys.argv[4])
    git("init", "-q", "-b", "main", repo)
    w = call("workspace.create", title="PR refresh", repositoryPath=repo, skipWorktree=True,
             repositoryOwner="o", repositoryName="pr")["workspace"]
    ws, branch = w["id"], w["branch"]
    sub.call("events.subscribe", {"eventTypes": ["pr:linked", "pr:updated", "pr:unlinked"], "workspaceId": ws})
    evs = lambda: [[e["event"]["type"], e["event"]["data"].get("prNumber"), e["event"]["data"].get("prStatus")] for e in sub.events(0.7)]
    slim = lambda r: [r["outcome"], r["prNumber"], r["prStatus"], [[p["number"], p["status"]] for p in r["pullRequests"]]] if isinstance(r, dict) else r
    out = {}
    S["open"] = [pr(10, branch), pr(11, branch, owner="fork"), pr(12, "other"), pr(9, branch)]
    S["detail"] = {10: pr(10, branch), 11: pr(11, branch, owner="fork")}
    out["link"] = [slim(call("pr.refresh", workspaceId=ws)), evs()]
    out["unchanged"] = [slim(call("pr.refresh", workspaceId=ws)), evs()]
    S["detail"][10] = pr(10, branch, draft=True)
    out["updated"] = [slim(call("pr.refresh", workspaceId=ws, automatic=True)), evs()]
    S["detail"][10] = pr(10, branch, state="closed", merged=True, merged_at="m")
    S["open"] = [pr(13, branch)]
    S["detail"][13] = pr(13, branch)
    out["relink"] = [slim(call("pr.refresh", workspaceId=ws)), evs()]
    S["detail"][13] = pr(13, "elsewhere")
    out["unlink"] = [slim(call("pr.refresh", workspaceId=ws)), evs()]
    S["open"] = []
    out["none"] = slim(call("pr.refresh", workspaceId=ws))
    plain = call("workspace.create", title="No repo", repositoryPath=tempfile.mkdtemp(dir=sys.argv[4]), skipWorktree=True)["workspace"]["id"]
    out["skipped"] = slim(call("pr.refresh", workspaceId=plain))
    out["errors"] = [call("pr.refresh"), call("pr.refresh", workspaceId="ws-none"),
                     call("pr.refresh", workspaceId=ws, automatic="yes")]
    print(json.dumps(out).replace(ws, "WS").replace(branch, "BRANCH"))
    srv.shutdown()


if __name__ == "__main__":
    main()
