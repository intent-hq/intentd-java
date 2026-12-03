#!/usr/bin/env python3
"""workspace.create progressId milestones and idempotencyKey replay. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    origin = os.path.join(scratch, "origin")
    subprocess.run(["git", "init", "-q", "-b", "main", origin], check=True)
    subprocess.run(["git", "-C", origin, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    repo = os.path.join(scratch, "clone")
    subprocess.run(["git", "clone", "-q", origin, repo], check=True)
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["git:clone:*", "workspace:created"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]

    def frames(pid):
        got = []
        for _ in range(20):
            got += [e["event"] for e in sub.events(0.3)]
            if any(f["type"] == "git:clone:done" and f["data"].get("progressId") == pid for f in got):
                break
        return [f for f in got if f["type"] == "workspace:created" or f["data"].get("progressId") == pid]

    def shape(fs, wsid):
        out = []
        for f in fs:
            d = dict(f["data"])
            if f["type"] == "workspace:created":
                out.append("workspace:created")
                continue
            d.pop("requestId", None)
            out.append([f["type"], f.get("workspaceId") == wsid, d])
        return out

    w = c.call("workspace.create", {"repositoryPath": repo, "branch": "p1", "baseRef": "main", "progressId": " pid-1 "})["result"]["workspace"]
    f1 = frames("pid-1")
    requests = {f["data"]["requestId"] for f in f1 if f["type"] != "workspace:created"}
    out = {"withRefresh": shape(f1, w["id"]), "oneRequest": len(requests) == 1}
    w2 = c.call("workspace.create", {"repositoryPath": repo, "branch": "p2", "skipBaseRefresh": True, "progressId": "pid-2"})["result"]["workspace"]
    out["noRefresh"] = shape(frames("pid-2"), w2["id"])
    fresh = os.path.join(scratch, "fresh")
    w3 = c.call("workspace.create", {"repositoryPath": fresh, "isNewRepo": True, "branch": "p3", "progressId": "pid-3"})["result"]["workspace"]
    out["direct"] = shape(frames("pid-3"), w3["id"])
    bad = err(c.call("workspace.create", {"repositoryPath": repo, "baseRef": "nope", "branch": "p4", "progressId": "pid-4"}))
    out["failed"] = [bad[1], [[f[0], f[2]] for f in shape(frames("pid-4"), None) if f != "workspace:created"]]
    early = err(c.call("workspace.create", {"parentWorkspaceId": "ghost", "progressId": "pid-5"}))
    out["failedEarly"] = [early[1], [[f[0], f[1], f[2]] for f in shape(frames("pid-5"), "") if f != "workspace:created"]]
    shaped = err(c.call("workspace.create", {"plainFolder": True, "branch": "x", "progressId": "pid-6"}))
    out["shapeNoEvents"] = [shaped[0], frames("pid-6")]
    k1 = c.call("workspace.create", {"repositoryPath": repo, "branch": "k1", "skipBaseRefresh": True, "idempotencyKey": "create-1"})["result"]
    k2 = c.call("workspace.create", {"repositoryPath": repo, "branch": "other", "skipBaseRefresh": True, "idempotencyKey": "create-1", "progressId": "pid-7"})["result"]
    listed = [x["id"] for x in c.call("workspace.list", {})["result"]["workspaces"]]
    out["idempotent"] = [k1 == k2, k2["workspace"]["branch"], listed.count(k1["workspace"]["id"]), [f for f in frames("pid-7") if f["type"] != "workspace:created"]]
    k3 = err(c.call("workspace.create", {"parentWorkspaceId": "ghost", "idempotencyKey": "create-2"}))
    k4 = c.call("workspace.create", {"repositoryPath": repo, "branch": "k4", "skipBaseRefresh": True, "idempotencyKey": "create-2"})["result"]
    out["failureNotStored"] = [k3[1], k4["workspace"]["branch"]]
    url = "file://" + origin
    hide = lambda v: json.loads(json.dumps(v).replace(scratch, "<scratch>").replace(os.path.realpath(os.environ["INTENTD_WORKSPACES_DIR"]), "<root>"))
    target = os.path.join(scratch, "cloned")
    g = c.call("workspace.create", {"githubUrl": url, "clonePath": target, "branch": "g1", "skipBaseRefresh": True, "progressId": "pid-g"})["result"]["workspace"]
    gf = [f for f in frames("pid-g") if f["type"] != "workspace:created"]
    out["githubClone"] = [hide({k: g.get(k) for k in ("repositoryPath", "repositoryName", "checkoutMode")}), os.path.isdir(os.path.join(target, ".git")),
                          [[f["data"]["phase"], f["data"]["percent"]] for f in gf if f["type"] == "git:clone:progress"][:2],
                          [f["data"]["message"] for f in gf if f["type"] == "git:clone:progress" and f["data"]["phase"] == "checkout"][-1:],
                          [f["data"]["ok"] for f in gf if f["type"] == "git:clone:done"]]
    s2 = c.call("workspace.create", {"githubUrl": url, "skipIsolation": True})["result"]["workspace"]
    out["defaultTarget"] = hide([s2["repositoryPath"], os.path.isdir(os.path.join(s2["repositoryPath"], ".git"))])
    out["cloneErrors"] = {
        "exists": hide(err(c.call("workspace.create", {"githubUrl": url, "clonePath": target}))),
        "badUrl": hide(err(c.call("workspace.create", {"githubUrl": "file://" + os.path.join(scratch, "missing"), "clonePath": os.path.join(scratch, "x")}))),
        "cache": err(c.call("workspace.create", {"githubUrl": url}))["workspace"]["checkoutMode"],
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
