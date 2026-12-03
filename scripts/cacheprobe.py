#!/usr/bin/env python3
"""workspace.create githubUrl through the repository cache, and repo.warmCache. Args: sock, scratch dir.

Expects INTENTD_CACHE_FRESH_TTL_SECS=0 in the daemon's environment, so every create refreshes the cache.
Prints one JSON line.
"""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", *args], capture_output=True, text=True, check=True).stdout.strip()


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    root = os.path.realpath(os.environ["INTENTD_WORKSPACES_DIR"])
    sub = os.path.join(scratch, "libs", "sub")
    subprocess.run(["git", "init", "-q", "-b", "main", sub], check=True)
    with open(os.path.join(sub, "lib.txt"), "w") as h:
        h.write("lib\n")
    git(sub, "add", ".")
    git(sub, "commit", "-q", "-m", "lib")
    origin = os.path.join(scratch, "acme", "widget")
    subprocess.run(["git", "init", "-q", "-b", "main", origin], check=True)
    with open(os.path.join(origin, "app.txt"), "w") as h:
        h.write("v1\n")
    git(origin, "add", ".")
    git(origin, "-c", "protocol.file.allow=always", "submodule", "add", "-q", "file://" + sub, "vendor/sub")
    git(origin, "commit", "-q", "-m", "v1")
    url = "file://" + origin
    c = Conn(sock)
    events = Conn(sock)
    events.call("events.subscribe", {"eventTypes": ["git:clone:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    hide = lambda v: json.loads(json.dumps(v).replace(scratch, "<scratch>").replace(root, "<root>"))

    def frames(pid):
        got = []
        for _ in range(30):
            got += [e["event"]["data"] for e in events.events(0.3)]
            if any("ok" in f and f.get("progressId") == pid for f in got):
                break
        return [f for f in got if f.get("progressId") == pid]

    out = {}
    w = c.call("workspace.create", {"githubUrl": url, "branch": "c1", "progressId": "cache-1"})["result"]["workspace"]
    wt = w["worktreePath"]
    f1 = frames("cache-1")
    out["first"] = [hide({k: w.get(k) for k in ("checkoutMode", "repositoryName", "repositoryOwner")}),
                    hide(wt.replace(w["id"], "<id>")), hide(w["repositoryPath"].replace(w["id"], "<id>")),
                    os.path.isdir(os.path.join(root, ".repo-cache", "acme", "widget", ".git")),
                    git(wt, "symbolic-ref", "--short", "HEAD"), git(wt, "remote", "get-url", "origin") == url,
                    open(os.path.join(wt, "vendor", "sub", "lib.txt")).read(),
                    w["baseCommitSha"] == git(origin, "rev-parse", "HEAD")]
    out["firstMilestones"] = [[f["phase"], f["percent"], f["message"]] for f in f1 if "phase" in f and f["phase"] not in ("receiving", "resolving", "counting", "compressing", "submodules")]
    out["firstDone"] = [f["ok"] for f in f1 if "ok" in f]
    with open(os.path.join(origin, "app.txt"), "w") as h:
        h.write("v2\n")
    git(origin, "commit", "-q", "-am", "v2")
    w2 = c.call("workspace.create", {"githubUrl": url, "branch": "c2", "progressId": "cache-2"})["result"]["workspace"]
    f2 = frames("cache-2")
    out["refreshed"] = [open(os.path.join(w2["worktreePath"], "app.txt")).read(), w2["checkoutMode"],
                        [f["message"] for f in f2 if f.get("phase") in ("cache", "submodules") and "Cloning" not in f["message"]
                         # git prints object progress only when it takes long enough
                         and not f["message"].startswith(("Counting objects", "Compressing objects"))]]
    deleted = c.call("workspace.delete", {"workspaceId": w["id"]})["result"]
    for _ in range(30):
        if not os.path.exists(wt):
            break
        time.sleep(0.2)
    out["delete"] = [deleted, os.path.exists(wt),
                     os.path.isdir(os.path.join(root, ".repo-cache", "acme", "widget"))]
    bad = err(c.call("workspace.create", {"githubUrl": "file://" + os.path.join(scratch, "none", "repo")}))
    out["failed"] = hide([bad[0], bad[1].split("\n")[0], bad[2]["code"], os.path.exists(os.path.join(root, ".repo-cache", "none", "repo"))])
    warm = c.call("repo.warmCache", {"githubUrl": url})["result"]
    time.sleep(1.5)
    out["warm"] = [warm, c.call("repo.warmCache", {"githubUrl": url})["result"]]
    time.sleep(1.5)
    out["warmErrors"] = [err(c.call("repo.warmCache", {"githubUrl": "nope"})), err(c.call("repo.warmCache", {"githubUrl": "https://github.com/-x/y"})),
                         err(c.call("repo.warmCache", {}))]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
