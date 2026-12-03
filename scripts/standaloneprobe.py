#!/usr/bin/env python3
"""workspace.retire / unarchive of a standalone (direct) checkout. Args: sock, scratch dir. Prints one JSON line.

Expects INTENTD_WORKSPACES_DIR in the environment (the repository cache lives under it).
"""
import json
import os
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", *args], capture_output=True, text=True, check=True).stdout.strip()


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    root = os.path.realpath(os.environ["INTENTD_WORKSPACES_DIR"])
    origin = os.path.join(scratch, "acme", "gadget")
    subprocess.run(["git", "init", "-q", "-b", "main", origin], check=True)
    with open(os.path.join(origin, "a.txt"), "w") as h:
        h.write("v1\n")
    git(origin, "add", ".")
    git(origin, "commit", "-q", "-m", "v1")
    url = "file://" + origin
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    out = {}
    w = call("workspace.create", githubUrl=url, branch="s1")["workspace"]
    ws, wt = w["id"], w["worktreePath"]
    hide = lambda v: json.loads(json.dumps(v).replace(ws, "<ws>"))
    out["mode"] = [w.get("checkoutMode"), w["repositoryPath"] == wt, w.get("repositoryOwner")]
    # A file:// URL names no owner; the revive finds the cache slot by owner/name.
    call("workspace.update", workspaceId=ws, repositoryOwner="acme")
    with open(os.path.join(wt, "new.txt"), "w") as h:
        h.write("x\n")
    out["uncommitted"] = hide(call("workspace.retire", workspaceId=ws))
    git(wt, "add", "new.txt")
    git(wt, "commit", "-q", "-m", "local")
    out["unpushed"] = hide(call("workspace.retire", workspaceId=ws))
    git(wt, "push", "-q", "origin", "s1")
    with open(os.path.join(wt, "a.txt"), "w") as h:
        h.write("changed\n")
    git(wt, "stash", "-q")
    out["stash"] = hide(call("workspace.retire", workspaceId=ws))
    git(wt, "stash", "drop", "-q")
    retired = call("workspace.retire", workspaceId=ws)["workspace"]
    out["retired"] = [retired["status"], os.path.exists(wt), os.path.exists(os.path.dirname(wt))]
    revived = call("workspace.unarchive", workspaceId=ws)
    if isinstance(revived, list):
        out["revived"] = hide(revived)
        print(json.dumps(out))
        return
    revived = revived["workspace"]
    out["revived"] = [revived["status"], revived["branch"], revived.get("checkoutMode"), os.path.isdir(os.path.join(wt, ".git")),
                      git(wt, "remote", "get-url", "origin") == url, git(wt, "symbolic-ref", "--short", "HEAD"), os.path.exists(os.path.join(wt, "new.txt"))]
    # an evicted cache is cloned again from the recorded origin
    cache_root = os.path.join(root, ".repo-cache")
    call("workspace.retire", workspaceId=ws)
    shutil.rmtree(os.path.join(cache_root, "acme", "gadget"))
    os.makedirs(os.path.join(cache_root, ".evicted", "acme"), exist_ok=True)
    with open(os.path.join(cache_root, ".evicted", "acme", "gadget"), "w") as h:
        h.write(url + "\n")
    again = call("workspace.unarchive", workspaceId=ws)["workspace"]
    out["recloned"] = [again["status"], again["branch"], os.path.isdir(os.path.join(cache_root, "acme", "gadget", ".git"))]
    # no cache and no record: the revive is refused, the workspace stays retired
    call("workspace.retire", workspaceId=ws)
    shutil.rmtree(os.path.join(cache_root, "acme", "gadget"))
    os.remove(os.path.join(cache_root, ".evicted", "acme", "gadget"))
    out["noCache"] = [hide(call("workspace.unarchive", workspaceId=ws)), call("workspace.get", workspaceId=ws)["workspace"]["status"]]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
