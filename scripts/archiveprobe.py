#!/usr/bin/env python3
"""The repo config archiveScript on archive / delete over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git_repo(path, config):
    subprocess.run(["git", "init", "-q", "-b", "main", path], check=True)
    os.makedirs(os.path.join(path, ".intent"))
    with open(os.path.join(path, ".intent", "config.json"), "w") as h:
        json.dump(config, h)
    subprocess.run(["git", "-C", path, "add", "-A"], check=True)
    subprocess.run(["git", "-C", path, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "-m", "root"], check=True)


def wait_for(pred, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        v = pred()
        if v:
            return v
        time.sleep(0.1)
    return pred()


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    out = {}
    repo = os.path.join(scratch, "arepo")
    log = os.path.join(scratch, "archive.log")
    git_repo(repo, {"archiveScript": 'echo "$BRANCH_NAME $(basename $WORKTREE_PATH) $(basename $MAIN_CHECKOUT) $(basename $PWD)" >> ' + log + '; ls .intent | grep -c archive-'})
    read = lambda: open(log).read().splitlines() if os.path.exists(log) else []
    w = call("workspace.create", repositoryPath=repo, branch="arch-a", skipBaseRefresh=True)["workspace"]
    call("workspace.archive", workspaceId=w["id"])
    out["archive"] = wait_for(lambda: read())
    call("workspace.archive", workspaceId=w["id"])
    time.sleep(1.0)
    out["archiveAgain"] = len(read())
    call("workspace.unarchive", workspaceId=w["id"])
    call("workspace.archive", workspaceId=w["id"])
    out["afterUnarchive"] = wait_for(lambda: len(read()) == 2 and len(read()))
    out["noLeftovers"] = sorted(n for n in os.listdir(os.path.join(w["worktreePath"], ".intent")) if n.startswith("archive-"))
    w2 = call("workspace.create", repositoryPath=repo, branch="arch-del", skipBaseRefresh=True)["workspace"]
    call("workspace.delete", workspaceId=w2["id"], immediate=True)
    out["delete"] = wait_for(lambda: len(read()) == 3 and read()[-1])
    # a failing script is shown on the card
    frepo = os.path.join(scratch, "frepo")
    git_repo(frepo, {"archiveScript": "echo boom; exit 4"})
    f = call("workspace.create", repositoryPath=frepo, branch="arch-fail", skipBaseRefresh=True)["workspace"]
    call("workspace.archive", workspaceId=f["id"])
    out["failure"] = wait_for(lambda: call("workspace.get", workspaceId=f["id"])["workspace"].get("statusMessage"))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
