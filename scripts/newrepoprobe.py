#!/usr/bin/env python3
"""workspace.create isNewRepo / name derivation and workspace.initializeRepository. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True).stdout.strip()


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    root = os.path.realpath(os.environ["INTENTD_WORKSPACES_DIR"])
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    hide = lambda v: json.loads(json.dumps(v).replace(scratch, "<scratch>").replace(root, "<root>"))
    pick = lambda w: hide({k: w.get(k) for k in ("checkoutMode", "worktreePath", "repositoryPath", "repositoryName", "repositoryOwner", "branch")})
    out = {}
    fresh = os.path.join(scratch, "fresh")
    w = call("workspace.create", repositoryPath=fresh, isNewRepo=True, branch="feature")["workspace"]
    out["fresh"] = [pick(w), w["baseCommitSha"] == git(fresh, "rev-parse", "HEAD"), git(fresh, "symbolic-ref", "--short", "HEAD"),
                    git(fresh, "log", "--format=%s|%an|%ae"), sorted(os.listdir(fresh)),
                    open(os.path.join(fresh, "README.md")).read()]
    mine = os.path.join(scratch, "mine")
    os.makedirs(mine)
    with open(os.path.join(mine, "README.md"), "w") as h:
        h.write("my readme\n")
    w2 = call("workspace.create", repositoryPath=mine, isNewRepo=True, branch="b2")["workspace"]
    out["keepsUserFiles"] = [open(os.path.join(mine, "README.md")).read(), os.path.exists(os.path.join(mine, ".gitignore")),
                             git(mine, "show", "--name-only", "--format=%s", "HEAD").splitlines(), w2["checkoutMode"]]
    w3 = call("workspace.create", repositoryPath=fresh, isNewRepo=True, branch="second")["workspace"]
    out["existingRepo"] = [git(fresh, "rev-list", "--count", "HEAD"), git(fresh, "symbolic-ref", "--short", "HEAD"), w3["checkoutMode"]]
    out["delete"] = [call("workspace.delete", workspaceId=w3["id"]), os.path.isdir(os.path.join(fresh, ".git")), sorted(os.listdir(fresh))]
    gh = os.path.join(scratch, "local-name")
    subprocess.run(["git", "init", "-q", "-b", "main", gh], check=True)
    subprocess.run(["git", "-C", gh, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    subprocess.run(["git", "-C", gh, "remote", "add", "origin", "git@github.com:Acme/Widget.git"], check=True)
    w4 = call("workspace.create", repositoryPath=gh, branch="named", skipBaseRefresh=True)["workspace"]
    w5 = call("workspace.create", repositoryPath=gh, branch="given", skipBaseRefresh=True, repositoryName="Other", repositoryOwner="")["workspace"]
    out["derived"] = [json.loads(json.dumps(pick(w4)).replace(w4["id"], "<id>")), os.path.basename(w4["worktreePath"]), w5["repositoryName"], w5.get("repositoryOwner")]
    plainish = os.path.join(scratch, "plain-name")
    os.makedirs(plainish)
    w6 = call("workspace.create", repositoryPath=plainish + "/", skipIsolation=True)["workspace"]
    w7 = call("workspace.create", repositoryPath=plainish, skipIsolation=True)["workspace"]
    out["basename"] = [w6.get("repositoryName"), w7.get("repositoryName")]
    init = os.path.join(scratch, "init")
    out["initializeRepository"] = [call("workspace.initializeRepository", path=init), git(init, "log", "--format=%s"),
                                   call("workspace.initializeRepository", path=init), git(init, "rev-list", "--count", "HEAD"),
                                   call("workspace.initializeRepository", path="rel/x"), call("workspace.initializeRepository")]
    out["errors"] = {
        "noPath": call("workspace.create", isNewRepo=True),
        "githubUrl": [x.split("\n")[0] if isinstance(x, str) else x for x in hide(call("workspace.create", githubUrl="file://" + os.path.join(scratch, "missing", "repo")))[:2]],
        "notBool": call("workspace.create", isNewRepo="yes", repositoryPath=fresh),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
