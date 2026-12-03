#!/usr/bin/env python3
"""workspace.create { plainFolder: true } over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    scratch = os.path.realpath(scratch)
    root = os.path.realpath(os.environ["INTENTD_WORKSPACES_DIR"])
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    hide = lambda v: json.loads(json.dumps(v).replace(scratch, "<scratch>").replace(root, "<root>").replace(os.path.dirname(root), "<rootParent>"))
    folder = os.path.join(scratch, "notes")
    os.makedirs(folder)
    with open(os.path.join(folder, "keep.txt"), "w") as h:
        h.write("mine")
    out = {}
    w = call("workspace.create", repositoryPath=folder + "/./", plainFolder=True, title="Plain")["workspace"]
    out["existing"] = {k: hide(w.get(k)) for k in ("plainFolder", "branch", "repositoryPath", "worktreePath", "path", "baseRef", "baseCommitSha")}
    out["fileWrite"] = call("file.write", workspaceId=w["id"], path="new.md", content="x")
    out["inFolder"] = os.path.exists(os.path.join(folder, "new.md"))
    out["retire"] = call("workspace.retire", workspaceId=w["id"])
    fresh = os.path.join(scratch, "fresh")
    w2 = call("workspace.create", repositoryPath=fresh, plainFolder=True)["workspace"]
    out["new"] = [hide(w2["repositoryPath"]), os.path.isdir(fresh), os.path.exists(os.path.join(fresh, ".git"))]
    out["delete"] = call("workspace.delete", workspaceId=w["id"])
    out["keptAfterDelete"] = sorted(os.listdir(folder))
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", repo], check=True)
    os.makedirs(os.path.join(repo, "sub"))
    with open(os.path.join(scratch, "file.txt"), "w") as h:
        h.write("f")
    pf = lambda **p: hide(err(c.call("workspace.create", {"plainFolder": True, **p})))
    out["errors"] = {
        "branch": pf(repositoryPath=folder, branch="b"),
        "githubUrl": pf(repositoryPath=folder, githubUrl="https://github.com/a/b"),
        "isNewRepo": pf(repositoryPath=folder, isNewRepo=True),
        "prLink": pf(repositoryPath=folder, contextLinks=[{"kind": "pr", "url": "https://github.com/a/b/pull/1"}]),
        "noPath": pf(),
        "blankPath": pf(repositoryPath=" "),
        "relative": pf(repositoryPath="rel/x"),
        "insideRepo": pf(repositoryPath=os.path.join(repo, "sub")),
        "insideRoot": pf(repositoryPath=os.path.join(root, "x")),
        "containsRoot": pf(repositoryPath=os.path.dirname(root)),
        "notADir": pf(repositoryPath=os.path.join(scratch, "file.txt")),
        "parentMissing": pf(repositoryPath=os.path.join(scratch, "no", "such")),
        "notBool": hide(err(c.call("workspace.create", {"plainFolder": "yes", "repositoryPath": folder}))),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
