#!/usr/bin/env python3
"""repoConfig.* over the Unix socket on a throwaway repo. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "crepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "cfg", "skipBaseRefresh": True})["result"]["workspace"]
    wt = ws["worktreePath"]
    f = lambda m, **p: err(c.call(m, {"workspaceId": ws["id"], **p}))
    cfg = os.path.join(wt, ".intent", "config.json")
    out = {}
    out["before"] = [f("repoConfig.has"), f("repoConfig.get")]
    out["ensureDir"] = f("repoConfig.ensureDir")
    with open(os.path.join(wt, ".intent", ".gitignore")) as h:
        out["gitignore"] = h.read()
    out["hasAfterEnsure"] = f("repoConfig.has")
    out["save"] = f("repoConfig.save", config={
        "zeta": 1, "scripts": [{"mode": "service", "custom": True, "env": {"Z": "1", "A": "2"}, "command": "npm run dev", "name": "dev", "cwd": None}],
        "branchPrefix": "feat/", "alpha": {"b": 1, "a": 2}, "f": 927.7819145739209, "big": 2.5e20})
    with open(cfg) as h:
        out["file"] = h.read()
    out["merge"] = f("repoConfig.save", config={"branchPrefix": None, "instructions": "x", "zeta": None})
    out["get"] = f("repoConfig.get")
    out["has"] = f("repoConfig.has")
    with open(cfg, "w") as h:
        h.write('{"branchPrefix": 5, "runScript": "r"}')
    out["invalidFile"] = [f("repoConfig.get"), f("repoConfig.save", config={"setupScript": "s"})]
    out["errors"] = {
        "noWorkspace": err(c.call("repoConfig.get", {})),
        "noConfig": f("repoConfig.save"),
        "notObject": f("repoConfig.save", config=[]),
        "badType": f("repoConfig.save", config={"branchPrefix": 5}),
        "badString": f("repoConfig.save", config={"scripts": ["­\t"]}),
        "badFloat": f("repoConfig.save", config={"runScript": 1e21}),
        "missingField": f("repoConfig.save", config={"scripts": [{"name": "a"}]}),
        "badVariant": f("repoConfig.save", config={"scripts": [{"name": "a", "command": "c", "mode": "x"}]}),
        "unknownWs": err(c.call("repoConfig.has", {"workspaceId": "ghost"})),
        "unknownWsBadConfig": err(c.call("repoConfig.save", {"workspaceId": "ghost", "config": {"branchPrefix": 5}})),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
