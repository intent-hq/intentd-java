#!/usr/bin/env python3
"""rules.* over the Unix socket on a throwaway repo. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "rrepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "rules", "skipBaseRefresh": True})["result"]["workspace"]
    wt = ws["worktreePath"]
    out = {}
    out["empty"] = [call("rules.list"), call("rules.get", workspaceId="global", ruleType="base-system-prompt")]
    rev0 = call("settings.list")["revision"]
    up = call("rules.update", workspaceId="global", ruleType="base-system-prompt", content="Be brief.")
    out["update"] = {"keys": list(up), "rules": [{k: v for k, v in r.items() if k != "updatedAt"} for r in up["rules"]["rules"]],
                     "workspaceId": up["rules"].get("workspaceId"), "updatedAt": up["rules"]["rules"][0]["updatedAt"] > 1_600_000_000_000}
    out["revisionBumped"] = call("settings.list")["revision"] == rev0 + 1
    call("rules.update", workspaceId="global", ruleType="base-system-prompt", content="Be brief.", enabled=False)
    g = call("rules.get", workspaceId="x", ruleType="base-system-prompt")
    out["keepsDisabled"] = [g["enabled"], call("rules.update", workspaceId="global", ruleType="base-system-prompt", content="Again")["rules"]["rules"][0]["enabled"]]
    call("rules.update", workspaceId="global", ruleType="blank", content="  \n")
    out["cjk"] = call("rules.update", workspaceId="global", ruleType="cjk", content="日" * 30000)["rules"]["rules"][-1]["ruleType"]
    with open(os.path.join(wt, "CLAUDE.md"), "w") as h:
        h.write("claude rules\n")
    with open(os.path.join(wt, "AGENTS.md"), "w") as h:
        h.write("x" * 500_000)
    os.makedirs(os.path.join(wt, ".intent", "rules", "dir.md"))
    for name, data in [("b.md", b"b"), ("a.md", b"a"), (".md", b"hidden"), ("notes.txt", b"t"), ("bad.md", b"\xff")]:
        with open(os.path.join(wt, ".intent", "rules", name), "wb") as h:
            h.write(data)
    lw = call("rules.list", workspaceId=ws["id"])
    out["workspaceList"] = {"workspaceId": lw["rules"]["workspaceId"] == ws["id"], "nextToken": lw["nextToken"],
                            "rows": [[r["ruleType"], r["source"], r.get("path", "").replace(wt, "<wt>"), r.get("content", "")[:20], r.get("contentOmitted"), r.get("contentBytes"), list(r)] for r in lw["rules"]["rules"]]}
    p1 = call("rules.list", limit=1)
    p2 = call("rules.list", limit=1.9, nextToken=p1["nextToken"])
    p3 = call("rules.list", limit=0, nextToken=p2["nextToken"])
    out["paging"] = [p1["nextToken"], [r["ruleType"] for r in p1["rules"]["rules"]], p2["nextToken"], [r["ruleType"] for r in p2["rules"]["rules"]], p3["nextToken"], [r["ruleType"] for r in p3["rules"]["rules"]]]
    out["errors"] = {
        "badToken": call("rules.list", nextToken="nope"),
        "otherScope": call("rules.list", workspaceId=ws["id"], nextToken=p1["nextToken"])[1].replace(ws["id"], "<ws>"),
        "noWorkspace": call("rules.get", ruleType="x"),
        "noRuleType": call("rules.get", workspaceId="global"),
        "noContent": call("rules.update", workspaceId="global", ruleType="x"),
        "blankType": call("rules.update", workspaceId="global", ruleType="  ", content="x"),
        "tooLong": call("rules.update", workspaceId="global", ruleType="x", content="a" * 50_001),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
