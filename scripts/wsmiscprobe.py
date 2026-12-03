#!/usr/bin/env python3
"""system.capabilities, workspace.getAutoCommit / setAutoCommit, git.getConfig, workspace context and
UI context, workspace.getTokenUsage, workspace.localChanges and workspace.diskUsage.
Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(cwd, *args):
    subprocess.run(["git", "-c", "user.name=e2e", "-c", "user.email=e2e@example.com", *args], cwd=cwd, check=True,
                   capture_output=True)


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["workspace:context-changed", "workspace:updated"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    folder = os.path.realpath(tempfile.mkdtemp(dir=sys.argv[2]))
    git(folder, "init", "-q", "-b", "main")
    open(os.path.join(folder, "a.txt"), "w").write("a\n")
    git(folder, "add", "a.txt")
    git(folder, "commit", "-q", "-m", "one")
    created = call("workspace.create", title="Misc", repositoryPath=folder, branch="misc", skipBaseRefresh=True)["workspace"]
    ws = created["id"]
    worktree = created.get("worktreePath") or created.get("path")
    open(os.path.join(worktree, "b.txt"), "w").write("b\n")
    out = {"caps": call("system.capabilities")}
    out["autoCommit"] = [call("workspace.getAutoCommit", workspaceId=ws),
                         call("workspace.setAutoCommit", workspaceId=ws),
                         call("workspace.setAutoCommit", workspaceId=ws, enabled="no"),
                         call("workspace.setAutoCommit", workspaceId=ws, enabled=False),
                         call("workspace.getAutoCommit", workspaceId=ws),
                         call("workspace.getAutoCommit", workspaceId="nope")]
    cfg = call("git.getConfig", workspaceId=ws)
    out["gitConfig"] = "[core]" in cfg.get("config", "") if isinstance(cfg, dict) else cfg
    out["context"] = [call("workspace.getContext", workspaceId=ws),
                      call("workspace.updateContext", workspaceId=ws),
                      call("workspace.updateContext", workspaceId=ws, items={}),
                      call("workspace.updateContext", workspaceId=ws, items=[{"kind": "x"}]),
                      call("workspace.updateContext", workspaceId=ws, items=[{"id": " "}]),
                      call("workspace.updateContext", workspaceId=ws, items=[{"id": "a"}, {"id": "a"}]),
                      call("workspace.updateContext", workspaceId=ws, items=[{"id": "n1", "kind": "note", "z": 1}, {"kind": "file", "id": "f1"}]),
                      call("workspace.getContext", workspaceId=ws)]
    out["ui"] = [call("workspace.getUiContext", workspaceId=ws),
                 call("workspace.updateUiContext", workspaceId=ws),
                 call("workspace.updateUiContext", workspaceId=ws, uiContext={"tab": "notes"}),
                 call("workspace.getUiContext", workspaceId=ws)]
    out["tokenUsage"] = call("workspace.getTokenUsage", workspaceId=ws)
    lc = call("workspace.localChanges", workspaceId=ws)
    out["localChanges"] = lc
    first = call("workspace.diskUsage", workspaceId=ws)
    usage = None
    deadline = time.time() + 20
    while time.time() < deadline and usage is None:
        r = call("workspace.diskUsage", workspaceId=ws)
        if isinstance(r, dict) and "diskUsage" in r:
            usage = r
        else:
            time.sleep(0.2)
    out["diskUsage"] = {"first": first, "later": {"refreshing": usage["refreshing"], "bytesPositive": usage["diskUsage"]["bytes"] > 0,
                                                   "files": usage["diskUsage"]["fileCount"] > 0,
                                                   "keys": sorted(usage["diskUsage"])} if usage else None}
    events = []
    for e in sub.events(0.5):
        events.append([e["event"]["type"], sorted(e["event"]["data"].get("changes", {}).keys()) or len(e["event"]["data"].get("items", []))])
    out["events"] = events
    print(json.dumps(out).replace(worktree, "WORKTREE").replace(ws, "WS").replace(folder, "FOLDER"))


if __name__ == "__main__":
    main()
