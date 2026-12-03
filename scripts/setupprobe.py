#!/usr/bin/env python3
"""The workspace.create setup stage and workspace.*SetupScript over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import base64
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git_repo(path, files):
    subprocess.run(["git", "init", "-q", "-b", "main", path], check=True)
    for name, text in files.items():
        full = os.path.join(path, name)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as h:
            h.write(text)
    subprocess.run(["git", "-C", path, "add", "-A"], check=True)
    subprocess.run(["git", "-C", path, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["workspace:setup:*", "terminal:*", "script:state"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    out = {}

    def events_until(ws, kind, timeout=10.0):
        got = []
        end = time.time() + timeout
        while time.time() < end:
            for e in sub.events(0.2):
                ev = e["event"]
                if ev.get("workspaceId") == ws:
                    got.append(ev)
            if any(e["type"] == kind for e in got):
                time.sleep(0.3)
                got += [e["event"] for e in sub.events(0.3) if e["event"].get("workspaceId") == ws]
                return got
        return got

    def summary(evs):
        rows = []
        for e in evs:
            if e["type"] in ("terminal:data", "terminal:exit"):
                continue
            d = dict(e["data"])
            d.pop("workspaceId", None)
            for k in ("terminalId",):
                if k in d:
                    d[k] = "pty-N"
            if e["type"] == "script:state":
                d = {"scriptId": d["scriptId"], "status": d["status"]}
            rows.append([e["type"], d])
        return rows

    def text(evs):
        raw = b"".join(base64.b64decode(e["data"]["chunk"]) for e in evs if e["type"] == "terminal:data")
        return re.sub(r"in \d+s", "in Ns", raw.decode().replace("\r", ""))

    # 1. explicit setupScript: runs in the Setup Script terminal with the env vars
    r1 = os.path.join(scratch, "s1")
    git_repo(r1, {"README": "x"})
    w1 = call("workspace.create", repositoryPath=r1, branch="setup-ok", skipBaseRefresh=True,
              setupScript='echo "main=$(basename $MAIN_CHECKOUT) branch=$BRANCH_NAME wt=$(basename $WORKTREE_PATH) src=$SOURCE_BRANCH"; ls -a .intent | grep -c setup-')["workspace"]
    ev = events_until(w1["id"], "workspace:setup:completed")
    out["explicit"] = [summary(ev), text(ev), [e["data"]["exitCode"] for e in ev if e["type"] == "terminal:exit"]]
    out["setupFileRemoved"] = [n for n in os.listdir(os.path.join(w1["worktreePath"], ".intent")) if n.startswith("setup-")]
    # 2. repo config setupScript that fails: exit code reported, no autoStart
    r2 = os.path.join(scratch, "s2")
    git_repo(r2, {".intent/config.json": json.dumps({"setupScript": "echo failing; exit 3", "scripts": [{"name": "svc", "command": "sleep 30", "mode": "service", "autoStart": True}]})})
    w2 = call("workspace.create", repositoryPath=r2, branch="setup-fail", skipBaseRefresh=True)["workspace"]
    ev = events_until(w2["id"], "workspace:setup:completed")
    time.sleep(0.5)
    out["failing"] = [summary(ev), text(ev), [e["data"]["exitCode"] for e in ev if e["type"] == "terminal:exit"], [s["runtime"]["status"] for s in call("script.list", workspaceId=w2["id"])["scripts"]]]
    # 3. no setup script: completed at once, autoStart services start
    r3 = os.path.join(scratch, "s3")
    git_repo(r3, {".intent/config.json": json.dumps({"scripts": [{"name": "svc", "command": "sleep 30", "mode": "service", "autoStart": True}, {"name": "manual", "command": "sleep 30", "mode": "service"}]})})
    w3 = call("workspace.create", repositoryPath=r3, branch="no-setup", skipBaseRefresh=True)["workspace"]
    ev = events_until(w3["id"], "workspace:setup:completed", 3)
    time.sleep(1.0)
    ev += [e["event"] for e in sub.events(0.5) if e["event"].get("workspaceId") == w3["id"]]
    out["none"] = [summary(ev)[:1], sorted([s["name"], s["runtime"]["status"]] for s in call("script.list", workspaceId=w3["id"])["scripts"])]
    for s in call("script.list", workspaceId=w3["id"])["scripts"]:
        call("script.stop", workspaceId=w3["id"], scriptId=s["id"])
    # 4. skipWorktree: no setup stage
    w4 = call("workspace.create", repositoryPath=r1, skipWorktree=True, setupScript="echo never")["workspace"]
    ev = events_until(w4["id"], "workspace:setup:completed", 3)
    out["skip"] = summary(ev)
    # 5. setup-script methods
    ws = w1["id"]
    hide = lambda v: json.loads(re.sub(r'"updatedAt": \d+', '"updatedAt": "<ms>"', json.dumps(v)))
    out["getEmpty"] = call("workspace.getSetupScript", workspaceId=ws)
    out["save"] = hide(call("workspace.saveSetupScript", workspaceId=ws, script="npm ci"))
    out["get"] = hide(call("workspace.getSetupScript", workspaceId=ws))
    out["config"] = call("repoConfig.get", workspaceId=ws)
    out["clear"] = [hide(call("workspace.saveSetupScript", workspaceId=ws, script="")), call("repoConfig.get", workspaceId=ws)]
    out["detectNone"] = call("workspace.detectProjectType", workspaceId=ws)
    for f in ["package.json", "Cargo.toml"]:
        open(os.path.join(w1["worktreePath"], f), "w").close()
    out["detect"] = call("workspace.detectProjectType", workspaceId=ws)
    out["generate"] = hide(call("workspace.generateSetupScript", workspaceId=ws))
    out["errors"] = {
        "getUnknown": call("workspace.getSetupScript", workspaceId="nope"),
        "noWorkspace": call("workspace.detectProjectType"),
        "noScript": call("workspace.saveSetupScript", workspaceId=ws),
        "badSetupType": call("workspace.create", repositoryPath=r1, branch="bad", setupScript=5),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
