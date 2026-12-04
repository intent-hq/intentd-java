#!/usr/bin/env python3
"""File and git events of a home (node-link.md "File and git events of a home", nodeProtocol 19) on loopback:
orchestrator B's workspace has its home on machine A. B's subscribers get the home's events for B's workspace: a
changes:git-status once the home is open, and again when the home checkout changes (a home-call write, or a file
written on A directly, as a terminal would); a git.agentCommit home call gives git:commit with the commit and its
files. No event carries A's absolute paths. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("home events\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.invalid", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        for name, sock, key in (("Machine A", sa, "A"),):
            m = lambda meth, **p: res(Conn(sock).call(meth, p))
            mint = m("executor.mint", backendId=info["backendId"], backendName="Backend B")
            ids[key] = mint["machine"]["daemonId"]
            b0("remoteMachines.add", machineId=ids[key], name=name, hosts=["127.0.0.1"], port=m("system.status")["port"],
               fingerprint=m("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        first = b0("workspace.create", title="Before", repositoryPath=repo)["workspace"]["id"]
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["changes:git-status", "git:commit", "file:changed", "file:created", "file:deleted"]})
        sub.events(0.2)
        created = b("workspace.create", title="Events", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        ids["HOME"] = created["home"]["homeId"]
        seen = []

        def collect(secs, until=None):
            deadline = time.time() + secs
            while time.time() < deadline:
                for e in sub.events(0.5):
                    ev = e["event"]
                    if ev.get("workspaceId") == ws:
                        seen.append(ev)
                if until and until():
                    return

        def statuses():
            return [e["data"].get("status") or {} for e in seen if e["type"] == "changes:git-status"]

        def paths(st):
            return sorted({f.get("path") for k in ("staged", "unstaged", "untracked", "files") for f in (st.get(k) or []) if isinstance(f, dict)})
        collect(30, lambda: statuses())
        out["opened"] = [bool(statuses()), all(e["data"].get("workspaceId") == ws for e in seen)]
        b("file.write", workspaceId=ws, path="notes/a.txt", content="from the app\n")
        collect(15, lambda: any("a.txt" in json.dumps(s) for s in statuses()))
        out["afterWrite"] = any("notes/a.txt" in json.dumps(s) or "notes/" in json.dumps(s) for s in statuses())
        home_dir = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME"]]
        checkout = os.path.join(home_dir[0], "checkout") if home_dir else None
        if checkout:
            with open(os.path.join(checkout, "terminal.txt"), "w") as f:
                f.write("written on A\n")
        collect(15, lambda: any("terminal.txt" in json.dumps(s) for s in statuses()))
        out["afterTerminal"] = any("terminal.txt" in json.dumps(s) for s in statuses())
        b("git.stage", workspaceId=ws, paths=["notes/a.txt"])
        b("git.agentCommit", workspaceId=ws, message="from the app", userRequested=True)
        collect(15, lambda: any(e["type"] == "git:commit" for e in seen))
        commits = [e["data"] for e in seen if e["type"] == "git:commit"]
        out["commit"] = [bool(commits), commits[0].get("message") if commits else None, commits[0].get("files") if commits else None,
                         len((commits[0].get("commit") or "")) == 40 if commits else None]
        text = json.dumps(seen)
        out["noMachinePaths"] = da not in text and os.path.realpath(da) not in text
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
