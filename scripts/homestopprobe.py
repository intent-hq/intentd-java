#!/usr/bin/env python3
"""The home's final stop (node-link.md "Home final stop", nodeProtocol 19) on loopback: when orchestrator B archives
a homed workspace, it records a durable homeStop (reason retired) and sends it to machine A, which ends the home's
terminal, pushes home/head and home/wip once more (the uncommitted file lands in home/wip), removes the home checkout
and acks; the workspace no longer has a home. Deleting a homed workspace removes its checkout too. Args: binary,
scratch dir."""
import base64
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
    os.environ["SHELL"] = "/bin/sh"
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("stops\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
           fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        b0("workspace.create", title="Before", repositoryPath=repo)
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))

        def homed(title, key):
            created = b("workspace.create", title=title, repositoryPath=repo)["workspace"]
            ids[key] = created["id"]
            ids[key + "_HOME"] = created["home"]["homeId"]
            deadline = time.time() + 60
            while time.time() < deadline:
                setup = (b("workspace.get", workspaceId=created["id"])["workspace"].get("home") or {}).get("setup") or {}
                if setup.get("state") not in (None, "pending", "running"):
                    break
                time.sleep(0.3)
            found = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == created["home"]["homeId"]]
            return created["id"], (os.path.join(found[0], "checkout") if found else "")

        ws, home = homed("Archived", "WS")
        with open(os.path.join(home, "unsaved.txt"), "w") as f:
            f.write("not committed\n")
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["terminal:exit"]})
        sub.events(0.2)
        term = b("terminal.create", workspaceId=ws)["terminalId"]
        b("terminal.write", terminalId=term, data=base64.b64encode(b"echo ready\n").decode())
        time.sleep(0.5)
        b("workspace.archive", workspaceId=ws)
        deadline = time.time() + 30
        while time.time() < deadline and os.path.isdir(home):
            time.sleep(0.3)
        exited = any(e["event"]["data"].get("terminalId") == term for e in sub.events(1.0))
        wip = git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/wip" % ws, cwd=repo)
        out["archived"] = [os.path.isdir(home), exited, git("cat-file", "-p", "%s:unsaved.txt" % wip, cwd=repo) if wip else None,
                           "home" in (b("workspace.get", workspaceId=ws).get("workspace") or {})]
        ws2, home2 = homed("Deleted", "WS2")
        out["beforeDelete"] = os.path.isdir(home2)
        b("workspace.delete", workspaceId=ws2)
        deadline = time.time() + 30
        while time.time() < deadline and os.path.isdir(home2):
            time.sleep(0.3)
        out["deleted"] = os.path.isdir(home2)
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
