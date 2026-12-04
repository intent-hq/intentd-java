#!/usr/bin/env python3
"""Terminals on the home (node-link.md "Terminals on the home", nodeProtocol 19) on loopback: orchestrator B's
terminal.create for a homed workspace opens a PTY on machine A in the home checkout (ptyOpen); input, output (numbered
ptyOutput, acknowledged), the exit (ptyExited) and the buffer stay on B; a command terminal runs its command there; a
cwd outside the workspace checkout is refused. Args: binary, scratch dir."""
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
    os.makedirs(os.path.join(repo, "sub"))
    with open(os.path.join(repo, "sub", "marker.txt"), "w") as f:
        f.write("in sub\n")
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
        created = b("workspace.create", title="Homed", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        ids["HOME"] = created["home"]["homeId"]
        deadline = time.time() + 60
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        root = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath") or repo
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["terminal:exit"]})
        sub.events(0.2)

        def run(terminal, keys=None):
            if keys:
                b("terminal.write", terminalId=terminal, data=base64.b64encode(keys.encode()).decode())
            deadline = time.time() + 30
            code = "none"
            while time.time() < deadline and code == "none":
                for e in sub.events(0.5):
                    if e["event"]["data"].get("terminalId") == terminal:
                        code = e["event"]["data"].get("exitCode")
            buf = base64.b64decode(b("terminal.getBuffer", terminalId=terminal)["data"]).decode(errors="replace")
            return code, buf

        shell = b("terminal.create", workspaceId=ws, cols=100, rows=30)["terminalId"]
        code, buf = run(shell, "cd sub && pwd && cat marker.txt && echo hello-from-home; exit 3\n")
        found = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME"]]
        home = os.path.realpath(os.path.join(found[0], "checkout")) if found else ""
        out["shell"] = [code, (home + "/sub") in buf, "in sub" in buf, "hello-from-home" in buf]
        cmd = b("terminal.create", workspaceId=ws, command="echo direct-$((40+2))", cwd=os.path.join(root, "sub"))["terminalId"]
        code, buf = run(cmd)
        out["command"] = [code, "direct-42" in buf]
        out["outside"] = b("terminal.create", workspaceId=ws, cwd="/etc")
        listed = b("terminal.list", workspaceId=ws)
        out["listed"] = isinstance(listed, (list, dict))
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
