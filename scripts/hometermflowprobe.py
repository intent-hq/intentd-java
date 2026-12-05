#!/usr/bin/env python3
"""Home terminal flow control (node-link.md "Terminals on the home" rule 2) on loopback: a command terminal on
orchestrator B's home prints 10 MiB, more than the machine's 4 MiB window of unacknowledged output; every byte reaches
B in order (the buffer's endOffset is exactly 10 MiB and the tail is the last bytes written) and the terminal exits 0.
Args: binary, scratch dir."""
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

        size = 10 * 1024 * 1024
        flood = b("terminal.create", workspaceId=ws, command="head -c %d /dev/zero | tr '\\0' 'x'; printf END" % size)["terminalId"]
        code, buf = run(flood)
        deadline = time.time() + 60
        snap = b("terminal.getBuffer", terminalId=flood)
        while time.time() < deadline and int(snap["endOffset"]) < size + 3:
            time.sleep(0.5)
            snap = b("terminal.getBuffer", terminalId=flood)
        tail = base64.b64decode(snap["data"])[-8:].decode(errors="replace")
        out["flood"] = [code, int(snap["endOffset"]) == size + 3, tail]
        if os.environ.get("HTF_DEBUG"):
            print(snap["endOffset"], repr(base64.b64decode(snap["data"])[-200:]), file=sys.stderr)
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
