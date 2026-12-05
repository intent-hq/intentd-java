#!/usr/bin/env python3
"""host.execStream on the home (intentd host_exec_stream.rs start_home_stream, node-link.md "Files and git on the home"
point 4) on loopback: orchestrator B's host.execStream for a homed workspace runs the command on machine A in the home
checkout (an exec-mode ptyOpen): its output arrives as host:exec:stdout and its end as one host:exec:exit with the exit
code; host.execStream.write feeds its stdin while eof is refused (home-exec-eof-unsupported); a cwd inside the
checkout is relative there; a cancel ends it on the machine (cancelled). Args: binary, scratch dir."""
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
        sub.call("events.subscribe", {"eventTypes": ["host:exec:stdout", "host:exec:stderr", "host:exec:exit"], "workspaceId": ws})
        sub.events(0.2)

        def run(request, wait=30):
            text, exit_data = b"", None
            end = time.time() + wait
            while time.time() < end and exit_data is None:
                for e in sub.events(0.3):
                    data = e["event"]["data"]
                    if data.get("requestId") != request:
                        continue
                    if e["event"]["type"] == "host:exec:exit":
                        exit_data = {k: v for k, v in data.items() if k != "requestId"}
                    else:
                        text += base64.b64decode(data["chunk"])
            return [text.decode(errors="replace").replace("\r", ""), exit_data]

        r = b("host.execStream", workspaceId=ws, command="/bin/sh", args=["-c", "pwd; cat sub/marker.txt; echo machine=$INTENTD_HOME_PROBE; exit 3"],
              env={"INTENTD_HOME_PROBE": "yes"}, requestId="hx-1")
        got = run(r["requestId"])
        lines = got[0].strip().splitlines()
        out["run"] = [lines[-2:], got[1]]
        # The working folder is machine A's home checkout, not B's repository or checkout.
        out["ranOnHome"] = bool(lines) and lines[0] not in (root, repo) and lines[0].startswith(os.path.join(scratch, "a"))
        r = b("host.execStream", workspaceId=ws, command="cat", requestId="hx-2")
        out["write"] = [b("host.execStream.write", requestId="hx-2", stdin="hello home\n"),
                        b("host.execStream.write", requestId="hx-2", eof=True)]
        time.sleep(1.0)
        out["cancel"] = b("host.execStream.cancel", requestId="hx-2")
        got = run("hx-2")
        out["echo"] = ["hello home" in got[0], got[1]]
        r = b("host.execStream", workspaceId=ws, command="/bin/pwd", cwd=os.path.join(root, "sub"), requestId="hx-3")
        got = run("hx-3")
        out["cwd"] = [got[0].strip().endswith("/sub"), got[1]]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
