#!/usr/bin/env python3
"""Home runs of saved scripts (node-link.md "Home runs and setup", nodeProtocol 19) on loopback: orchestrator B's
workspace has its home on machine A, and its repository declares saved scripts in .intent/config.json. The autoStart
script starts once the home checkout's setup finishes and runs on A, in the home checkout (scriptStart with
workspaceId + homeId), not on B; script.start of a service runs there too, its output reaches B's script.output, and
script.stop ends it on A. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


MARK = "homerun%d" % os.getpid()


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
        f.write("home runs\n")
    os.makedirs(os.path.join(repo, ".intent"), exist_ok=True)
    with open(os.path.join(repo, ".intent", "config.json"), "w") as f:
        f.write(json.dumps({"scripts": [
            {"name": "Where", "command": "echo where:$(pwd)", "mode": "command", "autoStart": True},
            {"name": "Ticker", "command": "while true; do echo tick-%s; sleep 0.3; done" % MARK, "mode": "service"}]}))
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.invalid", cwd=repo)
    da, ea, pa, sa = daemon(binary, scratch, "a", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    a_up = True
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b0("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
           fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        first = ids["FIRST"] = b0("workspace.create", title="Before", repositoryPath=repo)["workspace"]["id"]
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        eb["INTENTD_LINK_LOSS_GRACE_MS"] = "1500"
        eb["INTENTD_BACKUP_WARNING_MS"] = "3000"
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
        home_dir = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME"]]
        checkout = os.path.realpath(os.path.join(home_dir[0], "checkout")) if home_dir else "none"
        listed = b("script.list", workspaceId=ws)
        rows = listed.get("scripts", listed) if isinstance(listed, dict) else listed
        sid = {r["name"]: r["id"] for r in rows}
        ids["WHERE"] = sid.get("Where", "none")
        ids["TICKER"] = sid.get("Ticker", "none")
        where = ""
        deadline = time.time() + 30
        while time.time() < deadline:
            o = b("script.output", workspaceId=ws, scriptId=sid.get("Where"))
            where = o.get("output", "") if isinstance(o, dict) else str(o)
            if "where:" in where:
                break
            time.sleep(0.5)
        line = next((l for l in where.splitlines() if l.startswith("where:")), "")
        out["autoStart"] = [bool(line), os.path.realpath(line[len("where:"):].strip()) == checkout if line else None,
                            os.path.realpath(repo) not in line]
        st = b("script.start", workspaceId=ws, scriptId=sid.get("Ticker"))
        ticks = ""
        deadline = time.time() + 20
        while time.time() < deadline:
            o = b("script.output", workspaceId=ws, scriptId=sid.get("Ticker"))
            ticks = o.get("output", "") if isinstance(o, dict) else str(o)
            if ticks.count("tick") >= 3:
                break
            time.sleep(0.3)
        status = b("script.status", workspaceId=ws, scriptId=sid.get("Ticker"))
        running_on_a = subprocess.run(["pgrep", "-f", "echo tick-" + MARK], capture_output=True, text=True).stdout.split()
        out["service"] = [st.get("ok") if isinstance(st, dict) else st, ticks.count("tick") >= 3, (status.get("status") if isinstance(status, dict) else status),
                          len(running_on_a) >= 1]
        b("script.stop", workspaceId=ws, scriptId=sid.get("Ticker"))
        deadline = time.time() + 15
        while time.time() < deadline and subprocess.run(["pgrep", "-f", "echo tick-" + MARK], capture_output=True).stdout:
            time.sleep(0.3)
        status = b("script.status", workspaceId=ws, scriptId=sid.get("Ticker"))
        out["stopped"] = [status.get("status") if isinstance(status, dict) else status,
                          not subprocess.run(["pgrep", "-f", "echo tick-" + MARK], capture_output=True).stdout]
    finally:
        if a_up:
            stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
