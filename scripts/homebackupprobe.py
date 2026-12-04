#!/usr/bin/env python3
"""Continuous backup and detached homes (nodes.md "Detached workspaces", "Continuous backup") on loopback with test
timers (INTENTD_LINK_LOSS_GRACE_MS=1500, INTENTD_BACKUP_WARNING_MS=3000): orchestrator B's workspace has its home on
machine A. With A down, the home is detached once the link stays down for the grace (workspace:updated), its failing
backup streak starts at the loss and raises backupWarning after the warning time; a home call fails home-unavailable
and asks for a dial. Once A is back, the dial binds, the home is attached again, and the failing home backs up at
once: lastBackupAt moves and backupWarning clears. Args: binary, scratch dir."""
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
        f.write("home backup\n")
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
        home0 = b("workspace.get", workspaceId=ws)["workspace"]["home"]
        out["before"] = [home0.get("state"), home0.get("backupWarning", False)]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["workspace:updated"]})
        sub.events(0.2)
        a_port = res(Conn(sa).call("system.status", {}))["port"]
        stop(binary, da, pa)
        a_up = False
        seen = []
        deadline = time.time() + 20
        while time.time() < deadline:
            for e in sub.events(0.5):
                h = (e["event"]["data"].get("changes") or {}).get("home") or {}
                if h:
                    key = [h.get("state"), h.get("backupWarning", False)]
                    if not seen or seen[-1] != key:
                        seen.append(key)
            if seen and seen[-1] == ["detached", True]:
                break
        out["down"] = seen
        e = Conn(sb).call("file.read", {"workspaceId": ws, "path": "README.md"}).get("error") or {}
        out["call"] = [(e.get("data") or {}).get("code")]
        ea["INTENTD_TCP_PORT"] = str(a_port)
        pa, sa = start(binary, da, ea, log)
        a_up = True
        got = None
        deadline = time.time() + 60
        while time.time() < deadline:
            r = Conn(sb).call("file.read", {"workspaceId": ws, "path": "README.md"})
            if "result" in r:
                got = r["result"]
                break
            time.sleep(1)
        deadline = time.time() + 30
        home1 = {}
        while time.time() < deadline:
            home1 = b("workspace.get", workspaceId=ws)["workspace"]["home"]
            if home1.get("state") == "attached" and not home1.get("backupWarning") and home1.get("lastBackupAt") != home0.get("lastBackupAt"):
                break
            time.sleep(0.5)
        out["back"] = [got, home1.get("state"), home1.get("backupWarning", False), home1.get("lastBackupAt") != home0.get("lastBackupAt")]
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
