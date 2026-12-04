#!/usr/bin/env python3
"""Moving the home (nodes.md "Moving the home") on loopback: orchestrator B's workspace has its home on machine A,
with uncommitted work there (backed up as home/wip). workspace.setHome to machine C answers the home "moving"; the
move backs up the old home, opens the new home on C from home/head and home/wip (the uncommitted work comes along),
switches (a new homeId, attached on C) and sends A the old home's moved stop, which removes A's checkout. A second
setHome while one runs is home-moving; an unknown machine or cloud entry is home-target-unavailable; a backend that
is not an orchestrator answers homes-unsupported. Args: binary, scratch dir."""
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
        f.write("home move\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    dc, _, pc, sc = daemon(binary, scratch, "c", log)
    db, eb, pb, sb = daemon(binary, scratch, "b", log)
    try:
        b0 = lambda m, **p: res(Conn(sb).call(m, p))
        info = b0("remoteMachines.backendInfo")
        for name, sock, key in (("Machine A", sa, "A"), ("Machine C", sc, "C")):
            m = lambda meth, **p: res(Conn(sock).call(meth, p))
            mint = m("executor.mint", backendId=info["backendId"], backendName="Backend B")
            ids[key] = mint["machine"]["daemonId"]
            b0("remoteMachines.add", machineId=ids[key], name=name, hosts=["127.0.0.1"], port=m("system.status")["port"],
               fingerprint=m("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        first = b0("workspace.create", title="Before", repositoryPath=repo)["workspace"]["id"]
        unsupported = Conn(sb).call("workspace.setHome", {"workspaceId": first, "to": {"kind": "machine", "nodeId": ids["C"]}}).get("error") or {}
        out["unsupported"] = (unsupported.get("data") or {}).get("code")
        b0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, db, pb)
        pb, sb = start(binary, db, eb, log)
        b = lambda m, **p: res(Conn(sb).call(m, p))
        raw = lambda m, **p: Conn(sb).call(m, p)
        created = b("workspace.create", title="Moving", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = created["id"]
        ids["HOME1"] = created["home"]["homeId"]
        deadline = time.time() + 60
        while time.time() < deadline:
            setup = (b("workspace.get", workspaceId=ws)["workspace"].get("home") or {}).get("setup") or {}
            if setup.get("state") not in (None, "pending", "running"):
                break
            time.sleep(0.3)
        out["before"] = [created["home"].get("nodeId") == ids["A"], created["home"].get("name")]
        b("file.write", workspaceId=ws, path="notes/wip.txt", content="uncommitted on A\n")
        deadline = time.time() + 20
        while time.time() < deadline and not git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/wip" % ws, cwd=repo):
            time.sleep(0.3)
        old_checkout = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME1"]]
        bad = lambda to: (lambda e: [(e.get("data") or {}).get("code"), e.get("message")])(raw("workspace.setHome", workspaceId=ws, to=to).get("error") or {})
        out["unknownMachine"] = bad({"kind": "machine", "nodeId": "nope"})
        out["unknownCloud"] = bad({"kind": "cloud", "cloudMachineId": "e2b"})
        out["badTarget"] = (raw("workspace.setHome", workspaceId=ws, to={"kind": "boat"}).get("error") or {}).get("code")
        moved = b("workspace.setHome", workspaceId=ws, to={"kind": "machine", "nodeId": ids["C"]})
        again = raw("workspace.setHome", workspaceId=ws, to={"kind": "machine", "nodeId": ids["C"]}).get("error") or {}
        out["moving"] = [moved["home"]["state"], (again.get("data") or {}).get("code")]
        home = {}
        deadline = time.time() + 90
        while time.time() < deadline:
            home = b("workspace.get", workspaceId=ws)["workspace"]["home"]
            if home.get("state") == "attached" and home.get("nodeId") == ids["C"]:
                break
            time.sleep(0.5)
        ids["HOME2"] = home.get("homeId", "none")
        read = raw("file.read", workspaceId=ws, path="notes/wip.txt")
        out["after"] = [home.get("state"), home.get("nodeId") == ids["C"], home.get("name"), home.get("homeId") != ids["HOME1"],
                        read.get("result"), (read.get("error") or {}).get("message")]
        deadline = time.time() + 30
        while time.time() < deadline and old_checkout and os.path.isdir(old_checkout[0]):
            time.sleep(0.3)
        out["oldRemoved"] = bool(old_checkout) and not os.path.isdir(old_checkout[0])
    finally:
        stop(binary, da, pa)
        stop(binary, dc, pc)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
