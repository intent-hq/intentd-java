#!/usr/bin/env python3
"""A moved home's last push (node-link.md "Home final stop", "moved") on loopback: orchestrator B moves its
workspace's home from machine A to machine C while A has work after its last backup. The old home's moved stop
carries orphanedAt; A pushes its leftover checkout once to refs/intent/ws/<ws>/home/orphaned/<orphanedAt>/{head,wip}
(create-only; never home/head or home/wip again), removes the checkout and acks with what it pushed; the workspace
gets a notice note naming the refs (nothing is merged). Args: binary, scratch dir."""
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
        f.write("home orphan\n")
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
        before_head = git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/head" % ws, cwd=repo)
        b("workspace.setHome", workspaceId=ws, to={"kind": "machine", "nodeId": ids["C"]})
        deadline = time.time() + 90
        while time.time() < deadline:
            home = b("workspace.get", workspaceId=ws)["workspace"]["home"]
            if home.get("state") == "attached" and home.get("nodeId") == ids["C"]:
                break
            time.sleep(0.5)
        deadline = time.time() + 30
        while time.time() < deadline and old_checkout and os.path.isdir(old_checkout[0]):
            time.sleep(0.3)
        refs = git("for-each-ref", "--format=%(refname)", "refs/intent/ws/%s/home/orphaned/" % ws, cwd=repo).split()
        names = sorted(r.split("/")[-1] for r in refs)
        stamps = sorted({r.split("/")[-2] for r in refs})
        out["orphaned"] = [names, len(stamps) == 1 and len(stamps[0]) == 16 and stamps[0].endswith("Z"),
                           git("cat-file", "-p", "%s:notes/wip.txt" % refs[-1], cwd=repo) if refs else None]
        notes = []
        deadline = time.time() + 10
        while time.time() < deadline:
            notes = [n for n in b("note.list", workspaceId=ws).get("notes", []) if n.get("title") == "Work left on the old home"]
            if notes:
                break
            time.sleep(0.5)
        content = b("note.get", workspaceId=ws, noteId=notes[0]["id"])["note"]["content"] if notes else ""
        out["notice"] = [len(notes), "Machine A" in content, all(r in content for r in refs), "Nothing was merged" in content]
        out["homeRefsKept"] = git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/head" % ws, cwd=repo) != "" and before_head != ""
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
