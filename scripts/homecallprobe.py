#!/usr/bin/env python3
"""Home calls (node-link.md "Files and git on the home", nodeProtocol 19) on loopback: orchestrator B routes a homed
workspace's file, git, search and host.exec calls to its home on machine A as homeCall frames, answered against the
home checkout. A file write lands only in the home checkout and is backed up by the debounced home/wip push; git
status sees it; git.agentCommit commits there with the workspace checkout's identity (sent as gitIdentity, never
written to the home's git config) and pushes home/head before it replies; a workspace without a home
keeps its local handler; with A down a call fails home-unavailable. Args: binary, scratch dir."""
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
        f.write("home calls\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.invalid", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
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
        found = [os.path.join(dp, d) for dp, dn, _ in os.walk(os.path.join(da, "executor")) for d in dn if d == ids["HOME"]]
        home = os.path.join(found[0], "checkout") if found else ""
        out["write"] = b("file.write", workspaceId=ws, path="notes/a.txt", content="from the app\n")
        out["placed"] = [os.path.isfile(os.path.join(home, "notes", "a.txt")), os.path.exists(os.path.join(repo, "notes", "a.txt"))]
        out["read"] = b("file.read", workspaceId=ws, path="notes/a.txt")
        listed = b("file.list", workspaceId=ws, path=".")
        out["list"] = sorted(e["name"] for e in (listed if isinstance(listed, list) else listed.get("entries", listed.get("files", []))))
        status = b("git.status", workspaceId=ws)
        out["status"] = json.dumps(status).count("notes")
        deadline = time.time() + 15
        wip = ""
        while time.time() < deadline:
            wip = git("rev-parse", "-q", "--verify", "refs/intent/ws/%s/home/wip" % ws, cwd=repo)
            if wip and git("cat-file", "-p", "%s:notes/a.txt" % wip, cwd=repo):
                break
            time.sleep(0.3)
        out["wipBackup"] = git("cat-file", "-p", "%s:notes/a.txt" % wip, cwd=repo) if wip else None
        b("git.stage", workspaceId=ws, paths=["notes/a.txt"])
        committed = b("git.agentCommit", workspaceId=ws, message="from the app", userRequested=True)
        out["commit"] = [sorted(committed) if isinstance(committed, dict) else committed,
                         git("rev-parse", "refs/intent/ws/%s/home/head" % ws, cwd=repo) == git("rev-parse", "HEAD", cwd=home),
                         git("log", "-1", "--format=%s|%an <%ae>", cwd=home), git("config", "--get", "user.name", cwd=home)]
        exec_ = b("host.exec", workspaceId=ws, command="sh", args=["-c", "pwd; ls notes"])
        out["exec"] = [exec_.get("exitCode"), exec_.get("stdout", "").split("\n")[0] == os.path.realpath(home), exec_.get("stdout", "").split("\n")[1:2]]
        out["unhomed"] = b("file.read", workspaceId=first, path="README.md")
        stop(binary, da, pa)
        a_up = False
        out["offline"] = b("file.read", workspaceId=ws, path="notes/a.txt")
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
