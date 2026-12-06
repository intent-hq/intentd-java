#!/usr/bin/env python3
"""Prepared checkouts (node-link.md "Prepared checkout (nodeProtocol 10)"; nodes.md "Prepared checkout") between
two daemons on loopback: backend B captures the populated submodule of its worktree as a pin when it places an
agent on machine A; A fetches the superproject and the submodule over /node/git, checks the submodule out at the
pinned commit (git submodule status clean), runs the workspace setup script before the agent starts, and pushes the
submodule's head and wip refs into the submodule's own repository on B; B shows the setup status on the agent.
Args: binary, scratch dir."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sqlite3
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("remote\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    sub = os.path.join(scratch, "subrepo")
    subprocess.run(["git", "init", "-q", "-b", "main", sub], env=genv, check=True)
    open(os.path.join(sub, "lib.txt"), "w").write("lib\n")
    subprocess.run(["git", "-C", sub, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", sub, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "lib"], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "protocol.file.allow=always", "submodule", "add", "-q", sub, "mods/lib"], env=genv, check=True)
    os.makedirs(os.path.join(repo, ".intent"), exist_ok=True)
    open(os.path.join(repo, ".intent", "config.json"), "w").write(json.dumps({"setupScript": "echo setting up; echo ran > setup-ran.txt"}))
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "add sub"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        port = a("system.status")["port"]
        fp = a("server.pairingInfo")["certFingerprint"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=port, fingerprint=fp,
          credentialId=mint["credentialId"], token=mint["token"])
        plain = b("workspace.create", title="Plain")["workspace"]["id"]
        ws = ids["WS"] = b("workspace.create", title="Remote work", repositoryPath=repo)["workspace"]["id"]
        wt0 = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath")
        subprocess.run(["git", "-C", wt0, "-c", "protocol.file.allow=always", "submodule", "update", "-q", "--init"], env=genv, check=True)
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        agent = created["agent"]["id"]
        con = sqlite3.connect(os.path.join(db, "intentd.db"))
        pins = json.loads(con.execute("SELECT json_extract(metadata, '$.remotePlacement.submodules') FROM agent_session WHERE id = ?", (agent,)).fetchone()[0])
        ids["AGENT"] = agent
        out["pins"] = [[p["path"], p["name"], p["commit"] == subprocess.run(["git", "-C", sub, "rev-parse", "HEAD"], env=genv, capture_output=True, text=True).stdout.strip(),
                        p["moduleKey"].startswith("m")] for p in pins]
        sub_ = Conn(sb)
        sub_.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub_.events(0.2)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 90
        idle = False
        while time.time() < deadline and not idle:
            idle = any(e["event"]["type"] == "agent:idle" for e in sub_.events(0.5))
        out["idle"] = idle
        found = subprocess.run(["find", da, "-path", "*agents/" + agent + "/checkout", "-maxdepth", "6"], capture_output=True, text=True).stdout.split()
        co = found[0] if found else None
        out["checkout"] = [bool(co), co and os.path.exists(os.path.join(co, "mods/lib/lib.txt")), co and os.path.exists(os.path.join(co, "setup-ran.txt"))]
        g = b("agent.get", agentId=agent)
        g = g.get("agent", g)
        st = g.get("setup") or {}
        out["setup"] = [st.get("state"), st.get("exitCode"), sorted(st)]
        status = subprocess.run(["git", "-C", co, "submodule", "status"], env=genv, capture_output=True, text=True).stdout.rstrip() if co else ""
        out["status"] = [status[:1], status.split()[1] if status else None]
        wt = b("workspace.get", workspaceId=ws)["workspace"].get("worktreePath")
        out["subRefs"] = sorted(r.rsplit("/", 1)[1] for r in subprocess.run(["git", "-C", os.path.join(wt, "mods/lib"), "for-each-ref", "--format=%(refname)", "refs/intent/"], env=genv, capture_output=True, text=True).stdout.split())
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
