#!/usr/bin/env python3
"""A remote agent across a machine restart (node-link.md "Journal and acknowledgements", "Launch and agent
lifecycle"): machine A stops after the agent's first turn and comes back on its saved port; backend B's next prompt
relinks, launches the agent again in its kept checkout, and the turn completes, because A's journal numbering
continues after the truncating acks instead of starting over (which B would drop as already ingested).
Args: binary, scratch dir."""
import json
import os
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from workersrestartprobe import start  # noqa
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def rows(db, sql, *args):
    con = sqlite3.connect(db)
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def turn(sb, agent, ws, text):
    sub = Conn(sb)
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    sub.events(0.2)
    res(Conn(sb).call("agent.sendMessage", {"agentId": agent, "workspaceId": ws, "content": text}))
    deadline = time.time() + 90
    while time.time() < deadline:
        if any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5)):
            return True
    return False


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
        f.write("final\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    bdb = os.path.join(db, "intentd.db")
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        cred = mint["credentialId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=cred, token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Final", repositoryPath=repo)["workspace"]["id"]
        agent = b("agent.create", workspaceId=ws, provider="mock", name="Survivor", placement={"target": "remote"})["agent"]["id"]
        out["first"] = turn(sb, agent, ws, "hello there")
        port1 = a("system.status")["port"]
        stop(binary, da, pa)
        env = dict(os.environ)
        env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces")})
        env["INTENTD_TCP_PORT"] = str(port1)
        pa, sa2 = start(binary, da, env, log)
        out["samePort"] = res(Conn(sa2).call("system.status", {}))["port"] == port1
        out["second"] = turn(sb, agent, ws, "hello again")
        conv = b("agent.getConversation", agentId=agent)
        out["msgs"] = [[m["role"], "".join(x.get("text", "") for x in m["contentBlocks"])[:40]] for m in conv["messages"]]
        g = b("agent.get", agentId=agent)
        g = g.get("agent", g)
        out["detail"] = [g.get("status"), g.get("placementError")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
