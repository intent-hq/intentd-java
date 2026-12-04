#!/usr/bin/env python3
"""The final stop of a remote agent (node-link.md "Final stop (nodeProtocol 9)") between two daemons on loopback:
deleting or retiring a remote agent on backend B writes a durable remote_final_stop row and sends a final stop;
machine A pushes the agent's head and wip refs, removes its checkout and acknowledges, and B then drops the row
(and, for a delete, the remote_agent row; a retire keeps it). A workspace delete ends its remote agents the same way. Args: binary, scratch dir."""
import json
import os
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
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
        agents = {}
        for name in ("Gone", "Resting"):
            agent = b("agent.create", workspaceId=ws, provider="mock", name=name, placement={"target": "remote"})["agent"]["id"]
            ids[name.upper()] = agent
            agents[name] = agent
            turn(sb, agent, ws, "hello there")
        checkout = lambda agent: os.path.join(da, "executor", cred, "agents", agent, "checkout")
        out["before"] = [os.path.isdir(checkout(agents["Gone"])), os.path.isdir(checkout(agents["Resting"])),
                         a("executor.list")["backends"][0]["connected"]]
        # Uncommitted work in the checkout is carried by the final wip push.
        with open(os.path.join(checkout(agents["Gone"]), "late.txt"), "w") as f:
            f.write("late work\n")
        out["delete"] = b("agent.delete", agentId=agents["Gone"], workspaceId=ws)
        retired = b("agent.retire", agentId=agents["Resting"], workspaceId=ws)
        out["retire"] = [retired.get("success"), "retiredAt" in retired]
        deadline = time.time() + 30
        while time.time() < deadline and rows(bdb, "SELECT agent_id FROM remote_final_stop"):
            time.sleep(0.3)
        out["finalRows"] = rows(bdb, "SELECT agent_id FROM remote_final_stop")
        out["remoteAgentRows"] = sorted(r[0] for r in rows(bdb, "SELECT agent_id FROM remote_agent"))
        out["checkouts"] = [os.path.isdir(checkout(agents["Gone"])), os.path.isdir(checkout(agents["Resting"]))]
        wip = "refs/intent/ws/%s/agents/%s/wip" % (ws, agents["Gone"])
        out["wipCarriesLateWork"] = "late.txt" in subprocess.run(["git", "-C", repo, "ls-tree", "--name-only", wip], env=genv,
                                                                  capture_output=True, text=True).stdout.split()
        # A deleted workspace ends its remote agents for good too: the final push lands in the repository,
        # whose workspace row is already gone when the stop is written.
        ws2 = ids["WS2"] = b("workspace.create", title="Final two", repositoryPath=repo)["workspace"]["id"]
        third = ids["THIRD"] = b("agent.create", workspaceId=ws2, provider="mock", name="Third", placement={"target": "remote"})["agent"]["id"]
        turn(sb, third, ws2, "hello there")
        with open(os.path.join(checkout(third), "late2.txt"), "w") as f:
            f.write("late work two\n")
        b("workspace.delete", workspaceId=ws2)
        deadline = time.time() + 30
        while time.time() < deadline and (rows(bdb, "SELECT agent_id FROM remote_final_stop") or os.path.isdir(checkout(third))):
            time.sleep(0.3)
        wip2 = "refs/intent/ws/%s/agents/%s/wip" % (ws2, third)
        out["workspaceDelete"] = [rows(bdb, "SELECT agent_id FROM remote_agent WHERE agent_id = ?", third), os.path.isdir(checkout(third)),
                                  "late2.txt" in subprocess.run(["git", "-C", repo, "ls-tree", "--name-only", wip2], env=genv,
                                                                capture_output=True, text=True).stdout.split()]
        # Removing the machine: refused while an agent runs there, then final stops with stopAgents.
        fourth = ids["FOURTH"] = b("agent.create", workspaceId=ws, provider="mock", name="Fourth", placement={"target": "remote"})["agent"]["id"]
        turn(sb, fourth, ws, "hello there")
        refused = b("remoteMachines.remove", machineId=ids["MACHINE"])
        removed = b("remoteMachines.remove", machineId=ids["MACHINE"], stopAgents=True)
        out["machineRemove"] = [refused, removed.get("ok"), os.path.isdir(checkout(fourth)),
                                rows(bdb, "SELECT agent_id FROM remote_agent WHERE agent_id = ?", fourth), rows(bdb, "SELECT agent_id FROM remote_final_stop")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
