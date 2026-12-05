#!/usr/bin/env python3
"""workspace.create's initial agent on a remote machine (intentd 67dde01ea, remoteInitialAgent) between two daemons on
loopback: backend B creates a workspace whose initialAgent has placement {target: remote}; the agent is placed on
machine A, its first message runs there (its checkout is on A) and it answers. A plain folder refuses the placement.
Args: binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402

GENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def find_checkout(root, agent):
    for dp, dn, _ in os.walk(root):
        if os.path.basename(dp) == agent and "checkout" in dn and os.path.basename(os.path.dirname(dp)) == "agents":
            return os.path.join(dp, "checkout")
    return None


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=GENV, check=True)
    open(os.path.join(repo, "README.md"), "w").write("init\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=GENV, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=GENV, check=True)
    out = {}
    ids = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        raw = lambda m, **p: Conn(sb).call(m, p)
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        created = b("workspace.create", title="Far start", repositoryPath=repo,
                    initialAgent={"provider": "mock", "prompt": "hello there", "placement": {"target": "remote"}})
        ws = ids["WS"] = created["workspace"]["id"]
        agent = (created.get("initialAgent") or {}).get("id")
        if agent:
            ids["AGENT"] = agent
        deadline = time.time() + 90
        idle = False
        while time.time() < deadline and not idle:
            idle = any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5))
        conv = b("agent.getConversation", agentId=agent)["messages"] if agent else []
        out["started"] = [bool(agent), idle, [m["role"] for m in conv][:2], find_checkout(da, agent) is not None if agent else None,
                          find_checkout(db, agent) is not None if agent else None]
        plain = os.path.join(scratch, "plain")
        os.makedirs(plain)
        r = raw("workspace.create", title="Plain", repositoryPath=plain, plainFolder=True,
                initialAgent={"provider": "mock", "placement": {"target": "remote"}})
        out["plain"] = [r["error"]["code"], r["error"]["message"]] if "error" in r else "accepted"
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
