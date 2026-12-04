#!/usr/bin/env python3
"""An idle remote agent's lost link is redialed with backoff (intentd intent-node-connections connector.rs run: a link
lost while it is wanted, here by a live agent, is redialed with Backoff::default 500 ms doubling to 30 s) between two
daemons on loopback. Backend B places a mock agent on machine A and runs one turn; the agent is idle. Machine A
restarts on the same port: with no message sent, B dials again and binds (A's executor.list shows backend B
connected). Args: binary, scratch dir."""
import json
import os
import re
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
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("remote\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da, aenv, pa, sa = daemon(binary, scratch, "a", log)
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
        ws = b("workspace.create", title="Remote work", repositoryPath=repo)["workspace"]["id"]
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        if isinstance(created, list):
            raise SystemExit("create failed: " + json.dumps(created))
        agent = ids["AGENT"] = created["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
        sub.events(0.3)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        deadline = time.time() + 90
        idle = False
        while time.time() < deadline and not idle:
            idle = any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5))
        out["idle"] = idle
        out["linkedBefore"] = [x["connected"] for x in a("executor.list")["backends"]]
        # Machine A restarts on the same port; nothing is sent to the agent.
        stop(binary, da, pa)
        aenv = dict(aenv)
        aenv["INTENTD_TCP_PORT"] = str(port)
        pa, sa = start(binary, da, aenv, log)
        a = lambda m, **p: res(Conn(sa).call(m, p))
        linked = False
        deadline = time.time() + 45
        while time.time() < deadline and not linked:
            time.sleep(0.5)
            linked = any(x["connected"] for x in a("executor.list")["backends"])
        out["redialed"] = linked
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = re.sub(r'"observedAt": "[^"]*"', '"observedAt": "<t>"', json.dumps(out))
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
