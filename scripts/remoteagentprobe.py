#!/usr/bin/env python3
"""Remote agents on an exposed machine (nodes.md "Placement subset"; node-link.md "Launch and agent
lifecycle", "Journal and acknowledgements", "Agent refs over git") between two daemons on loopback:
backend B places a mock agent on machine A, which fetches the agent's base commit over /node/git, runs the
turn and journals its updates; B shows the reply, the placement fields and the head / wip refs A pushed.
Args: binary, scratch dir."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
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
        out["placementErrors"] = [b("agent.create", workspaceId=ws, provider="mock", placement={"target": "mars"}),
                                  b("agent.create", workspaceId=ws, provider="mock", placement={"nodeId": "nope"}),
                                  b("agent.create", workspaceId=ws, provider="mock", placement={"target": "local", "os": "linux"}),
                                  b("agent.create", workspaceId=ws, provider="mock", placement={"exclusive": True}),
                                  b("agent.create", workspaceId=plain, provider="mock", placement={"target": "remote"})]
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        if isinstance(created, list):
            raise SystemExit("create failed: " + json.dumps([out, created]))
        agent = ids["AGENT"] = created["agent"]["id"]
        ag = created["agent"]
        out["created"] = [ag["nodeId"], ag["nodeName"], ag["placement"], ag["effectiveIsolation"], created["notice"]]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
        sub.events(0.3)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
        got = []
        deadline = time.time() + 90
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.5)]
            got += batch
            if any(e["type"] == "agent:idle" and e.get("data", {}).get("agentId", agent) == agent for e in batch):
                break
        out["turn"] = [any(e["type"] == "agent:idle" for e in got),
                       [e["data"].get("effectiveIsolation") for e in got if e["type"] == "agent:updated" and "effectiveIsolation" in e.get("data", {})][-1:]]
        conv = b("agent.getConversation", agentId=agent)
        out["reply"] = [m["contentBlocks"][0].get("text") for m in conv["messages"] if m["role"] == "assistant"][:1]
        got_agent = b("agent.get", agentId=agent)
        g = got_agent.get("agent", got_agent)
        out["detail"] = [g.get("nodeId"), g.get("effectiveIsolation"), "placementError" in g]
        refs = subprocess.run(["git", "-C", repo, "for-each-ref", "--format=%(refname)", "refs/intent/"], env=genv, capture_output=True, text=True).stdout.split()
        out["refs"] = sorted(r.rsplit("/", 1)[1] for r in refs)
        out["machineSide"] = [[x["connected"], x["backendName"]] for x in a("executor.list")["backends"]]
        out["local"] = b("agent.create", workspaceId=ws, provider="mock", placement={"target": "local"})["agent"].get("nodeId", "absent")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = re.sub(r'"observedAt": "[^"]*"', '"observedAt": "<t>"', json.dumps(out))
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
