#!/usr/bin/env python3
"""Imported workspaces on an orchestrator (nodes.md "Imported workspaces") on loopback: regular daemon B exports a
workspace with an agent; orchestrator C imports it. With no machine on C the workspace stays without a home and the
agent keeps its mark with a blocker attention request naming the refusal. Once machine A is added, the agent's next
message walks the ordered list again and the agent runs on A (blocker cleared). A second import, with A present, gets
its home on A and its agent placed on A right after the commit. Args: binary, scratch dir."""
import base64
import hashlib
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def export(sock, ws):
    call = lambda m, **p: res(Conn(sock).call(m, p))
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["workspace:transfer:ready", "workspace:transfer:failed"]})
    sub.events(0.2)
    eid = call("workspace.export.start", workspaceId=ws)["exportId"]
    ready = None
    deadline = time.time() + 60
    while time.time() < deadline and ready is None:
        for e in sub.events(0.5):
            if e["event"]["data"].get("exportId") == eid:
                ready = e["event"]
    data = b"".join(base64.b64decode(call("workspace.export.read", exportId=eid, seq=s)["data"]) for s in range(ready["data"]["totalChunks"]))
    call("workspace.export.finalize", exportId=eid)
    return ready["data"]["manifest"], data


def import_into(sock, manifest, data):
    call = lambda m, **p: res(Conn(sock).call(m, p))
    b1 = call("workspace.import.begin", manifest=manifest, archiveSizeBytes=len(data), archiveSha256=hashlib.sha256(data).hexdigest())
    call("workspace.import.chunk", importId=b1["importId"], seq=0, data=base64.b64encode(data).decode())
    return call("workspace.import.commit", importId=b1["importId"])


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ.pop("GIT_CONFIG_PARAMETERS", None)
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Imported reply."})
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1", "HOME": "/nonexistent"}
    git = lambda *a, cwd: subprocess.run(["git", "-C", cwd] + list(a), env=genv, capture_output=True, text=True).stdout.strip()
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("imported\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init", cwd=repo)
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    dc, ec, pc, sc = daemon(binary, scratch, "c", log)
    try:
        b = lambda m, **p: res(Conn(sb).call(m, p))
        c0 = lambda m, **p: res(Conn(sc).call(m, p))
        exports = []
        for title in ("First", "Second"):
            ws = b("workspace.create", title=title, repositoryPath=repo)["workspace"]["id"]
            agent = b("agent.create", workspaceId=ws, provider="mock", name="Traveller " + title)["agent"]["id"]
            ids["WS_" + title] = ws
            ids["AGENT_" + title] = agent
            exports.append(export(sb, ws))
        c0("settings.update", changes=[{"path": "daemon.mode", "value": "orchestrator"}])
        stop(binary, dc, pc)
        pc, sc = start(binary, dc, ec, log)
        c = lambda m, **p: res(Conn(sc).call(m, p))
        raw = lambda m, **p: Conn(sc).call(m, p)
        import_into(sc, *exports[0])
        ws1, agent1 = ids["WS_First"], ids["AGENT_First"]
        time.sleep(2)
        w1 = c("workspace.get", workspaceId=ws1)["workspace"]
        a1 = c("agent.get", agentId=agent1)["agent"]
        out["noMachine"] = [w1.get("home"), a1.get("nodeId"), (a1.get("metadata") or {}).get("attentionRequestKind"),
                            "No runner can take this transferred agent yet" in json.dumps(a1)]
        info = c("remoteMachines.backendInfo")
        a = lambda m, **p: res(Conn(sa).call(m, p))
        mint = a("executor.mint", backendId=info["backendId"], backendName="Orchestrator C")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        c("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        sub = Conn(sc)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        sent = raw("agent.sendMessage", agentId=agent1, workspaceId=ws1, content="hello after import")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent1 for e in sub.events(0.5)):
                break
        a1 = c("agent.get", agentId=agent1)["agent"]
        conv = c("agent.getConversation", agentId=agent1)["messages"]
        out["afterAdd"] = [(sent.get("error") or {}).get("message"), a1.get("nodeId") == ids["MACHINE"], (a1.get("metadata") or {}).get("attentionRequestKind"),
                           "".join(x.get("text", "") for x in conv[-1]["contentBlocks"])[:30] if conv else None]
        import_into(sc, *exports[1])
        ws2, agent2 = ids["WS_Second"], ids["AGENT_Second"]
        deadline = time.time() + 60
        w2, a2 = {}, {}
        while time.time() < deadline:
            w2 = c("workspace.get", workspaceId=ws2)["workspace"]
            a2 = c("agent.get", agentId=agent2)["agent"]
            if (w2.get("home") or {}).get("nodeId") and a2.get("nodeId"):
                break
            time.sleep(0.5)
        out["withMachine"] = [(w2.get("home") or {}).get("nodeId") == ids["MACHINE"], (w2.get("home") or {}).get("name"), a2.get("nodeId") == ids["MACHINE"]]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
        stop(binary, dc, pc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
