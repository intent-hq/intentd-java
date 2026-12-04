#!/usr/bin/env python3
"""Monitors on remote agents' machine runs (scripts.md "Wakes of machine-run monitors"): a remote agent
monitors its own service's machine run with an output pattern; the backend keeps the monitor in memory and, when
the machine streams a matching line, wakes the agent once with script_monitor_wake metadata carrying remoteAgentId
and nodeId. Args: binary, scratch dir."""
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

CODE = r"""
const out = {};
const svc = await ws.script.create('waiter', 'sleep 1; echo ready now; exec sleep 30', 'service');
await ws.script.start(svc.id);
const m = await ws.script.monitor(svc.id, { ttlMs: 60000, outputPattern: 'ready' });
out.monitor = [m.ok, m.monitor && m.monitor.state, m.monitor && m.monitor.nodeId !== undefined];
out.list = (await ws.script.monitors()).monitors.length;
out.ids = [svc.id];
return 'R' + 'SC<' + JSON.stringify(out) + '>SC';
"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Hi there.", "rules": [{
        "ifPromptContains": "scripts-remote", "response": "remote scripts done", "emitToolBlocks": True,
        "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "remote api", "code": CODE}}]}]})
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
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Remote work", repositoryPath=repo)["workspace"]["id"]
        created = b("agent.create", workspaceId=ws, provider="mock", name="Far", placement={"target": "remote"})
        if isinstance(created, list):
            raise SystemExit("create failed: " + json.dumps(created))
        agent = ids["AGENT"] = created["agent"]["id"]
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:*", "note:*", "workspace:*"]})
        sub.events(0.3)
        b("agent.sendMessage", agentId=agent, workspaceId=ws, content="scripts-remote please")
        got = []
        deadline = time.time() + 120
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.5)]
            got += batch
            if any(e["type"] == "agent:idle" for e in batch):
                break
        conv = json.dumps(b("agent.getConversation", agentId=agent))
        m = re.search(r"RSC<(.*?)>SC", conv)
        result = {}
        if m:
            text = m.group(1)
            for _ in range(3):
                try:
                    result = json.loads(text)
                    break
                except json.JSONDecodeError:
                    text = json.loads('"' + text + '"')
        else:
            result = {"missing": conv[-600:]}
        for n, sid in enumerate(result.get("ids", [])):
            ids["SCRIPT%d" % (n + 1)] = sid
        out["machine"] = {k: v for k, v in result.items() if k != "ids"}
        deadline = time.time() + 20
        wake = None
        while time.time() < deadline and wake is None:
            for m in b("agent.getConversation", agentId=agent)["messages"]:
                text = "".join(x.get("text", "") for x in m["contentBlocks"])
                if "output-match" in text:
                    md = m.get("metadata") or {}
                    wake = [m["role"], re.sub(r"run run-[0-9a-f-]{36}", "run RUN", text[:160]), md.get("type"), md.get("remoteAgentId") == agent,
                            md.get("nodeId") == ids["MACHINE"], md.get("reason")]
            time.sleep(0.5)
        out["wake"] = wake
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
