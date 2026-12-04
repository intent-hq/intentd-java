#!/usr/bin/env python3
"""Remote launch admission on a machine (node-link.md "Capacity and permission", intentd executor/runner.rs try_admit,
agent_manager.rs reclaim_for_remote) between two daemons on loopback: machine A runs with agents.maxConcurrent = 1 and
its only slot is held by a local agent in a long turn. Backend B's remote agent launch there is refused at once
(journal exited with error "node-capacity: 1 of 1 agents running" and failure data { limit: count }), which B projects
as placementError { code: node-capacity, detail, data, retryable: true }; the agent stays unstarted. Once the local
turn ends, the next prompt retries the launch: A takes back its idle local process (agent:process:evicted reason
slots) and the remote agent replies. The claude-code adapter is a test stand-in (a scratch node wrapper and npx that
run the mock ACP agent, and a claude script that only prints a version). Args: binary, scratch dir."""
import json
import os
import shutil
import stat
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
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "Capacity reply.", "rules": [{"ifPromptContains": "LONG", "response": "Long done.", "delayMs": 4000}]})
    real_node = shutil.which("node", path="/usr/local/bin:/usr/bin:/bin")
    fake = os.path.join(scratch, "bin")
    os.makedirs(fake, exist_ok=True)
    with open(os.path.join(fake, "node"), "w") as f:
        f.write("#!/bin/sh\nexec %s \"$@\"\n" % real_node)
    with open(os.path.join(fake, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && { echo 10.9.0; exit 0; }\nexec %s \"$MOCK_AGENT_SCRIPT_PATH\"\n" % real_node)
    with open(os.path.join(fake, "claude"), "w") as f:
        f.write("#!/bin/sh\necho '2.1.309 (Claude Code)'\n")
    for n in ("node", "npx", "claude"):
        os.chmod(os.path.join(fake, n), stat.S_IRWXU)
    out = {}
    ids = {}
    genv = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    repo = os.path.join(scratch, "repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], env=genv, check=True)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("capacity\n")
    subprocess.run(["git", "-C", repo, "add", "."], env=genv, check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@x", "commit", "-q", "-m", "init"], env=genv, check=True)
    da = os.path.join(scratch, "a")
    os.makedirs(os.path.join(da, "home"), exist_ok=True)
    ea = dict(os.environ)
    ea.update({"PATH": fake + ":/usr/bin:/bin", "HOME": os.path.join(da, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(da, "workspaces"),
               "INTENTD_TCP_PORT": "0"})
    pa, sa = start(binary, da, ea, log)
    res(Conn(sa).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        a("settings.update", changes=[{"path": "agents.maxConcurrent", "value": 1}])
        info = b("remoteMachines.backendInfo")
        mint = a("executor.mint", backendId=info["backendId"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        b("remoteMachines.add", machineId=ids["MACHINE"], name="Machine A", hosts=["127.0.0.1"], port=a("system.status")["port"],
          fingerprint=a("server.pairingInfo")["certFingerprint"], credentialId=mint["credentialId"], token=mint["token"])
        ws = ids["WS"] = b("workspace.create", title="Capacity", repositoryPath=repo)["workspace"]["id"]
        created = b("agent.create", workspaceId=ws, provider="claude-code", name="Remote", placement={"target": "remote"})
        if not isinstance(created, dict):
            raise SystemExit("create failed: " + json.dumps(created))
        agent = ids["AGENT"] = created["agent"]["id"]
        # Machine A's only slot: a local agent in a long turn (busy, so nothing can be taken back).
        wsa = a("workspace.create", title="Local")["workspace"]["id"]
        local = ids["LOCAL"] = a("agent.create", workspaceId=wsa, provider="claude-code", name="Local", model="mock-model")["agent"]["id"]
        suba = Conn(sa)
        suba.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:process:evicted"]})
        suba.events(0.2)
        a("agent.sendMessage", agentId=local, workspaceId=wsa, content="LONG local")
        time.sleep(1.5)
        sub = Conn(sb)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed"]})
        sub.events(0.2)

        def turn(content):
            b("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 120
            while time.time() < deadline:
                if any(e["event"]["type"] in ("agent:idle", "agent:failed") and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                    return

        turn("while the slot is busy")
        got = b("agent.get", agentId=agent)["agent"]
        out["refused"] = got.get("placementError")
        seen_a = []
        deadline = time.time() + 30
        while time.time() < deadline:
            batch = [e["event"] for e in suba.events(0.4)]
            seen_a.extend(batch)
            if any(e["type"] == "agent:idle" and e["data"].get("agentId") == local for e in batch):
                break
        seen_a.clear()
        turn("after the local turn")
        seen_a.extend(e["event"] for e in suba.events(0.5))
        out["reclaimed"] = [[e["data"].get("agentId"), e["data"].get("reason")] for e in seen_a if e["type"] == "agent:process:evicted"]
        conv = b("agent.getConversation", agentId=agent)["messages"]
        out["reply"] = [[m["role"], "".join(x.get("text", "") for x in m["contentBlocks"])[:40]] for m in conv if m["role"] == "assistant"][-1:]
        out["placementAfter"] = b("agent.get", agentId=agent)["agent"].get("placementError")
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
