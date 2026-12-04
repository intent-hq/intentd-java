#!/usr/bin/env python3
"""Process slot cap admission (intentd agent_manager.rs acquire, slot cap only) on a second daemon of the binary under
test with the mock ACP agent behind a fake npx and agents.maxConcurrent = 1: a second agent's spawn evicts the first
agent's idle process (agent:process:evicted reason slots); while the only slot runs a turn a new spawn waits
(agent:process:queued) and is admitted when the turn ends (the idle process is evicted, then agent:process:resumed).
Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Done.", "rules": [{"ifPromptContains": "LONG", "response": "Long done.", "delayMs": 3000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "INTENTD_IDLE_REAP_MS"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        call("settings.update", changes=[{"path": "agents.maxConcurrent", "value": 1}])
        ws = call("workspace.create", title="Slots")["workspace"]["id"]
        a = ids["ALPHA"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Alpha", model="mock-model")["agent"]["id"]
        b = ids["BETA"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Beta", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:process:evicted", "agent:process:queued", "agent:process:resumed"]})
        sub.events(0.2)
        seen = []

        def idle_of(agent, limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3)]
                seen.extend(batch)
                if any(e["type"] == "agent:idle" and e["data"].get("agentId") == agent for e in batch):
                    return True
            return False

        def process_events():
            rows = [[e["type"].split(":")[-1], e["data"].get("agentId"), e["data"].get("reason"), e["data"].get("cap")] for e in seen if e["type"].startswith("agent:process:")]
            seen.clear()
            return rows

        call("agent.sendMessage", agentId=a, workspaceId=ws, content="first")
        idle_of(a)
        out["firstSpawn"] = process_events()
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="second")
        idle_of(b)
        out["evictForSpawn"] = process_events()
        call("agent.sendMessage", agentId=a, workspaceId=ws, content="LONG third")
        time.sleep(1.5)
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="fourth")
        idle_of(a)
        idle_of(b)
        out["queuedThenResumed"] = process_events()
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
