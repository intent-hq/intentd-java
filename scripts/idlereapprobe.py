#!/usr/bin/env python3
"""Idle agent reaping (§5.6/§6.7; intentd spawn_idle_reap_loop / evict_idle_older_than, monorepo#3040) on a second
daemon of the binary under test with the mock ACP agent behind a fake npx and INTENTD_IDLE_REAP_MS: an agent whose
provider process stays idle past the TTL is evicted (agent:process:evicted reason idle-ttl with used and cap) and its
next turn runs on a fresh process; a busy agent is never reaped mid-turn. Args: binary, scratch dir."""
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
    pids = os.path.join(d, "pids")
    behavior = {"response": "Done.", "rules": [{"ifPromptContains": "LONG", "response": "Long done.", "delayMs": 4000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PID_FILE": pids, "INTENTD_IDLE_REAP_MS": "1500", "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Reap")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Sleepy", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:process:evicted"]})
        sub.events(0.2)
        seen = []

        def wait(kind, limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] == kind for e in batch):
                    return True
            return False

        spawned = lambda: sum(1 for _ in open(pids)) if os.path.exists(pids) else 0
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="first")
        wait("agent:idle")
        evicted = wait("agent:process:evicted", 15)
        ev = next((e["data"] for e in seen if e["type"] == "agent:process:evicted"), {})
        out["evicted"] = [evicted, ev.get("reason"), isinstance(ev.get("used"), int), isinstance(ev.get("cap"), int) and ev.get("cap") > 0]
        seen.clear()
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="LONG second")
        wait("agent:idle")
        out["busyKept"] = [sum(1 for e in seen if e["type"] == "agent:process:evicted"), spawned()]
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["rows"] = [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text")] for m in conv]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
