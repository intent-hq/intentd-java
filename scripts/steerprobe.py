#!/usr/bin/env python3
"""Steering a running turn (PROTOCOL §5.5; intentd agent_manager/steer.rs, intent-acp steering.rs) on second daemons of
the binary under test with the mock ACP agent behind a fake npx: an adapter that advertises _session/steering makes
the agent steerable; agent.sendMessage priority "steer" during a turn sends the content with _session/steering, stores
a user row with messageMetadata.delivery "steer" (queued false) between the turn's output so far (persisted as its
own row) and the rest of the turn;
agent.sendQueuedMessageNow mode "steer" steers a queued entry the same way; a steer to an idle agent is an ordinary
send; a busy session whose adapter does not advertise steering refuses with steer-unsupported. Args: binary, scratch
dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def daemon(binary, scratch, name, behavior):
    d = os.path.join(scratch, name)
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_STEER_LOG": os.path.join(d, "steers.log"), "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    proc, sock = start(binary, d, env, open(os.path.join(d, "daemon.log"), "w"))
    return d, proc, sock


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    fake_toolchain(os.path.join(scratch, "bin"), os.path.join(scratch, "report"))
    out = {}
    d, proc, sock = daemon(binary, scratch, "steerable", {"response": "Plain.", "steering": {"advertise": True, "holdOn": "HOLD"}})
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Steer")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Steered", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def wait_idle(limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.3)):
                    return True
            return False

        def rows():
            return [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text").strip(),
                     (m.get("metadata") or {}).get("delivery")] for m in call("agent.getConversation", agentId=agent)["messages"]]

        idle = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello", priority="steer")
        wait_idle()
        out["idleSteer"] = [idle.get("queued"), rows()[-1]]
        g = call("agent.getSession", agentId=agent, workspaceId=ws)
        out["steerable"] = g.get("steerable", (g.get("session") or {}).get("steerable"))
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="HOLD this turn")
        time.sleep(1.5)
        steered = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="go left", priority="steer")
        wait_idle()
        out["steer"] = [steered.get("queued"), bool(steered.get("messageId")), "turnId" in steered, rows()[-3:]]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="HOLD again")
        time.sleep(1.5)
        queued = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="go right")
        now = call("agent.sendQueuedMessageNow", agentId=agent, workspaceId=ws, messageId=queued["queuedMessage"]["id"], mode="steer")
        wait_idle()
        out["sendNowSteer"] = [queued.get("queued"), now.get("queued"), rows()[-3:]]
        out["steerLog"] = [json.loads(line) for line in open(os.path.join(d, "steers.log"))]
    finally:
        stop(binary, d, proc)
    d, proc, sock = daemon(binary, scratch, "plain", {"response": "Plain.", "steering": {"holdOn": "HOLD"}})
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="NoSteer")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Plain", model="mock-model")["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="HOLD this turn")
        time.sleep(1.5)
        r = Conn(sock).call("agent.sendMessage", {"agentId": agent, "workspaceId": ws, "content": "steer me", "priority": "steer"})
        e = r.get("error") or {}
        g = call("agent.getSession", agentId=agent, workspaceId=ws)
        out["unsupported"] = [e.get("code"), (e.get("data") or {}).get("code"), g.get("steerable", (g.get("session") or {}).get("steerable"))]
        call("agent.stop", agentId=agent, workspaceId=ws)
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
