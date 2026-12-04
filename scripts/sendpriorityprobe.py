#!/usr/bin/env python3
"""agent.sendMessage priority (PROTOCOL §5.5; intentd lib.rs agent_send_message, agent_manager.rs
interrupt_send_message, steer.rs steer_send_message) on a second daemon of the binary under test with the mock ACP
agent behind a fake npx: priority "interrupt" on a busy agent preempts the running turn (agent:stream:end interrupted,
preempted_by_message, by the user) and streams at once (queued false); the same interrupt messageId twice is
deduplicated; "steer" on a busy agent is refused with steer-unsupported (nothing queued); a normal send on a busy
agent queues; "interrupt" on an idle agent is a normal send. Args: binary, scratch dir."""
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
    prompts = os.path.join(scratch, "prompts.log")
    behavior = {"response": "Done.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "rules": [{"ifPromptContains": "SLOW", "response": "Slow.", "delayMs": 6000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0", "INTENTD_DEQUEUE_WAIT_MIN_MS": "300"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        raw = lambda m, **p: Conn(sock).call(m, p)
        ws = ids["WS"] = call("workspace.create", title="Priority")["workspace"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Busy", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:stream:end"]})
        sub.events(0.2)
        seen = []

        def pump(t=0.3):
            seen.extend(e["event"] for e in sub.events(t) if e["event"]["data"].get("agentId") == agent)

        def wait_for(kind, n=1, limit=60):
            deadline = time.time() + limit
            while time.time() < deadline and sum(1 for e in seen if e["type"] == kind) < n:
                pump()

        idle = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="idle interrupt", priority="interrupt")
        out["idleInterrupt"] = idle.get("queued")
        wait_for("agent:idle", 1)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="SLOW one")
        deadline = time.time() + 60
        while time.time() < deadline and not (os.path.exists(prompts) and "SLOW one" in open(prompts).read()):
            pump()
        time.sleep(0.5)
        steer = raw("agent.sendMessage", agentId=agent, workspaceId=ws, content="steer me", priority="steer")
        err = steer.get("error") or {}
        out["steer"] = [err.get("code"), err.get("message"), err.get("data")]
        normal = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="normal queued")
        out["normalQueued"] = normal.get("queued")
        q = call("agent.getQueue", agentId=agent, workspaceId=ws)
        out["queueBefore"] = [m.get("content") for m in q.get("queue") or q.get("messages") or []]
        first = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="interrupt now", priority="interrupt", messageId="user-msg-int-1")
        dup = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="interrupt now", priority="interrupt", messageId="user-msg-int-1")
        out["interrupt"] = [first.get("queued"), first.get("messageId"), dup.get("deduplicated"), dup.get("queued")]
        wait_for("agent:idle", 3, 60)
        pump(1.0)
        intr = [e["data"] for e in seen if e["type"] == "agent:stream:end" and e["data"].get("stopReason") == "interrupted"]
        out["interrupted"] = [[x.get("interruptReason"), (x.get("interruptedBy") or {}).get("kind")] for x in intr]
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["users"] = [(m["contentBlocks"][0].get("text") or "").split("\n")[0] for m in conv if m["role"] == "user"]
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line).get("text") or "" for line in open(prompts)]
    out["prompts"] = [next((w for w in ("idle interrupt", "SLOW one", "interrupt now", "normal queued", "steer me") if w in t), None) for t in logged]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
