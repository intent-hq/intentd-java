#!/usr/bin/env python3
"""Implicit agent-initiated (harness-wake) turns (monorepo#855, #3262; intentd agent_session.rs run_harness_wake_turn,
agent_manager.rs wake listener) on a second daemon of the binary under test with the mock ACP agent behind a fake npx:
out-of-turn session/update chunks on an idle agent open a turn (agent:stream:start reason harness-wake), are persisted
as one assistant row, and end with agent:stream:end and agent:idle reason harness_wake_complete; a whitespace-only wake
on a root agent ends with emptyWakeResponse and raises a blocker. Args: binary, scratch dir."""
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
    trigger = os.path.join(scratch, "wake-trigger")
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "Started it."}),
                "MOCK_AGENT_WAKE_TRIGGER_FILE": trigger, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Wakes")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Waker", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:stream:start", "agent:stream:end"]})
        sub.events(0.2)

        def wait_idle(limit=30):
            seen = []
            deadline = time.time() + limit
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] == "agent:idle" for e in batch):
                    break
            return [[e["type"], e["data"].get("reason"), "messageId" in e["data"], e["data"].get("emptyWakeResponse")] for e in seen]

        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="WAKE-ME start a background task")
        wait_idle()
        with open(trigger + ".tmp", "w") as f:
            f.write("@wake 1 WAKE-ME\nBackground task finished. \nAll done.\n")
        os.replace(trigger + ".tmp", trigger)
        out["wake"] = wait_idle()
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["rows"] = [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text")] for m in conv]
        with open(trigger + ".tmp", "w") as f:
            f.write("@wake 2 WAKE-ME\n<NEWLINE_ONLY>\n")
        os.replace(trigger + ".tmp", trigger)
        out["emptyWake"] = wait_idle()
        meta = call("agent.get", agentId=agent)["agent"].get("metadata") or {}
        out["emptyAttention"] = [meta.get("attentionRequestKind"), (meta.get("attentionRequestReason") or "")[:40]]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
