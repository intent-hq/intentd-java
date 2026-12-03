#!/usr/bin/env python3
"""ws.agent.create (a watched sub-agent and a sponsored topLevel peer, option errors),
ws.agent.snapshot and ws.agent.resolveBlocker. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Creators")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Maker")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-agentcreate now")
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(2)
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    agents = {a["name"]: a for a in call("agent.list", workspaceId=ws)["agents"]}
    out = {"tool": tool[0][0]["text"] if tool else ""}
    for name in ("Kid", "Peer"):
        a = agents.get(name)
        if not a:
            continue
        first = call("agent.getConversation", agentId=a["id"], workspaceId=ws)["messages"][0]
        md = first.get("metadata") or {}
        out[name] = {"parent": a.get("parentAgentId") == agent, "background": (a.get("metadata") or {}).get("isBackground"),
                     "type": md.get("type"), "from": md.get("fromAgentId") == agent, "text": first["contentBlocks"][0]["text"][:90]}
    print(json.dumps(out).replace(ws, "WS").replace(agent, "MAKER"))


if __name__ == "__main__":
    main()
