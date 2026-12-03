#!/usr/bin/env python3
"""ws.app.agents.* from an Assistant agent: list (paging, links), readConversation turn windows,
getMessageBlock, ws.app.chats.* (list, read, rename, scheduled delete and its cancel), ws.app.mcp.*, send (an "Assistant" chief_message with its source link), ask (send plus a
completion watch) and waitFor errors; the target receives the message. Args: sock, scratch dir."""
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

    def wait_idle(agent, secs=60):
        deadline = time.time() + secs
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                return

    ws = call("workspace.create", title="Targets")["workspace"]["id"]
    target = call("agent.create", workspaceId=ws, provider="mock", name="AppTarget")["agent"]["id"]
    call("agent.sendMessage", agentId=target, workspaceId=ws, content="hello there")
    wait_idle(target)
    other = call("agent.create", workspaceId="__chief__", provider="mock", name="Other")["agent"]["id"]
    call("agent.sendMessage", agentId=other, workspaceId="__chief__", content="hello there")
    wait_idle(other)
    chief = call("agent.create", workspaceId="__chief__", provider="mock", name="Chief")["agent"]["id"]
    call("agent.sendMessage", agentId=chief, workspaceId="__chief__", content="wsapi-appagents now")
    wait_idle(chief, 90)
    conv = call("agent.getConversation", agentId=chief, workspaceId="__chief__")["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    time.sleep(4)
    tconv = call("agent.getConversation", agentId=target, workspaceId=ws)["messages"]
    received = [[m["contentBlocks"][0]["text"][:28], (m.get("metadata") or {}).get("type"), (m.get("metadata") or {}).get("fromAgentName")]
                for m in tconv if m["role"] == "user" and (m.get("metadata") or {}).get("type") == "chief_message"]
    out = {"tool": tool[0][0]["text"] if tool else "", "chats": tool[1][0]["text"] if len(tool) > 1 else "",
           "mcp": tool[2][0]["text"] if len(tool) > 2 else "", "received": received}
    print(json.dumps(out).replace(ws, "WS").replace(target, "TARGET").replace(chief, "CHIEF").replace(other, "OTHER"))


if __name__ == "__main__":
    main()
