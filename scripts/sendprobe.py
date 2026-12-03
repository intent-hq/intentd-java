#!/usr/bin/env python3
"""ws.agent.send end to end: a parent sends queued messages to a busy child through workspace_api
(one pending message per sender, replacePending swaps it); the child then works through its queue.
Args: sock, scratch dir."""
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
    ws = call("workspace.create", title="Send")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-send-parent now")
    idles = []
    deadline = time.time() + 60
    child = None
    while time.time() < deadline:
        for e in sub.events(0.5):
            idles.append(e["event"]["data"]["agentId"])
        agents = call("agent.list", workspaceId=ws)["agents"]
        child = next((a["id"] for a in agents if a["id"] != parent), None)
        if child and idles.count(child) >= 1 and not call("agent.getQueue", agentId=child, workspaceId=ws).get("queue"):
            break
    conv = call("agent.getConversation", agentId=parent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    cconv = call("agent.getConversation", agentId=child) if child else {"messages": []}
    received = ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in cconv["messages"] if m["role"] == "user"]
    out = json.dumps({"tool": tool[:1], "childReceived": received[1:]})
    print(out.replace(parent, "PARENT").replace(child or "-", "CHILD"))


if __name__ == "__main__":
    main()
