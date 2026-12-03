#!/usr/bin/env python3
"""ws.agent.delegate end to end: a parent delegates a task note through workspace_api; the child
gets the task-note first message, the task is assigned, and the child's completion wakes the parent
once. Args: sock, scratch dir."""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:created"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Delegate")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-delegate now")
    idles = []
    deadline = time.time() + 60
    while time.time() < deadline and idles.count(parent) < 2:
        for e in sub.events(0.5):
            if e["event"]["type"] == "agent:idle":
                idles.append(e["event"]["data"]["agentId"])
    agents = call("agent.list", workspaceId=ws)["agents"]
    child = next((a for a in agents if a["id"] != parent), None)
    names = {parent: "PARENT"}
    if child:
        names[child["id"]] = "CHILD"
    conv = call("agent.getConversation", agentId=parent)
    users = [m for m in conv["messages"] if m["role"] == "user"]
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    wake = users[1] if len(users) > 1 else None
    first = None
    if child:
        cconv = call("agent.getConversation", agentId=child["id"])
        cu = next((m for m in cconv["messages"] if m["role"] == "user"), None)
        first = {"text": "".join(b.get("text", "") for b in cu["contentBlocks"]),
                 "meta": {k: (cu.get("metadata") or {}).get(k) for k in ("type", "fromAgentId", "fromAgentName")}}
    out = {"tool": tool[:1], "wakes": len(users) - 1,
           "wake": "".join(b.get("text", "") for b in (wake or {}).get("contentBlocks", [])),
           "child": child and {"parentAgentId": child.get("parentAgentId"), "name": child.get("name")},
           "firstMessage": first}
    s = json.dumps(out)
    for k, v in names.items():
        s = s.replace(k, v)
    s = re.sub(r'\(ID: [0-9a-f-]{36}\)', '(ID: NOTE)', s)
    print(s)


if __name__ == "__main__":
    main()
