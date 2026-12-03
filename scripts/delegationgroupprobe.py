#!/usr/bin/env python3
"""ws.agent.delegate waitMode after_all: two children, one aggregated wake when both settle. Args: sock, scratch dir."""
import json, re, sys, time
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn
c = Conn(sys.argv[1]); sub = Conn(sys.argv[1])
sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
call = lambda m, **p: c.call(m, p).get("result")
ws = call("workspace.create", title="Group")["workspace"]["id"]
parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-group now")
idles = []; deadline = time.time() + 60
while time.time() < deadline and idles.count(parent) < 2:
    for e in sub.events(0.5):
        idles.append(e["event"]["data"]["agentId"])
time.sleep(1)
conv = call("agent.getConversation", agentId=parent)
users = ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in conv["messages"] if m["role"] == "user"]
meta = [(m.get("metadata") or {}).get("eventTypes") for m in conv["messages"] if m["role"] == "user"]
print(json.dumps({"wakes": len(users) - 1, "wake": re.sub(r"agent-[0-9a-f-]{36}", "ID", users[1]) if len(users) > 1 else None, "meta": meta[1:]}))
