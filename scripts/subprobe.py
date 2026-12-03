#!/usr/bin/env python3
"""ws.event.subscribe end to end: the mock agent subscribes through workspace_api, two note writes
become one batched [WORKSPACE EVENTS] wake with event_notification metadata. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn
c = Conn(sys.argv[1]); sub = Conn(sys.argv[1])
sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
call = lambda m, **p: c.call(m, p).get("result")
ws = call("workspace.create", title="Subs")["workspace"]["id"]
agent = call("agent.create", workspaceId=ws, provider="mock")["agent"]["id"]
def wait_idle(n):
    seen = 0; deadline = time.time() + 60
    while time.time() < deadline:
        for e in sub.events(0.5):
            if e["event"]["type"] == "agent:idle":
                seen += 1
                if seen >= n:
                    return True
    return False
call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please wsapi-subscribe now")
first = wait_idle(1)
call("note.create", workspaceId=ws, title="Wake me", content="x")
call("note.create", workspaceId=ws, title="Me too", content="y")
second = wait_idle(1)
conv = call("agent.getConversation", agentId=agent)
users = [m for m in conv["messages"] if m["role"] == "user"]
wake = users[-1] if len(users) > 1 else None
res = [b.get("output") for m in conv["messages"] if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
meta = (wake or {}).get("metadata") or {}
out = {"first": first, "second": second, "tool": res[:1],
       "wakeText": "".join(b.get("text", "") for b in (wake or {}).get("contentBlocks", [])),
       "meta": {k: meta.get(k) for k in ("type", "eventCount", "eventTypes")},
       "eventKeys": list(meta.get("events", [{}])[0].keys()) if meta.get("events") else None}
print(json.dumps(out))
