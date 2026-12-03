#!/usr/bin/env python3
"""ws.agent.stop / delete / removeQueuedMessage / listSpecialists end to end: a parent ends its own
sub-agents through workspace_api. Args: sock, scratch dir."""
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
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:retired", "agent:deleted"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="End")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-end-parent now")
    seen = []
    deadline = time.time() + 60
    while time.time() < deadline:
        for e in sub.events(0.5):
            ev = e["event"]
            seen.append((ev["type"], ev["data"].get("agentId"), ev["data"].get("reason")))
        if any(t == "agent:idle" and a == parent for t, a, _ in seen):
            break
    conv = call("agent.getConversation", agentId=parent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    text = tool[0][0]["text"] if tool else ""
    text = re.sub(r"agent-[0-9a-f-]{36}", "AGENT", text)
    text = re.sub(r"user-msg-[0-9a-f-]{36}", "MSG", text)
    lifecycle = sorted({(t, r and r.replace(parent, "PARENT")) for t, a, r in seen
                        if t in ("agent:retired", "agent:deleted") and a != parent}, key=lambda x: (x[0], x[1] or ""))
    print(json.dumps({"steps": text, "lifecycle": lifecycle}))


if __name__ == "__main__":
    main()
