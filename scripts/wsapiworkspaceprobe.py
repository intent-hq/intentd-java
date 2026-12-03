#!/usr/bin/env python3
"""ws.workspace.* (workspace_api bindings) end to end through workspace_api: info, details (setup status, lineage keys),
setTitle (skip / userRequested / unknown option), setStatusMessage (done, length), setAgentName,
the not-yet-available methods. Args: sock, scratch dir."""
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
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="WsProbe")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-workspace now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"]["agentId"] == parent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=parent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    text = tool[0][0]["text"] if tool else ""
    text = re.sub(r'finishedAt: "[^"]*"', 'finishedAt: "T"', text).replace(ws, "WS")
    text = re.sub(r"branch: [a-z]+-[a-z]+", "branch: B", text)
    print(json.dumps({"steps": text}))


if __name__ == "__main__":
    main()
