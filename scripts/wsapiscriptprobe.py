#!/usr/bin/env python3
"""ws.script.* (workspace_api bindings): create with its argument errors, run with plain-text
output, status, list, listPage, archive and the run timeout ceiling. Args: sock, scratch dir."""
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    os.makedirs(sys.argv[2], exist_ok=True)
    folder = tempfile.mkdtemp(dir=sys.argv[2])
    ws = call("workspace.create", title="Scripts", plainFolder=True, repositoryPath=folder)["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Scripter")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-script now")
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"]["agentId"] == agent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=agent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    print(json.dumps({"steps": tool[0][0]["text"] if tool else ""}).replace(ws, "WS"))


if __name__ == "__main__":
    main()
