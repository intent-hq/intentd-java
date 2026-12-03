#!/usr/bin/env python3
"""ws.script.monitorsPage and scriptMonitor.list { view: "summary" }: summary rows, keyset cursor
pages, the option errors. Args: sock, scratch dir."""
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
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    folder = tempfile.mkdtemp(dir=sys.argv[2])
    ws = call("workspace.create", title="Monitor pages", plainFolder=True, repositoryPath=folder)["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Pager")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-monpage now")
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    wire = call("scriptMonitor.list", workspaceId=ws, view="summary", limit=5)
    bad = call("scriptMonitor.list", workspaceId=ws, view="other")
    print(json.dumps({"tool": tool[0][0]["text"] if tool else "", "wire": [wire.get("view"), len(wire.get("monitors", []))], "bad": bad}).replace(ws, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
