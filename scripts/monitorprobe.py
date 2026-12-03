#!/usr/bin/env python3
"""ws.script.monitor (workspace_api bindings): the start auto-monitor, a pattern monitor that replaces
it, the option errors, the list and details reads, and the owner wakes when a run finishes or an
output line matches. Args: sock, scratch dir."""
import json
import os
import re
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["scriptMonitor:registered", "scriptMonitor:completed",
                                                 "scriptMonitor:triggered", "scriptMonitor:cancelled"]})
    call = lambda m, **p: c.call(m, p).get("result")
    os.makedirs(sys.argv[2], exist_ok=True)
    folder = tempfile.mkdtemp(dir=sys.argv[2])
    ws = call("workspace.create", title="Monitors", plainFolder=True, repositoryPath=folder)["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Watcher")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-monitor now")
    kinds = []
    wakes = []
    deadline = time.time() + 60
    while time.time() < deadline and len(wakes) < 2:
        for e in sub.events(0.5):
            kinds.append(e["event"]["type"].split(":")[1] + ":" + e["event"]["data"]["monitor"]["scriptId"])
        conv = call("agent.getConversation", agentId=agent)
        wakes = [b.get("text", "") for m in conv["messages"] if m["role"] == "user"
                 for b in m["contentBlocks"] if b.get("type") == "text" and b.get("text", "").startswith("Script ")]
    slow_out = call("script.output", workspaceId=ws, scriptId="slow-1")
    c.call("script.stop", {"workspaceId": ws, "scriptId": "slow-1"})
    conv = call("agent.getConversation", agentId=agent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    mask = lambda s: re.sub(r'"(startedAt|stoppedAt)":"[^"]*"', r'"\1":"T"', re.sub(r"run [0-9a-f-]{36}", "run R", s))
    out = json.dumps({"steps": tool[0][0]["text"] if tool else "", "wakes": sorted(mask(w) for w in wakes),
                      "events": sorted(set(kinds)), "slowOutput": slow_out})
    print(out.replace(ws, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
