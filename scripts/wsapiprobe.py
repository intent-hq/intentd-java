#!/usr/bin/env python3
"""The workspace_api MCP tool end to end: the mock agent spawns `mcp-bridge`
from its --mcp-config and runs tools/call. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="WsApi")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock")["agent"]["id"]
    sub.events(0.3)
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please wsapi-test now")
    deadline = time.time() + 60
    idle = False
    while time.time() < deadline and not idle:
        idle = any(e["event"]["type"] == "agent:idle" for e in sub.events(0.5))
    conv = call("agent.getConversation", agentId=agent)
    reply = next((m for m in conv["messages"] if m["role"] == "assistant"), {"contentBlocks": []})
    results = []
    for b in reply["contentBlocks"]:
        if b.get("type") == "tool_result" or "output" in b and b.get("type") != "text":
            out = b.get("output")
            text = out if isinstance(out, str) else json.dumps(out)
            results.append(text)
    texts = [b.get("text") for b in reply["contentBlocks"] if b.get("type") == "text"]
    print(json.dumps({"idle": idle, "results": [re.sub(r"eval_script:\d+:\d+", "eval_script:L:C", r) for r in results],
                      "text": texts}))


if __name__ == "__main__":
    main()
