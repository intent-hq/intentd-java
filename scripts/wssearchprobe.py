#!/usr/bin/env python3
"""Workspace search: ws.app.workspaces.search from an Assistant agent (title and note matches,
links, limit/truncated, pr, repository filter, argument errors) and ws.crossWorkspace.search from
a workspace without a repository. Args: sock, scratch dir."""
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

    def run(ws, name):
        agent = call("agent.create", workspaceId=ws, provider="mock", name=name)["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-wssearch now")
        deadline = time.time() + 90
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                break
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
        tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
        return tool[0][0]["text"] if tool else ""

    a = call("workspace.create", title="Zq zqlogin bug fix")["workspace"]["id"]
    b = call("workspace.create", title="Zq docs")["workspace"]["id"]
    call("workspace.create", title="Zq unrelated")
    call("note.create", workspaceId=b, title="Flaky test", content="the flaky zqlogin test fails on CI")
    out = {"normal": run(a, "Searcher"), "chief": run("__chief__", "Finder")}
    print(json.dumps(out).replace(a, "WSA").replace(b, "WSB"))


if __name__ == "__main__":
    main()
