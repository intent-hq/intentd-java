#!/usr/bin/env python3
"""ws.app.* bindings: the Assistant-only gate (a normal workspace), ui.navigate/highlight/targets with
their app:ui-* events, proposal.show, settings.list/get/propose and specialists.list/get/propose
from an Assistant agent; the turn records the shown proposals as pending. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def run(call, sub, ws, name):
    agent = call("agent.create", workspaceId=ws, provider="mock", name=name)["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-app now")
    seen = []
    deadline = time.time() + 90
    while time.time() < deadline:
        evs = [e["event"] for e in sub.events(0.5)]
        seen += evs
        if any(e["type"] == "agent:idle" and e["data"].get("agentId") == agent for e in evs):
            break
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    cards = [json.loads(b["resource"]["text"])["kind"] for m in conv if m["role"] == "assistant" for b in m["contentBlocks"]
             if b.get("type") == "resource" and b["resource"].get("mimeType", "").endswith("proposal+json")]
    md = call("agent.get", agentId=agent, workspaceId=ws)["agent"].get("metadata") or {}
    return agent, tool[0][0]["text"] if tool else "", seen, cards, len(md.get("pendingProposals") or [])


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "app:ui-navigate", "app:ui-highlight"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Normal")["workspace"]["id"]
    _, normal, _, _, _ = run(call, sub, ws, "Normal")
    agent, chief, seen, cards, pending = run(call, sub, "__chief__", "Chief")
    ui = [[e["type"], e["data"]] for e in seen if e["type"].startswith("app:ui")]
    print(json.dumps({"normal": normal, "chief": chief, "ui": ui, "cards": cards, "pending": pending}).replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
