#!/usr/bin/env python3
"""ws.agent.watch end to end: a watcher agent watches a slow agent through workspace_api, the
target's completion wakes the watcher once with the completion text. Args: sock, scratch dir."""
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
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:subscriptions-changed"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Watch")["workspace"]["id"]
    mk = lambda name: call("agent.create", workspaceId=ws, provider="mock", name=name)["agent"]["id"]
    watcher, target, idle = mk("Watcher"), mk("Target"), mk("Idle")
    call("agent.sendMessage", agentId=idle, workspaceId=ws, content="quick hello")
    deadline = time.time() + 30
    while time.time() < deadline and not any(
            e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == idle for e in sub.events(0.5)):
        pass
    call("agent.sendMessage", agentId=target, workspaceId=ws, content="slow-target please")
    call("agent.sendMessage", agentId=watcher, workspaceId=ws, content="wsapi-watch now")
    seen = []
    deadline = time.time() + 60
    while time.time() < deadline:
        for e in sub.events(0.5):
            ev = e["event"]
            seen.append((ev["type"], ev["data"].get("agentId"), ev["data"].get("isWaitingForOtherAgents")))
        idles = [s for s in seen if s[0] == "agent:idle"]
        if sum(1 for s in idles if s[1] == watcher) >= 2:
            break
    conv = call("agent.getConversation", agentId=watcher)
    users = [m for m in conv["messages"] if m["role"] == "user"]
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    wake = users[1] if len(users) > 1 else None
    text = "".join(b.get("text", "") for b in (wake or {}).get("contentBlocks", []))
    names = {watcher: "W", target: "T", idle: "I"}
    sub_changes = [(names.get(a, a), w) for t, a, w in seen if t == "agent:subscriptions-changed"]
    out = {"tool": tool[:1], "toolCount": len(tool), "roles": [m["role"] for m in conv["messages"]], "wakes": len(users) - 1,
           "wake": re.sub(r"agent-[0-9a-f-]{36}", lambda m: names.get(m.group(0), "X"), text),
           "wakeMeta": ((wake or {}).get("metadata") or {}).get("eventTypes"),
           "subscriptionsChanged": sub_changes,
           "watcherIdleWaiting": [w for t, a, w in seen if t == "agent:idle" and a == watcher]}
    s = json.dumps(out)
    for k, v in names.items():
        s = s.replace(k, v)
    print(s)


if __name__ == "__main__":
    main()
