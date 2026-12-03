#!/usr/bin/env python3
"""The agent list's live overlay: isResponding, isWaitingOnTool, turnInFlight,
lastStreamActivityAt and contextUsage mid-turn, and what stays after the
turn. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

FLAGS = ("isResponding", "isWaitingOnTool", "turnInFlight", "isWaitingForOtherAgents")


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Lite")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Live")["agent"]["id"]
    find = lambda: next(a for a in call("agent.list", workspaceId=ws)["agents"] if a["id"] == agent)
    fresh = find()
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="lite-live please")
    mid = None
    deadline = time.time() + 60
    while time.time() < deadline:
        a = find()
        if a.get("isWaitingOnTool") and a.get("contextUsage"):
            mid = a
            break
        time.sleep(0.2)
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(1)
    after = find()
    out = {
        "fresh": [fresh.get(k) for k in FLAGS] + ["contextUsage" in fresh, "lastStreamActivityAt" in fresh],
        "mid": None if mid is None else [mid.get(k) for k in FLAGS] + [
            sorted(mid["contextUsage"]), mid["contextUsage"]["used"], mid["contextUsage"]["size"],
            isinstance(mid.get("lastStreamActivityAt"), str),
            mid.get("lastActivity") == mid.get("lastStreamActivityAt")],
        "after": [after.get(k) for k in FLAGS] + ["lastStreamActivityAt" in after,
                                                  (after.get("contextUsage") or {}).get("used")],
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
