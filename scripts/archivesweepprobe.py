#!/usr/bin/env python3
"""The archive sweep (intentd lib.rs archive tail, agent_resources.rs, notify_owners_of_archived_watches): an agent
(the mock provider's wsapi-hook rule) owns an active background hook; archiving its workspace cancels the hook
silently, and the owner gets ONE "[SYSTEM NOTICE] ..." wake naming it (type workspace_archive_wake), parked behind the
archived gate: nothing reaches the agent while the workspace is archived; unarchive delivers it. Args: sock, scratch."""
import json
import sys
import time

sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p)
    ws = call("workspace.create", title="Archive sweep")["result"]["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Owner")["result"]["agent"]["id"]
    idles = []

    def wait(n, secs):
        deadline = time.time() + secs
        while time.time() < deadline and len(idles) < n:
            for e in sub.events(0.3):
                if e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent:
                    idles.append(1)
        return len(idles) >= n

    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-hook now")
    wait(2, 90)
    listed = call("hook.list", workspaceId=ws)["result"]["hooks"]
    active = [h["name"] for h in listed if h["state"] in ("scheduled", "running")]
    call("workspace.archive", workspaceId=ws)
    time.sleep(1.5)
    hooks = call("hook.list", workspaceId=ws, includeRetired=True)["result"]["hooks"]

    def notices():
        conv = call("agent.getConversation", agentId=agent)["result"]["messages"]
        return [b.get("text", "") for m in conv if m["role"] == "user" for b in m["contentBlocks"]
                if b.get("type") == "text" and b.get("text", "").startswith("[SYSTEM NOTICE] This workspace was archived")]

    parked = notices()
    queue = call("agent.getQueue", agentId=agent).get("result") or {}
    call("workspace.unarchive", workspaceId=ws)
    wait(3, 60)
    after = notices()
    out = {
        "activeBefore": sorted(active),
        "cancelled": sorted([h["name"], h["state"]] for h in hooks if h["name"] in active),
        "parked": [len(parked), len(queue.get("queue") or queue.get("messages") or [])],
        "delivered": [len(after), [t.split("\n\n[SYSTEM NOTE]")[0] for t in after]],
    }
    text = json.dumps(out)
    for h in hooks:
        text = text.replace(h["hookId"], h["name"].upper())
    print(text)


if __name__ == "__main__":
    main()
