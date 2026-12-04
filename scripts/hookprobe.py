#!/usr/bin/env python3
"""ws.hook.* and the wire hook.* methods: schedule validation, an immediate dispatch, carried
hookState, a cron hook, cancel, runNow and the owner wakes. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "hook:scheduled", "hook:run-started",
                                                 "hook:run-completed", "hook:dispatched", "hook:cancelled"]})
    call = lambda m, **p: c.call(m, p)
    ws = call("workspace.create", title="Hooks")["result"]["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Owner")["result"]["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-hook now")
    seen = []

    def wait(pred, secs):
        deadline = time.time() + secs
        while time.time() < deadline:
            for e in sub.events(0.3):
                seen.append(e["event"])
                if pred(e["event"]):
                    return True
        return False

    # The first turn, then the queued "Immediate" dispatch wake turn. The wake turn starts as the first ends,
    # so the pair ends with one agent:idle (a queue that drains at once emits no interim idle).
    idles = lambda: sum(1 for e in seen if e["type"] == "agent:idle" and e["data"].get("agentId") == agent)
    wait(lambda e: idles() >= 1, 60)
    listed = call("hook.list", workspaceId=ws)["result"]
    counter = [h for h in listed["hooks"] if h["name"] == "Counter"]
    bad_ws = call("hook.list").get("error", {}).get("message")
    bad_limit = call("hook.list", workspaceId=ws, limit=0).get("error", {}).get("message")
    run_now = call("hook.runNow", workspaceId=ws, hookId=counter[0]["hookId"])["result"] if counter else None
    wait(lambda e: idles() >= 2, 60)
    after = call("hook.list", workspaceId=ws, includeRetired=True)["result"]["hooks"]
    conv = call("agent.getConversation", agentId=agent)["result"]
    wakes = [b.get("text", "") for m in conv["messages"] if m["role"] == "user"
             for b in m["contentBlocks"] if b.get("type") == "text" and b.get("text", "").startswith("[Background hook")]
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    steps = tool[0][0]["text"] if tool else None
    hook_events = [e["type"] for e in seen if e["type"].startswith("hook:")]
    out = json.dumps({
        "steps": steps,
        "wire": {"names": [h["name"] for h in listed["hooks"]], "badWs": bad_ws, "badLimit": bad_limit,
                 "runNow": bool(run_now and run_now.get("ok"))},
        "after": [[h["name"], h["state"], h.get("runCount"), h.get("dispatchCount")] for h in after],
        "wakes": wakes,
        "events": hook_events,
    })
    for h in after:
        out = out.replace(h["hookId"], h["name"].upper())
    print(out)


if __name__ == "__main__":
    main()
