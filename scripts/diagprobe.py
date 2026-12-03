#!/usr/bin/env python3
"""agent.diagnostics over RPC (summary, agent rows, filters, row limit,
param error) and ws.agent.diagnostics from an agent with a watched child.
Args: sock, scratch dir."""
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
    err = lambda m, **p: (c.call(m, p).get("error") or {}).get("message")
    ws = call("workspace.create", title="Diagnose")["workspace"]["id"]
    doctor = call("agent.create", workspaceId=ws, provider="mock", name="Doctor")["agent"]["id"]
    call("agent.sendMessage", agentId=doctor, workspaceId=ws, content="wsapi-diag now")
    deadline = time.time() + 90
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == doctor for e in sub.events(0.5)):
        pass
    time.sleep(1)
    conv = call("agent.getConversation", agentId=doctor, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    d = call("agent.diagnostics", workspaceId=ws)
    g = d["diagnostics"]
    row = next(a for a in g["agents"] if a["id"] == doctor)
    lim = call("agent.diagnostics", workspaceId=ws, limit=1)["diagnostics"]
    task = call("agent.diagnostics", workspaceId=ws, taskNoteId="nope")["diagnostics"]
    out = {
        "binding": tool[0][0]["text"] if tool else "",
        "rpc": [d["ok"], sorted(g), g["summary"]["agents"], g["rowLimit"], g["truncated"], g["deliveryStats"]["totalDeliveries"]],
        "row": [row["name"], row["status"], row["messageCount"] >= 2, row["presentInBackend"], row["pendingInitialResponse"],
                sorted(k for k in row if k not in ("lastStreamActivityAt", "subscriptionCount"))],
        "limit": [lim["rowLimit"], lim["truncated"].get("agents"), len(lim["agents"])],
        "task": [task["filters"], task["summary"]["agents"], task["agents"]],
        "errors": [err("agent.diagnostics")],
    }
    print(json.dumps(out).replace(ws, "WS").replace(doctor, "DOCTOR"))


if __name__ == "__main__":
    main()
