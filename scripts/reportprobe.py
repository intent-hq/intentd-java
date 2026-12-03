#!/usr/bin/env python3
"""ws.agent.reportToParent end to end: a delegated child reports, then settles inside the report
debounce (set to 2 s): the parent gets ONE wake carrying the report and both events.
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
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:updated"]})
    call = lambda m, **p: c.call(m, p).get("result")
    call("settings.update", changes=[{"path": "agents.reportToParentDebounceSeconds", "value": 2}])
    ws = call("workspace.create", title="Report")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-report-parent now")
    idles, updated = [], []
    deadline = time.time() + 60
    while time.time() < deadline and idles.count(parent) < 2:
        for e in sub.events(0.5):
            ev = e["event"]
            if ev["type"] == "agent:idle":
                idles.append(ev["data"]["agentId"])
            elif "completionReportLength" in ev["data"]:
                updated.append(ev["data"]["completionReportLength"])
    time.sleep(3)
    agents = call("agent.list", workspaceId=ws)["agents"]
    child = next((a for a in agents if a["id"] != parent), None)
    names = {parent: "PARENT"}
    if child:
        names[child["id"]] = "CHILD"
    conv = call("agent.getConversation", agentId=parent)
    users = [m for m in conv["messages"] if m["role"] == "user"]
    ptool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
             for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    ctool = []
    if child:
        cconv = call("agent.getConversation", agentId=child["id"])
        ctool = [b.get("output") for m in cconv["messages"] if m["role"] == "assistant"
                 for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    wakes = users[1:]
    out = {"parentTool": ptool[:1], "childTool": ctool[:1], "agentUpdated": updated,
           "wakes": len(wakes),
           "wake": "".join(b.get("text", "") for b in (wakes[0] if wakes else {}).get("contentBlocks", [])),
           "wakeTypes": ((wakes[0] if wakes else {}).get("metadata") or {}).get("eventTypes"),
           "queueAfter": call("agent.getQueue", agentId=parent, workspaceId=ws).get("queueLength")}
    call("settings.update", changes=[{"path": "agents.reportToParentDebounceSeconds", "value": None}])
    s = json.dumps(out)
    for k, v in names.items():
        s = s.replace(k, v)
    print(s)


if __name__ == "__main__":
    main()
