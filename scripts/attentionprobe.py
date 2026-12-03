#!/usr/bin/env python3
"""ws.agent.reportBlocker end to end: a delegated child reports a blocker; the parent is woken
with the blocker, the task goes to blocked, and the child's transcript gets the notice after its
turn. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:attention-requested"]})
    call = lambda m, **p: c.call(m, p).get("result")
    ws = call("workspace.create", title="Attention")["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-attention-parent now")
    idles, attention = [], []
    deadline = time.time() + 60
    while time.time() < deadline:
        for e in sub.events(0.5):
            ev = e["event"]
            if ev["type"] == "agent:idle":
                idles.append(ev["data"]["agentId"])
            else:
                attention.append({k: ev["data"].get(k) for k in ("kind", "reason", "agentName")})
        conv = call("agent.getConversation", agentId=parent)
        texts = ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in conv["messages"] if m["role"] == "user"]
        if any("reports a blocker" in t for t in texts) and any("completed" in t for t in texts) \
                and idles and idles[-1] == parent:
            break
    agents = call("agent.list", workspaceId=ws)["agents"]
    child = next((a for a in agents if a["id"] != parent), None)
    names = {parent: "PARENT"}
    if child:
        names[child["id"]] = "CHILD"
    ptool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
             for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    note_id = ptool[0][0]["text"].split("note: ")[1].strip() if ptool else None
    ctool, notice, status = [], None, None
    if child:
        cconv = call("agent.getConversation", agentId=child["id"])
        ctool = [b.get("output") for m in cconv["messages"] if m["role"] == "assistant"
                 for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
        sysm = [m for m in cconv["messages"] if m["role"] == "system"]
        notice = sysm and {k: v for k, v in sysm[0]["contentBlocks"][0].items() if k != "id"}
    if note_id:
        task = call("note.get", workspaceId=ws, noteId=note_id)["note"]["metadata"]["task"]
        status = task["status"]
    out = {"childTool": ctool[:1], "blockerWake": next((t for t in texts if "reports a blocker" in t), None),
           "attention": attention, "notice": notice, "taskStatus": status}
    s = json.dumps(out)
    for k, v in names.items():
        s = s.replace(k, v)
    print(s)


if __name__ == "__main__":
    main()
