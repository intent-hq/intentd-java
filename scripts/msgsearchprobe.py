#!/usr/bin/env python3
"""search.messages (wire) and ws.search (agent binding): ranked message hits with role and agent
filters, note hits with links, and the binding's argument errors. Args: sock, scratch dir."""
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
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Search")["workspace"]["id"]
    nid = call("note.create", workspaceId=ws, title="Zebra facts")["note"]["id"]
    c.call("note.update", {"workspaceId": ws, "noteId": nid, "content": "zebras have stripes"})
    talker = call("agent.create", workspaceId=ws, provider="mock", name="Talker")["agent"]["id"]
    seeker = call("agent.create", workspaceId=ws, provider="mock", name="Seeker")["agent"]["id"]

    def turn(agent, text):
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(e["event"]["data"]["agentId"] == agent for e in sub.events(0.5)):
                return

    turn(talker, "tell me about the zebra migration")
    shape = lambda r: r if isinstance(r, list) else {
        "matches": [{k: (type(v).__name__ if k == "score" else v) for k, v in m.items() if k not in ("messageId", "timestamp")}
                    for m in r["matches"]]}
    wire = {
        "zebra": shape(call("search.messages", workspaceId=ws, query="zebra")),
        "assistant": shape(call("search.messages", workspaceId=ws, query="done", role="assistant")),
        "otherAgent": shape(call("search.messages", workspaceId=ws, query="zebra", agentId=seeker)),
        "noTokens": shape(call("search.messages", workspaceId=ws, query="  ")),
        "noQuery": call("search.messages", workspaceId=ws),
    }
    turn(seeker, "wsapi-search now")
    conv = call("agent.getConversation", agentId=seeker)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    out = json.dumps({"wire": wire, "binding": tool[0][0]["text"] if tool else ""})
    for k, v in {ws: "WS", nid: "NOTE", talker: "TALKER", seeker: "SEEKER"}.items():
        out = out.replace(k, v)
    print(out)


if __name__ == "__main__":
    main()
