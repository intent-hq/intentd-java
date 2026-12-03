#!/usr/bin/env python3
"""ws.crossWorkspace.* (workspace_api bindings) between a parent, a child and a sibling workspace:
notes, line-windowed reads, agents, a conversation read, a lineage send and the refusals.
Args: sock, scratch dir."""
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    call = lambda m, **p: c.call(m, p).get("result")
    os.makedirs(sys.argv[2], exist_ok=True)
    mk = lambda title, **p: call("workspace.create", title=title, plainFolder=True,
                                  repositoryPath=tempfile.mkdtemp(dir=sys.argv[2]), **p)["workspace"]["id"]
    parent = mk("Parent")
    child = mk("Child", parentWorkspaceId=parent)
    sibling = mk("Sibling", parentWorkspaceId=parent)
    nid = call("note.create", workspaceId=parent, title="Plan")["note"]["id"]
    c.call("note.update", {"workspaceId": parent, "noteId": nid, "content": "line1\nline2\nline3"})
    boss = call("agent.create", workspaceId=parent, provider="mock", name="Boss")["agent"]["id"]
    worker = call("agent.create", workspaceId=child, provider="mock", name="Worker")["agent"]["id"]

    def turn(agent, ws, text):
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(e["event"]["data"]["agentId"] == agent for e in sub.events(0.5)):
                return

    turn(boss, parent, "quick hello")
    turn(worker, child, "wsapi-cross now")
    deadline = time.time() + 30
    got = None
    while time.time() < deadline and got is None:
        conv = call("agent.getConversation", agentId=boss)
        users = [b.get("text", "") for m in conv["messages"] if m["role"] == "user"
                 for b in m["contentBlocks"] if b.get("type") == "text"]
        got = next((u for u in users if "status please" in u), None)
        if got is None:
            time.sleep(0.5)
    conv = call("agent.getConversation", agentId=worker)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    out = json.dumps({"steps": tool[0][0]["text"] if tool else "", "bossInbox": got})
    for k, v in {parent: "PARENT", child: "CHILD", sibling: "SIBLING", boss: "BOSS", worker: "WORKER", nid: "NOTE"}.items():
        out = out.replace(k, v)
    print(out)


if __name__ == "__main__":
    main()
