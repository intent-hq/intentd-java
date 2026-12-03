#!/usr/bin/env python3
"""ws.file.* (workspace_api bindings) end to end in a plain-folder workspace: write, read, mkdir,
rename, list, delete and the error texts. Args: sock, scratch dir."""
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
    folder = tempfile.mkdtemp(dir=sys.argv[2])
    ws = call("workspace.create", title="Files", plainFolder=True, repositoryPath=folder)["workspace"]["id"]
    parent = call("agent.create", workspaceId=ws, provider="mock", name="Parent")["agent"]["id"]
    call("agent.sendMessage", agentId=parent, workspaceId=ws, content="wsapi-file now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"]["agentId"] == parent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=parent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    on_disk = sorted(os.listdir(folder))
    print(json.dumps({"steps": tool[0][0]["text"] if tool else "", "onDisk": on_disk}))


if __name__ == "__main__":
    main()
