#!/usr/bin/env python3
"""One agent.sendMessage turn with intentd's mock ACP agent. Args: sock, scratch dir. Prints one JSON line.

Expects MOCK_AGENT_SCRIPT_PATH (scripts/mock-acp-agent.mjs) and MOCK_AGENT_BEHAVIOR in the daemon's environment.
"""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*", "chat:*", "file:changed"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = call("workspace.create", title="Turns")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Mocky")["agent"]["id"]
    ids = {"agent": agent}

    def hide(v):
        text = json.dumps(v).replace(ws, "<ws>")
        for k, i in ids.items():
            text = text.replace(i, "<" + k + ">")
        text = re.sub(r'"(createdAt|updatedAt|lastActivity|turnStartedAt|turnEndedAt)": "[^"]+"', r'"\1": "<t>"', text)
        return json.loads(text)

    sub.events(0.3)
    sent = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello there")
    ids["user"] = sent["messageId"]
    out = {"send": hide(sent)}
    got = []
    deadline = time.time() + 30
    while time.time() < deadline:
        batch = [e["event"] for e in sub.events(0.5)]
        got += batch
        if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
            break
    for e in got:
        if e["type"] == "agent:stream:end" and "messageId" in e["data"]:
            ids["reply"] = e["data"]["messageId"]
    out["events"] = hide([[e["type"], e.get("sessionId") == agent, e["data"]] for e in got])
    out["agent"] = hide(call("agent.get", agentId=agent)["agent"])

    # fs/* client requests: the "fs-test" rule of MOCK_AGENT_BEHAVIOR writes, reads, and expects refusals.
    import subprocess
    repo = os.path.join(sys.argv[2], "fsrepo")
    os.makedirs(repo)
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    w2 = call("workspace.create", repositoryPath=repo, branch="fs", skipBaseRefresh=True)["workspace"]
    os.symlink("/etc", os.path.join(w2["worktreePath"], "etc-link"))
    a2 = call("agent.create", workspaceId=w2["id"], provider="mock", name="Files")["agent"]["id"]
    sub.events(0.3)
    call("agent.sendMessage", agentId=a2, workspaceId=w2["id"], content="please run fs-test")
    got = []
    deadline = time.time() + 30
    while time.time() < deadline:
        batch = [e["event"] for e in sub.events(0.5)]
        got += batch
        if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
            break
    out["fs"] = {
        "idle": [e["data"].get("finishReason") for e in got if e["type"] == "agent:idle"],
        "fileChanged": [[e["actor"], e.get("sessionId") == a2, e["data"]] for e in got if e["type"] == "file:changed"],
        "onDisk": open(os.path.join(w2["worktreePath"], "notes", "a.txt")).read(),
    }
    out["fs"] = json.loads(json.dumps(out["fs"]).replace(a2, "<a2>"))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
