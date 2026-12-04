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
        text = re.sub(r'"timestamp": \d+', '"timestamp": "<ms>"', text)
        text = re.sub(r'"asOf": \d+', '"asOf": "<ms>"', text)
        text = re.sub(r'"connectionGeneration": "[^"]+"', '"connectionGeneration": "<generation>"', text)
        text = re.sub(r'user-msg-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<turn>', text)
        text = re.sub(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}', '<principal>', text)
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
            got += [e["event"] for e in sub.events(0.5)]
            break
    for e in got:
        if e["type"] == "agent:stream:end" and "messageId" in e["data"]:
            ids["reply"] = e["data"]["messageId"]
    out["events"] = hide([[e["type"], e["data"].get("agentId") == agent, e["data"]] for e in got])
    out["actors"] = hide(sorted({(e["type"], json.dumps(e["actor"])) for e in got}))
    stored = call("event.query", workspaceId=ws)
    stored = stored.get("events", stored) if isinstance(stored, dict) else stored
    out["stored"] = sorted({e["type"] for e in stored}) if isinstance(stored, list) else stored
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
        "fileChanged": [[e["actor"], "sessionId" in e, e["data"]] for e in got if e["type"] == "file:changed"],
        "permission": [[e["type"], e["actor"]["type"], {k: v for k, v in e["data"].items() if k not in ("requestId", "timestamp")}]
                       for e in got if e["type"].startswith("agent:permission:")],
        "onDisk": open(os.path.join(w2["worktreePath"], "notes", "a.txt")).read(),
        "reply": call("agent.get", agentId=a2)["agent"].get("lastAgentResponse"),
        "wsTerminals": call("terminal.list", workspaceId=w2["id"])["terminals"],
    }
    out["fs"] = json.loads(json.dumps(out["fs"]).replace(a2, "<a2>"))

    # agent.stop: a turn parked by the mock's parkIfPromptContains rule, then a normal turn, then a stop while idle.
    a3 = call("agent.create", workspaceId=ws, provider="mock", name="Stopper")["agent"]["id"]
    ids["a3"] = a3
    sub.events(0.3)

    def until(pred, limit=20):
        got = []
        deadline = time.time() + limit
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.3)]
            got += batch
            if any(pred(e) for e in batch):
                got += [e["event"] for e in sub.events(0.4)]
                break
        return [[e["type"], e["actor"]["type"], e["data"]] for e in got if e["data"].get("agentId") == a3 or e["data"].get("sessionId") == a3]

    parked = call("agent.sendMessage", agentId=a3, workspaceId=ws, content="please park-test now")
    ids["parkedUser"] = parked["messageId"]
    before = until(lambda e: e["type"] == "agent:stream:status")
    stopped = call("agent.stop", agentId=a3)
    after = until(lambda e: e["type"] == "agent:idle")
    for e in after:
        if e[0] == "agent:stream:end" and "messageId" in e[2]:
            ids["marker"] = e[2]["messageId"]
    again = call("agent.sendMessage", agentId=a3, workspaceId=ws, content="hello again")
    ids["againUser"] = again["messageId"]
    resumed = until(lambda e: e["type"] == "agent:idle")
    for e in resumed:
        if e[0] == "agent:stream:end" and "messageId" in e[2]:
            ids["againReply"] = e[2]["messageId"]
    idle_stop = call("agent.stop", agentId=a3)
    idle_events = until(lambda e: e["type"] == "agent:idle", 5)
    out["stop"] = hide({
        "reply": stopped,
        "parkedTypes": [e[0] for e in before],
        "after": after,
        "resumedTypes": [e[0] for e in resumed],
        "resumedReply": [e[2].get("lastAgentResponse") for e in resumed if e[0] == "agent:stream:end"],
        "agent": {k: v for k, v in call("agent.get", agentId=a3)["agent"].items() if k in ("status", "isActive", "messageCount", "lastAgentResponse", "lastMessageRole", "lastMessageId")},
        "idleStop": [idle_stop, idle_events],
        "unknown": call("agent.stop", agentId="agent-nope"),
        "missing": call("agent.stop"),
    })
    # The outbound prompts (MOCK_AGENT_PROMPT_LOG): the first turn carries the system prompt in
    # a <system> block (the mock is a FirstTurnPrepend provider); later turns do not.
    log = os.path.join(sys.argv[2], "prompts.jsonl")
    prompts = [json.loads(line) for line in open(log)] if os.path.exists(log) else []

    def after_system(text):
        return text.split("</system>\n\n", 1)[1] if text.startswith("<system>\n") and "</system>\n\n" in text else None

    first = next((p["text"] for p in prompts if after_system(p["text"]) == "hello there"), None)
    out["prompts"] = {
        "firstHasSystem": first is not None,
        "systemLayers": [h for h in ["## Commit Policy", "## Asking the User Questions", "## Suggested Next Steps", "## Long-running Processes", "Auto-commit is enabled"]
                         if first and h in first.split("</system>")[0]],
        "blockTypes": next((p["blockTypes"] for p in prompts if after_system(p["text"]) == "hello there"), None),
        "secondTurnPlain": any(p["text"] == "hello again" for p in prompts),
        "parkedFirstHasSystem": any(after_system(p["text"]) == "please park-test now" for p in prompts),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
