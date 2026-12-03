#!/usr/bin/env python3
"""Conversation goal: agent.setGoal (set, unchanged, updated, cleared, errors), the /goal command
in agent.sendMessage (show, set, attachments, plain text), the goal_command notice rows, the
agent:updated events and the <conversation-goal> block in the next turn prompt.
Args: sock, scratch dir (the prompt log is <scratch>/prompts.jsonl or its parent's)."""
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
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Goals")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Goaly")["agent"]["id"]
    seen = []

    def drain(secs=0.5):
        for e in sub.events(secs):
            seen.append(e["event"])

    def wait_idle(secs=30):
        deadline = time.time() + secs
        while time.time() < deadline:
            for e in sub.events(0.3):
                seen.append(e["event"])
                if e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent:
                    return True
        return False

    def strip(r):
        if isinstance(r, dict):
            r = dict(r)
            if "noticeMessageId" in r:
                r["noticeMessageId"] = bool(r["noticeMessageId"])
            if isinstance(r.get("command"), dict):
                r["command"] = strip(r["command"])
            if isinstance(r.get("goalSetBy"), dict):
                r["goalSetBy"] = sorted(r["goalSetBy"])
        return r

    out = {
        "missing": call("agent.setGoal", agentId=agent),
        "badType": call("agent.setGoal", agentId=agent, goal=5),
        "tooLong": call("agent.setGoal", agentId=agent, goal="x" * 1001),
        "unknown": call("agent.setGoal", agentId="agent-nope", goal="x"),
        "otherWs": call("agent.setGoal", agentId=agent, workspaceId="ws-nope", goal="x"),
        "empty": strip(call("agent.setGoal", agentId=agent, goal="   ")),
        "set": strip(call("agent.setGoal", agentId=agent, goal="  Ship the goal probe  ")),
        "same": strip(call("agent.setGoal", agentId=agent, goal="Ship the goal probe")),
        "show": strip(call("agent.sendMessage", agentId=agent, workspaceId=ws, content="/goal", interpretCommands=True)),
        "attach": call("agent.sendMessage", agentId=agent, workspaceId=ws, content="/goal x", interpretCommands=True,
                       imageBlocks=[{"type": "image", "data": "AA==", "mimeType": "image/png"}]),
        "update": strip(call("agent.sendMessage", agentId=agent, workspaceId=ws, content="/goal  Ship the goal probe today ",
                             interpretCommands=True)),
    }
    out["get"] = {k: (sorted(v) if isinstance(v, dict) else v) for k, v in call("agent.get", agentId=agent, workspaceId=ws)["agent"].items()
                  if k in ("goal", "goalSetBy", "status")}
    # Not commands: no interpretCommands, a typed metadata payload, /goalx.
    plain = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="quick /goal not a command")
    out["plain"] = sorted(plain) if isinstance(plain, dict) else plain
    wait_idle()
    out["typed"] = sorted(call("agent.sendMessage", agentId=agent, workspaceId=ws, content="/goal typed", interpretCommands=True,
                               messageMetadata={"type": "custom"}))
    wait_idle()
    drain()
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    out["rows"] = [[m["role"], m["contentBlocks"][0].get("text", "")[:60], (m.get("metadata") or {}).get("type"),
                    (m.get("metadata") or {}).get("action")] for m in conv if m["role"] in ("system", "user")]
    out["updated"] = [e["data"].get("goal") for e in seen if e["type"] == "agent:updated" and "goal" in e["data"]]
    out["cleared"] = strip(call("agent.setGoal", agentId=agent, goal=None))
    out["showNone"] = strip(call("agent.sendMessage", agentId=agent, workspaceId=ws, content="/goal", interpretCommands=True))
    caps = call("system.capabilities")
    out["cap"] = (caps.get("capabilities") or caps).get("conversationGoal") if isinstance(caps, dict) else caps
    # The next turn prompt after the goal was set carries the block, escaped and attributed.
    paths = [os.path.join(sys.argv[2], "prompts.jsonl"), os.path.join(os.path.dirname(sys.argv[2].rstrip("/")), "prompts.jsonl")]
    prompts = []
    for p in paths:
        if os.path.exists(p):
            prompts += [json.loads(line) for line in open(p)]
    texts = [p["text"] for p in prompts if "not a command" in p["text"]]
    out["promptBlock"] = [t[t.find("[Conversation goal"):t.find("</conversation-goal>") + 20] if "<conversation-goal>" in t else None for t in texts]
    call("agent.retire", agentId=agent, workspaceId=ws)
    out["retired"] = call("agent.setGoal", agentId=agent, goal="again")
    print(json.dumps(out).replace(ws, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
