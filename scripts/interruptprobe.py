#!/usr/bin/env python3
"""Interrupted-agent recovery across a graceful restart. Phase "before": start a slow turn and
leave it running. Phase "after" (on the restarted daemon): the healed status, agent.listInterrupted,
agent.resolveInterrupted (errors, resume) and the resumed transcript. Args: sock, scratch dir, phase."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch, phase = sys.argv[1], sys.argv[2], sys.argv[3]
    os.makedirs(scratch, exist_ok=True)
    state = os.path.join(scratch, "ids.json")
    c = Conn(sock)
    call = lambda m, **p: c.call(m, p)
    if phase == "before":
        ws = call("workspace.create", title="Interrupted")["result"]["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Cut")["result"]["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="slow-target please")
        time.sleep(1)
        json.dump({"ws": ws, "agent": agent}, open(state, "w"))
        return
    ids = json.load(open(state))
    ws, agent = ids["ws"], ids["agent"]
    g = call("agent.get", agentId=agent, workspaceId=ws)["result"]["agent"]
    out = {"healed": [g["status"], g.get("stopReason")]}
    listed = call("agent.listInterrupted")["result"]["agents"]
    out["list"] = [{k: v for k, v in a.items() if k != "interruptedAt"} for a in listed if a["agentId"] == agent]
    out["both"] = call("agent.resolveInterrupted", resume=[agent], abandon=[agent]).get("error", {}).get("message")
    out["notArray"] = call("agent.resolveInterrupted", resume="x").get("error", {}).get("message")
    out["resolve"] = call("agent.resolveInterrupted", resume=[agent])["result"]
    deadline = time.time() + 20
    conv = []
    while time.time() < deadline:
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["result"]["messages"]
        if conv and conv[-1]["role"] == "assistant":
            break
        time.sleep(0.3)
    out["conv"] = [[m["role"], (m["contentBlocks"][0].get("text", "") if m["contentBlocks"] else "")[:60]] for m in conv]
    out["again"] = call("agent.resolveInterrupted", abandon=[agent])["result"]
    import re
    print(re.sub(r"for about \d+ \w+", "for about N", json.dumps(out)).replace(agent, "AGENT").replace(ws, "WS"))


if __name__ == "__main__":
    main()
