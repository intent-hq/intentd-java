#!/usr/bin/env python3
"""agent.memoryUsage: a live mock agent's provider tree (root pid, processes with parent pids,
names, redacted command lines and resident bytes), and agent.retrySetup refusals (no agent of
this port is remote).
Args: sock."""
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
    ws = call("workspace.create", title="Memory")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Heavy")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    r = call("agent.memoryUsage")
    row = next((a for a in r["agents"] if a["agentId"] == agent), None)
    out = {"keys": sorted(r), "sampled": isinstance(r["sampledAt"], str), "total": r["totalBytes"] >= (row or {}).get("memoryBytes", 0)}
    if row:
        out["row"] = [sorted(row), row["agentName"], row["workspaceId"] == ws, row["provider"], row["processCount"] >= 1,
                      row["memoryBytes"] > 0, row["processes"][0]["memoryBytes"] >= row["processes"][-1]["memoryBytes"],
                      any(p["pid"] == row["rootPid"] for p in row["processes"]),
                      all(sorted(p) == ["cmdline", "memoryBytes", "name", "parentPid", "pid"] for p in row["processes"])]
    err = lambda m, **p: (lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")])(c.call(m, p))
    other = call("workspace.create", title="Elsewhere")["workspace"]["id"]
    out["retry"] = [err("agent.retrySetup", agentId=agent, workspaceId=ws), err("agent.retrySetup", agentId=agent, workspaceId=other),
                    err("agent.retrySetup", workspaceId=ws), err("agent.retrySetup", agentId=agent)]
    print(json.dumps(out).replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
