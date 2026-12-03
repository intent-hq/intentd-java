#!/usr/bin/env python3
"""Token usage and usage statistics: the per-turn snapshot, the workspace
tally and workspace:tokenUsage-changed, stats.getUsage deltas,
stats.getRateHistory and the param errors. Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "workspace:tokenUsage-changed"]})
    call = lambda m, **p: c.call(m, p).get("result")
    err = lambda m, **p: (c.call(m, p).get("error") or {}).get("message")
    before = call("stats.getUsage", period="24h")
    ws = call("workspace.create", title="Usage")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Counter")["agent"]["id"]
    seen = []

    def turn(text):
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
        deadline = time.time() + 90
        while time.time() < deadline:
            evs = sub.events(0.5)
            seen.extend(e["event"] for e in evs)
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in evs):
                break
        end = time.time() + 3
        while time.time() < end:
            seen.extend(e["event"] for e in sub.events(0.5))

    turn("usage-one please")
    first = call("workspace.getTokenUsage", workspaceId=ws)["tokenUsage"]
    turn("usage-two please")
    usage = call("workspace.getTokenUsage", workspaceId=ws)["tokenUsage"]
    after = call("stats.getUsage", period="24h")
    rate = call("stats.getRateHistory", limit=10)
    keys = ("inputTokens", "outputTokens", "cacheReadTokens", "thoughtTokens")
    changed = [e for e in seen if e["type"] == "workspace:tokenUsage-changed"]
    model = next(iter(usage["byModel"]), None)
    out = {
        "first": first["totals"],
        "totals": usage["totals"],
        "byAgent": usage["byAgentId"].get(agent),
        "cross": [[r["agentId"] == agent, r["model"] == model, r["totals"]] for r in usage.get("byAgentModel", [])],
        "names": usage.get("agentNames"),
        "events": [len(changed) >= 2, changed[-1]["data"]["tokenUsage"]["totals"] if changed else None],
        "delta": {k: after["totals"].get(k, 0) - before["totals"].get(k, 0) for k in keys},
        # Lower bounds: other probes' agents may also run in this window.
        "counts": [after["runs"] - before["runs"] >= 2,
                   after["toolCalls"] - before["toolCalls"] >= 2,
                   after["toolCallsFailed"] - before["toolCallsFailed"] >= 1,
                   after["sessions"] - before["sessions"] >= 1,
                   after["longestRunMs"] > 0],
        "shape": [len(after["byHourOfDay"]), len(after["byMonth"]), after["byDay"], sorted(after["availablePeriods"])],
        "tracked": isinstance(after["activityTrackedSince"], str),
        "rate": [len(rate["samples"]), sum(s["inputTokens"] for s in rate["samples"]) >= 160,
                 sorted(rate["samples"][0])],
        "year": sorted(call("stats.getUsage", period="year", key=time.strftime("%Y"), tzOffsetMinutes=60)),
        "errors": [
            err("stats.getUsage", period="week"),
            err("stats.getUsage", period="month"),
            err("stats.getUsage", period="month", key="2026-13"),
            err("stats.getUsage", period="year", key="26"),
            err("stats.getUsage", period="24h", tzOffsetMinutes=900),
            err("stats.getUsage", period="24h", tzOffsetMinutes="sixty"),
            err("stats.getUsage"),
            err("stats.getRateHistory", limit=0),
            err("stats.getRateHistory", limit="ten"),
        ],
    }
    print(json.dumps(out).replace(ws, "WS").replace(agent, "COUNTER"))


if __name__ == "__main__":
    main()
