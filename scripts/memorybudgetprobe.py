#!/usr/bin/env python3
"""Aggregate agent memory budget (intentd agent_manager.rs MemoryBudget, budget_denies, monorepo#2063) and the
system.status descendant-tree fields, on a second daemon of the binary under test with the mock ACP agent behind a fake
npx. agents.memoryBudgetMb = 1 is read at boot; the tree is sampled every 200 ms (INTENTD_TREE_SAMPLE_MS) and the host
reads as short of memory (INTENTD_TEST_HOST_AVAILABLE_BYTES = 0, a Java test seam), so one live agent is over budget.
system.status reports childProcesses, childMemoryBytes, childMemoryPeakBytes, agentMemoryBytes and agentProcessCount
and, with the budget on, agentMemoryBudgetBytes, agentMemoryChargedBytes and queuedSpawns. The first spawn is admitted
(nothing live); a second agent's spawn over budget evicts the idle first one (agent:process:evicted reason
memory-budget); while the first runs a turn a new spawn waits (agent:process:queued reason memory-budget, queuedSpawns
1) and is admitted once the turn ends (the idle process is evicted, then agent:process:resumed). The budget drain
(INTENTD_BUDGET_DRAIN_MS, a Java test seam for its 30 s cadence) evicts an idle agent over budget with no spawn and no
TTL. With the budget off
(memoryBudgetMb = 0, after a restart) the budget fields are absent and the tree fields stay. Args: binary, scratch
dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TREE = ["childProcesses", "childMemoryBytes", "childMemoryPeakBytes", "agentMemoryBytes", "agentProcessCount"]
BUDGET = ["agentMemoryBudgetBytes", "agentMemoryChargedBytes", "queuedSpawns"]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    with open(os.path.join(d, "config.toml"), "w") as f:
        f.write("[agents]\nmemoryBudgetMb = 1\n")
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Done.", "rules": [{"ifPromptContains": "LONG", "response": "Long done.", "delayMs": 3000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0", "INTENTD_TREE_SAMPLE_MS": "200", "INTENTD_TEST_HOST_AVAILABLE_BYTES": "0",
                "INTENTD_BUDGET_DRAIN_MS": "600000"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "INTENTD_IDLE_REAP_MS"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}

    def status_shape(call):
        st = call("system.status")
        shape = {k: (None if st.get(k) is None else type(st[k]).__name__) for k in TREE + BUDGET if k in st}
        return st, shape

    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        time.sleep(0.6)
        st, shape = status_shape(call)
        out["statusOn"] = [shape, st.get("agentMemoryBudgetBytes"), st.get("queuedSpawns")]
        ws = call("workspace.create", title="Budget")["workspace"]["id"]
        a = ids["ALPHA"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Alpha", model="mock-model")["agent"]["id"]
        b = ids["BETA"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Beta", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:process:evicted", "agent:process:queued", "agent:process:resumed"]})
        sub.events(0.2)
        seen = []

        def idle_of(agent, limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3)]
                seen.extend(batch)
                if any(e["type"] == "agent:idle" and e["data"].get("agentId") == agent for e in batch):
                    return True
            return False

        def process_events():
            rows = [[e["type"].split(":")[-1], e["data"].get("agentId"), e["data"].get("reason")] for e in seen if e["type"].startswith("agent:process:")]
            seen.clear()
            return rows

        call("agent.sendMessage", agentId=a, workspaceId=ws, content="first")
        idle_of(a)
        out["firstSpawn"] = process_events()
        time.sleep(0.6)
        st = call("system.status")
        out["sampledAgent"] = [st.get("agentProcessCount"), st.get("agentMemoryBytes", 0) > 0, st.get("childMemoryBytes", 0) >= st.get("agentMemoryBytes", 0),
                               st.get("childMemoryPeakBytes", 0) >= st.get("childMemoryBytes", 0), st.get("agentMemoryChargedBytes", 0) >= 1048576]
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="second")
        idle_of(b)
        out["evictForSpawn"] = process_events()
        call("agent.sendMessage", agentId=a, workspaceId=ws, content="LONG third")
        time.sleep(1.5)
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="fourth")
        time.sleep(0.8)
        out["queuedWhileBusy"] = call("system.status").get("queuedSpawns")
        idle_of(a)
        idle_of(b)
        out["queuedThenResumed"] = process_events()
        out["queuedAfter"] = call("system.status").get("queuedSpawns")
    finally:
        stop(binary, d, proc)
    # The budget drain (level 2): with no spawn and no TTL, an idle agent over budget on a short host is evicted.
    env["INTENTD_BUDGET_DRAIN_MS"] = "500"
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:process:evicted"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="drain me")
        drained = []
        deadline = time.time() + 30
        while time.time() < deadline and not drained:
            drained = [[e["event"]["data"].get("agentId"), e["event"]["data"].get("reason")] for e in sub.events(0.4)
                       if e["event"]["type"] == "agent:process:evicted"]
        out["drain"] = drained
        call("settings.update", changes=[{"path": "agents.memoryBudgetMb", "value": 0}])
    finally:
        stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        time.sleep(0.6)
        out["statusOff"] = status_shape(call)[1]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
