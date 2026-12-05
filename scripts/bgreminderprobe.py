#!/usr/bin/env python3
"""Unwatched background job reminders (intentd ae404826d) on a second daemon of the binary under test. A mock parent
delegates a child through ws.agent.create; the child runs claude-code through a fake toolchain whose mock spawns a
provider background shell job (AIR asyncTasks) and ends its turn with nothing set to wake it. The daemon holds back
that idle and injects one reminder turn (a user row of type background_job_reminder naming the job); the reminder turn
never arms another, so its idle carries unwatchedBackgroundJobs and the parent's completion wake says the child may be
stalled. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    create = ("const r = await ws.agent.create('Runner', 'please BG-SPAWN now', {provider: 'claude-code', model: 'mock-model'}); "
              "return 'delegated';")
    behavior = {"response": "Started the background shell.",
                "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "asyncTasks": {"spawnOn": "BG-SPAWN", "command": "sleep 300"},
                "rules": [{"ifPromptContains": "delegate-now", "response": "delegated",
                           "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "delegate", "code": create}}]}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0", "INTENTD_MCP_BRIDGE_EXE": binary})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Background")["workspace"]["id"]
        boss = ids["BOSS"] = call("agent.create", workspaceId=ws, provider="mock", name="Boss")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=boss, workspaceId=ws, content="delegate-now")
        seen = []
        runner = None
        deadline = time.time() + 120
        while time.time() < deadline:
            seen.extend(e["event"] for e in sub.events(0.4))
            if runner is None:
                agents = call("agent.list", workspaceId=ws)
                rows = agents.get("agents") if isinstance(agents, dict) else []
                runner = next((a["id"] for a in rows or [] if a.get("name") == "Runner"), None)
                if runner:
                    ids["RUNNER"] = runner
            idles = [e for e in seen if runner and e["data"].get("agentId") == runner]
            if idles and any(e["data"].get("agentId") == boss for e in seen[seen.index(idles[0]):]):
                break
        conv = call("agent.getConversation", agentId=runner)["messages"] if runner else []
        users = [((m.get("metadata") or {}).get("type"), "".join(b.get("text", "") for b in m["contentBlocks"])) for m in conv if m["role"] == "user"]
        out["runnerTurns"] = [[t, ("background job check" in x, "bg-1" in x)] for t, x in users]
        runner_idles = [e["data"] for e in seen if runner and e["data"].get("agentId") == runner]
        out["runnerIdles"] = [[d.get("reason"), d.get("unwatchedBackgroundJobs")] for d in runner_idles]
        bconv = call("agent.getConversation", agentId=boss)["messages"]
        wakes = ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in bconv if m["role"] == "user"]
        out["bossWake"] = [("may be stalled" in w, "bg-1" in w) for w in wakes[1:]]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
