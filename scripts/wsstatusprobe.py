#!/usr/bin/env python3
"""The agent-derived workspace fields (intentd lib.rs agent_activity_begin / agent_activity_end, build_agent_summary,
workspace_status.rs) on a second daemon of the binary under test with the mock agent: workspace.get serves
activity, agentSummary, displayStatus and waiting; a turn publishes workspace:activity-changed agent_running and,
after the idle grace window (WORKSPACE_IDLE_DEBOUNCE_TEST_MS), idle; displayStatus follows (in_progress while the
turn runs, then idle) with workspace:displayStatus-changed; an agent parked in error reads failed; a hook makes the
workspace waiting (workspace:waiting-changed) and its cancel clears it. Args: binary, scratch dir."""
import json
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

TYPES = ["workspace:activity-changed", "workspace:displayStatus-changed", "workspace:waiting-changed"]


def code(body):
    return "const out = await (async () => {" + body + "})();\nreturn 'PAN<' + JSON.stringify(out) + '>PA';"


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    os.makedirs(bindir)
    with open(os.path.join(bindir, "node"), "w") as f:
        f.write("#!/bin/sh\nexec '" + shutil.which("node") + "' \"$@\"\n")
    os.chmod(os.path.join(bindir, "node"), 0o755)
    rules = [
        {"ifPromptContains": "slow-turn", "response": "slow", "delayMs": 2500},
        {"ifPromptContains": "hook-on", "response": "hooked", "emitToolBlocks": True, "toolCalls": [{"name": "workspace_api", "arguments": {
            "summary": "hook", "code": code("await ws.hook.schedule({ name: 'w', code: 'return { dispatch: false };', delayMs: 3600000, ttlMs: 7200000 }); return 'ok';")}}]},
        {"ifPromptContains": "hook-off", "response": "unhooked", "emitToolBlocks": True, "toolCalls": [{"name": "workspace_api", "arguments": {
            "summary": "unhook", "code": code("const hs = await ws.hook.list(); for (const h of (hs.hooks || hs)) { await ws.hook.cancel(h.id || h.hookId); } return 'ok';")}}]},
    ]
    env = dict(os.environ)
    env.update({"PATH": bindir + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_MCP_BRIDGE_EXE": binary, "WORKSPACE_IDLE_DEBOUNCE_TEST_MS": "800",
                "INTENTD_GITHUB_API_BASE_URI": "http://127.0.0.1:9", "INTENTD_GITHUB_LOGIN_BASE_URI": "http://127.0.0.1:9",
                "MOCK_AGENT_BEHAVIOR": json.dumps({"response": "ok", "rules": rules})})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Status")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="mock", name="Worker")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": TYPES + ["agent:idle"], "workspaceId": ws})
        sub.events(0.3)

        def view():
            w = call("workspace.get", workspaceId=ws)["workspace"]
            s = w.get("agentSummary") or {}
            return {"activity": w.get("activity"), "displayStatus": w.get("displayStatus"), "waiting": w.get("waiting", False),
                    "agents": [[a["name"], a["status"]] for a in s.get("agents", [])], "count": s.get("count")}

        seen = []

        def drain(seconds):
            end = time.time() + seconds
            while time.time() < end:
                for e in sub.events(0.3):
                    ev = e["event"]
                    if ev["type"] in TYPES:
                        data = dict(ev["data"])
                        data.pop("workspaceId", None)
                        seen.append([ev["type"].split(":")[1], data])

        out["fresh"] = view()
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="slow-turn please")
        time.sleep(1.0)
        out["running"] = view()
        drain(4.5)
        out["after"] = view()
        out["turnEvents"] = seen[:]
        seen.clear()
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hook-on please")
        drain(3.5)
        out["hooked"] = view()["waiting"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hook-off please")
        drain(3.5)
        out["unhooked"] = view()["waiting"]
        out["hookEvents"] = [e for e in seen if e[0] == "waiting-changed"]
        archived = call("agent.create", workspaceId=ws, provider="mock", name="Gone")["agent"]["id"]
        call("agent.delete", agentId=archived, workspaceId=ws)
        out["afterDelete"] = view()["agents"]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
