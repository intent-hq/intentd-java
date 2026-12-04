#!/usr/bin/env python3
"""agent:idle visibility stamps (intentd agent_session.rs annotate_workspace_archived, pr_monitor.rs
annotate_waiting_on_pr_monitors, script_monitor.rs annotate_waiting_on_script_monitors) on a second daemon of the
binary under test with the mock ACP agent behind a fake npx: an ordinary idle carries none of workspaceArchived,
waitingOnPrMonitors or waitingOnScriptMonitors; an idle published after the workspace was archived (the archive sweep
interrupts the running turn) carries workspaceArchived: true. Args: binary, scratch dir."""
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
    behavior = {"response": "Done.", "rules": [{"ifPromptContains": "SLOW", "response": "Slow.", "delayMs": 5000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Stamps")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Stamped", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def idle(limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                for e in sub.events(0.3):
                    if e["event"]["data"].get("agentId") == agent:
                        return e["event"]["data"]
            return {}

        keys = ("workspaceArchived", "waitingOnPrMonitors", "waitingOnScriptMonitors")
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello")
        plain = idle()
        out["plain"] = [plain.get("reason"), [k for k in keys if k in plain]]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="SLOW work")
        time.sleep(1.5)
        call("workspace.archive", workspaceId=ws)
        archived = idle()
        out["archived"] = [archived.get("reason"), archived.get("workspaceArchived")]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
