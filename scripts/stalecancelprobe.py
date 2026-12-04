#!/usr/bin/env python3
"""Stale daemon cancel redrive (intentd agent_session.rs PROMPT_SPURIOUS_CANCEL_PREFIX, agent_manager.rs
arm_stale_cancel / take_stale_cancel) on a second daemon of the binary under test with the mock ACP agent behind a fake
npx: after agent.stop cancels a running turn, a next prompt that the adapter answers "cancelled" before any output (the
late cancel landing on the new prompt) is redriven once and the reply arrives; without a recent daemon cancel such a
prompt is not redriven. Args: binary, scratch dir."""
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
    attempts = os.path.join(d, "attempts")
    behavior = {"response": "Fine.", "cancelledBeforeOutputAttempts": 1,
                "rules": [{"ifPromptContains": "SLOW", "response": "Slow.", "delayMs": 4000}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_ATTEMPT_FILE": attempts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Cancels")["workspace"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def wait_idle(agent, limit=30):
            deadline = time.time() + limit
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.3)):
                    return True
            return False

        def rows(agent):
            return [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text")]
                    for m in call("agent.getConversation", agentId=agent)["messages"]]

        def counter(value):
            with open(attempts, "w") as f:
                f.write(str(value))

        a = call("agent.create", workspaceId=ws, provider="claude-code", name="Canceller", model="mock-model")["agent"]["id"]
        counter(99)
        call("agent.sendMessage", agentId=a, workspaceId=ws, content="SLOW work")
        time.sleep(1.5)
        call("agent.stop", agentId=a, workspaceId=ws)
        time.sleep(0.5)
        sub.events(0.3)
        counter(1)  # the next prompt is answered "cancelled" with no output
        call("agent.sendMessage", agentId=a, workspaceId=ws, content="after the stop")
        wait_idle(a)
        out["redriven"] = [r for r in rows(a) if r[0] == "user" or r[1]][1:]
        out["promptsAfterStop"] = int(open(attempts).read().strip()) - 1
        b = call("agent.create", workspaceId=ws, provider="claude-code", name="Plain", model="mock-model")["agent"]["id"]
        counter(1)
        call("agent.sendMessage", agentId=b, workspaceId=ws, content="no cancel before")
        wait_idle(b)
        out["notRedriven"] = [rows(b), int(open(attempts).read().strip()) - 1]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
