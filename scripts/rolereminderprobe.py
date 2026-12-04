#!/usr/bin/env python3
"""The specialist role reminder (intentd lib.rs agent_role_reminder, harness role_reminder_prefix) on a second daemon of
the binary under test with the mock ACP agent behind a fake npx: an agent created with a specialist gets
"[Role Reminder: You are a <name>. <reminder>]" in every turn's prompt, from the identity frozen at creation; an agent
without a specialist gets none. Args: binary, scratch dir."""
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
    prompts = os.path.join(scratch, "prompts.log")
    behavior = {"response": "Ok.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Roles")["workspace"]["id"]
        dev = call("agent.create", workspaceId=ws, provider="claude-code", name="Dev", model="mock-model", specialistId="developer")["agent"]["id"]
        plain = call("agent.create", workspaceId=ws, provider="claude-code", name="Plain", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(a, content):
            call("agent.sendMessage", agentId=a, workspaceId=ws, content=content)
            deadline = time.time() + 90
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == a for e in sub.events(0.4)):
                    return

        turn(dev, "first DEV")
        turn(dev, "second DEV")
        turn(plain, "first PLAIN")
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line) for line in open(prompts)]

    def reminder(word):
        t = next((p.get("text") or "" for p in logged if word in (p.get("text") or "")), "")
        i = t.find("[Role Reminder:")
        return t[i:t.index("]", i) + 1] if i >= 0 else None

    print(json.dumps({"developer": [reminder("first DEV"), reminder("second DEV") == reminder("first DEV")], "plain": reminder("first PLAIN")}))


if __name__ == "__main__":
    main()
