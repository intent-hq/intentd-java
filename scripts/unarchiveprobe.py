#!/usr/bin/env python3
"""Auto-unarchive on agent activity (intentd agent_manager.rs begin_turn_side_effects, lib.rs
auto_unarchive_on_turn_start): on a second daemon of the binary under test with the mock ACP agent behind a fake npx,
a message sent to an agent of an archived workspace starts a turn that first flips the workspace Active, publishing
workspace:updated with autoUnarchive {reason, agentId, agentName}, adds the system row "Workspace was automatically
unarchived ..." (metadata type auto_unarchived) and gives that turn's prompt the one-shot notice; the next turn has no
notice. Args: binary, scratch dir."""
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
    behavior = {"response": "Awake.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Sleepy")["workspace"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Dozer", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "workspace:updated"]})
        sub.events(0.2)

        def turn(content):
            seen = []
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 120
            while time.time() < deadline:
                evs = sub.events(0.5)
                seen += evs
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in evs):
                    break
            return seen

        turn("hello")
        call("workspace.archive", workspaceId=ws)
        sub.events(0.5)
        out["archived"] = call("workspace.get", workspaceId=ws)["workspace"].get("archived")
        seen = turn("are you there?")
        stamps = [(e["event"]["data"].get("changes") or {}).get("autoUnarchive") for e in seen if e["event"]["type"] == "workspace:updated"]
        got = call("workspace.get", workspaceId=ws)["workspace"]
        out["unarchived"] = [got.get("archived"), got.get("status"), [s for s in stamps if s]]
        conv = call("agent.getConversation", agentId=agent)["messages"]
        system = [m for m in conv if m.get("role") == "system"]
        out["transcript"] = ["".join(b.get("text", "") for b in (system[-1]["contentBlocks"] if system else [])),
                             (system[-1].get("metadata") or {}).get("type") if system else None]
        turn("and now?")
    finally:
        stop(binary, d, proc)
    logged = [json.loads(line) for line in open(prompts)]
    notice = "[SYSTEM NOTICE] This workspace was archived; it has been automatically unarchived because this message was sent."
    out["prompts"] = [[notice in (p.get("text") or "") for p in logged], [p.get("blockTypes") for p in logged]]
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
