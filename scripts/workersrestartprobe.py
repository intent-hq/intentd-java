#!/usr/bin/env python3
"""Graceful shutdown with a running provider worker (PROTOCOL §5.5b): a second daemon whose
claude-code provider is the mock behind a fake npx/node/claude starts a backgrounded shell and
goes idle; `stop` records the idle agent as interrupted with the background_workers reason; after
a restart agent.listInterrupted lists it and abandoning it posts the background-task notice.
Args: daemon binary, scratch dir."""
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersprobe import fake_toolchain, res, until  # noqa: E402


def start(binary, d2, env, log):
    proc = subprocess.Popen([binary, "--data-dir", d2, "serve"], env=env, stdout=log, stderr=subprocess.STDOUT)
    sock = os.path.join(d2, "intentd.sock")
    for _ in range(200):
        if os.path.exists(sock):
            try:
                Conn(sock)
                break
            except OSError:
                pass
        time.sleep(0.05)
    return proc, sock


def stop(binary, d2, proc):
    subprocess.run([binary, "--data-dir", d2, "stop"], capture_output=True)
    try:
        proc.wait(15)
    except subprocess.TimeoutExpired:
        proc.kill()


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Started the background shell.",
                "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "asyncTasks": {"spawnOn": "BG-SPAWN", "command": "sleep 300"}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + env.get("PATH", ""), "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_TEST_RESUME_ON_START_DEFAULT": "off"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        call = lambda m, **p: res(c.call(m, p))
        ws = call("workspace.create", title="Workers restart")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Restart Worky",
                     model="mock-model")["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please BG-SPAWN now")
        until(sub, lambda e: e["type"] == "agent:idle", 60)
        live = call("agent.workers.list", workspaceId=ws, agentId=agent)
        out["before"] = [w["providerState"] for w in live.get("workers", [])]
    finally:
        stop(binary, d2, proc)
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        listed = call("agent.listInterrupted")
        rows = listed.get("agents", listed) if isinstance(listed, dict) else listed
        out["interrupted"] = [{k: v for k, v in r.items() if k in ("prevStatus", "reason", "resolution")}
                              for r in (rows if isinstance(rows, list) else []) if r.get("agentId") == agent]
        out["afterRestart"] = call("agent.workers.list", workspaceId=ws, agentId=agent)["support"]
        out["abandon"] = call("agent.resolveInterrupted", abandon=[agent])
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)
        msgs = conv.get("messages", []) if isinstance(conv, dict) else []
        last = msgs[-1] if msgs else {}
        out["notice"] = [last.get("role"), [b.get("text") for b in (last.get("contentBlocks") or [])]]
    finally:
        stop(binary, d2, proc)
    print(json.dumps(out).replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
