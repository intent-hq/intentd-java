#!/usr/bin/env python3
"""Terminal turn-failure bookkeeping (intentd agent_manager.rs persist_terminal_error_status /
publish_error_status_and_requeue, monorepo#840 #940 #2009) on a second daemon of the binary under test with the mock
ACP agent behind a fake npx: a failed turn persists status error with stop_reason before its events, publishes
agent:status-changed with stopReason, and appends one system turn-failure card per distinct failure; three identical
failures in a row mark the session corrupted (sessionCorrupted on the event and agent.get) and quarantine it: a new
send parks in the queue without a prompt. Each failed message is requeued at the queue front (requeuedAfterFailure)
for agent.retry, which clears the streak and redrives the front entry. Args: binary, scratch dir."""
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
    prompts = os.path.join(d, "prompts.log")
    behavior = {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "model unavailable"}}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Failures")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Failing", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:failed", "agent:status-changed"]})
        sub.events(0.2)

        def prompt_count():
            return sum(1 for _ in open(prompts)) if os.path.exists(prompts) else 0

        def send(content):
            r = call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            seen = []
            deadline = time.time() + 30
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] == "agent:failed" for e in batch):
                    break
                if r.get("queued") and time.time() > deadline - 27:
                    break
            seen.extend(e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent)
            status = [e["data"] for e in seen if e["type"] == "agent:status-changed" and e["data"].get("status") == "error"]
            return {"queued": r.get("queued"), "quarantined": r.get("quarantined"), "failed": sum(1 for e in seen if e["type"] == "agent:failed"),
                    "statusEvent": [[x.get("stopReason"), x.get("sessionCorrupted"), bool(x.get("stopReasonTimestamp"))] for x in status]}

        def state():
            a = call("agent.get", agentId=agent)["agent"]
            conv = call("agent.getConversation", agentId=agent)["messages"]
            cards = sum(1 for m in conv if m["role"] == "system" and any(((b.get("meta") or {}).get("kind")) == "turn-failure" for b in m["contentBlocks"]))
            return {"status": a.get("status"), "stopReason": a.get("stopReason"), "sessionCorrupted": a.get("sessionCorrupted"), "cards": cards}

        out["first"] = [send("one"), state()]
        out["second"] = [send("two"), state()]
        out["third"] = [send("three"), state()]
        before = prompt_count()
        out["quarantined"] = [send("four"), prompt_count() - before, state()["status"]]
        q = call("agent.getQueue", agentId=agent, workspaceId=ws)
        out["parked"] = [m.get("content") for m in (q.get("queue") or q.get("messages") or [])]
        sub.events(0.2)
        r = call("agent.retry", agentId=agent, workspaceId=ws)
        deadline = time.time() + 30
        failed = 0
        while time.time() < deadline and not failed:
            failed = sum(1 for e in sub.events(0.3) if e["event"]["type"] == "agent:failed" and e["event"]["data"].get("agentId") == agent)
        time.sleep(0.5)
        out["retried"] = [r.get("redriven"), failed, prompt_count() - before, state()]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
