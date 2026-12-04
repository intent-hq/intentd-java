#!/usr/bin/env python3
"""Spawn retry (intentd agent_manager.rs retry_spawn_owned, is_retryable_spawn_error, retry_backoff_ms) on a second
daemon of the binary under test with the mock ACP agent behind a fake npx: a session setup that fails with a transient
error (a timeout) is retried up to 3 attempts with an agent:stream:status "spawn-retry" warning before each retry
(INTENTD_SPAWN_RETRY_BACKOFF_MS pins the delays), and the turn then runs; a setup that keeps failing fails the turn
after the third attempt; a non-transient setup failure is not retried. Silent redrive (monorepo#764): a prompt whose
transport closes before any output is redriven once on a fresh child with nothing user-visible; a second such failure
is terminal ("session/prompt transport closed before output: ..."). A transient provider fetch failure with no output is
retried in place up to twice (monorepo#3007); a third failure, or a terminal-looking one (401), surfaces. A prompt that
stays silent for the idle window is cancelled and a persisted [SYSTEM WARNING] turn continues the work; the 4th
back-to-back timeout is terminal. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def run(binary, scratch, name, behavior, content="hello", extra=None):
    d = os.path.join(scratch, name)
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_ATTEMPT_FILE": os.path.join(d, "attempts"), "INTENTD_SPAWN_RETRY_BACKOFF_MS": "100,200", "INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS": "50",
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    env.update(extra or {})
    log = open(os.path.join(d, "daemon.log"), "w")
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Retry")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Retrier", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:stream:status"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
        seen = []
        deadline = time.time() + 90
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent]
            seen.extend(batch)
            if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                break
        rows = [[m["role"], ((m["contentBlocks"][0].get("text") or "")[:60] if m["contentBlocks"] else None)] for m in call("agent.getConversation", agentId=agent)["messages"]]
    finally:
        stop(binary, d, proc)
    events = []
    for e in seen:
        if e["type"] == "agent:stream:status" and e["data"].get("phase") == "spawn-retry":
            events.append(["spawn-retry", e["data"].get("message"), e["data"].get("level")])
        elif e["type"] == "agent:failed":
            events.append(["agent:failed", e["data"].get("error")])
        elif e["type"] == "agent:idle":
            events.append(["agent:idle"])
    attempts = open(os.path.join(d, "attempts")).read().strip() if os.path.exists(os.path.join(d, "attempts")) else None
    return {"events": events, "rows": rows, "sessionNewCalls": attempts}


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    fake_toolchain(os.path.join(scratch, "bin"), os.path.join(scratch, "report"))
    timeout = {"code": -32603, "message": "upstream timed out"}
    fetch = {"code": -32603, "message": "Internal error", "data": {"details": "TypeError: fetch failed"}}
    out = {
        "recovers": run(binary, scratch, "recovers", {"response": "Third time lucky.", "sessionNewRpcError": timeout, "sessionNewRpcErrorAttempts": 2}),
        "exhausted": run(binary, scratch, "exhausted", {"response": "x", "sessionNewRpcError": timeout, "sessionNewRpcErrorAttempts": 5}),
        "notRetried": run(binary, scratch, "notRetried", {"response": "x", "sessionNewRpcError": {"code": -32602, "message": "bad cwd"}, "sessionNewRpcErrorAttempts": 5}),
        "silentRedrive": run(binary, scratch, "silentRedrive", {"response": "Recovered.", "exitDuringPromptOnAttempt": 1}),
        "redriveSpent": run(binary, scratch, "redriveSpent", {"response": "x", "exitDuringPromptAttempts": 5}),
        "fetchRetry": run(binary, scratch, "fetchRetry", {"response": "Fetched at last.", "promptRpcError": fetch, "promptRpcErrorAttempts": 2}),
        "fetchSpent": run(binary, scratch, "fetchSpent", {"response": "x", "promptRpcError": fetch, "promptRpcErrorAttempts": 5}),
        "idleWarned": run(binary, scratch, "idleWarned", {"response": "Back to work.", "rules": [{"ifPromptContains": "SILENT & please", "response": "late", "delayMs": 6000}]},
                          content="SILENT & please", extra={"INTENTD_PROMPT_IDLE_TIMEOUT_MS": "1500"}),
        "idleSpent": run(binary, scratch, "idleSpent", {"response": "late", "delayMs": 6000}, extra={"INTENTD_PROMPT_IDLE_TIMEOUT_MS": "1500"}),
        "notTransient": run(binary, scratch, "notTransient", {"response": "x", "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "fetch failed: 401 Unauthorized"}}, "promptRpcErrorAttempts": 5}),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
