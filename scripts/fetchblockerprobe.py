#!/usr/bin/env python3
"""A transient provider fetch failure after streamed output (intentd agent_session.rs, monorepo#5419) on a second daemon
of the binary under test with the mock ACP agent behind a fake npx: the turn is not retried in place, its partial
output is kept, agent:failed is terminal, and a blocker naming the failure class is raised before it. Args: binary,
scratch dir."""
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
    behavior = {"response": "x", "streamBeforeErrorText": "Partial.", "promptRpcErrorAttempts": 5,
                "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "TypeError: fetch failed"}}}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_ATTEMPT_FILE": os.path.join(d, "attempts"), "INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS": "50",
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Fetch")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Fetcher", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed"]})
        sub.events(0.2)
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="go")
        seen = []
        deadline = time.time() + 60
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
            seen.extend(batch)
            if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                break
        out["events"] = [[e["type"], e["data"].get("error")] for e in seen]
        out["rows"] = [[m["role"], "".join(b.get("text") or "" for b in m["contentBlocks"] if b.get("type") == "text")]
                       for m in call("agent.getConversation", agentId=agent)["messages"]]
        meta = call("agent.get", agentId=agent)["agent"].get("metadata") or {}
        reason = meta.get("attentionRequestReason") or ""
        out["blocker"] = [meta.get("attentionRequestKind"), reason.split(". The in-place")[0]]
        out["prompts"] = open(os.path.join(d, "attempts")).read().strip()
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
