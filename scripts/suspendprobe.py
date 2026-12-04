#!/usr/bin/env python3
"""A sleep-induced turn failure (intentd agent_session.rs enroll_suspend_interrupted_turn, suspend.rs, the wake-resume
self-heal) on a second daemon of the binary under test with the mock ACP agent behind a fake npx. The e2e seam
INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS makes every turn window overlap a host suspend, as in intentd's WSS e2e; the
mock answers the first three prompts (the attempt and its two in-place fetch retries) with a transient upstream
disconnect ("Connection reset by peer"), later ones normally. The turn is not failed: its partial turn is stored tagged interruptReason system_suspend, the terminal
event is agent:stream:end with stopReason interrupted and interruptReason system_suspend (no agent:failed), and an
interrupted_agent row tagged system_suspend is written. The self-heal (INTENTD_WAKE_RESUME_SELF_HEAL_MS) then resumes
it without any client: the continuation turn runs and the row is resolved. A terminal error in the same window still
fails the turn. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

RESET = {"code": -32603, "message": "Internal error", "data": {"details": "read ECONNRESET: Connection reset by peer"}}


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Resumed fine.", "promptRpcError": RESET, "promptRpcErrorAttempts": 3,
                "rules": [{"ifPromptContains": "TERMINAL", "response": "x",
                           "promptRpcError": {"code": -32603, "message": "Internal error", "data": {"details": "400 Bad Request: connection reset"}}}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_ATTEMPT_FILE": os.path.join(scratch, "attempts"), "INTENTD_FILE_WATCH": "0",
                "INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS": "30", "INTENTD_WAKE_RESUME_SELF_HEAL_MS": "1500"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR", "INTENTD_SPAWN_RETRY_BACKOFF_MS"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Sleep")["workspace"]["id"]
        agent = ids["AGENT"] = call("agent.create", workspaceId=ws, provider="claude-code", name="Sleeper", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:stream:end", "agent:failed", "agent:idle"]})
        sub.events(0.2)
        seen = []
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="work through the night")
        deadline = time.time() + 60
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent]
            seen.extend(batch)
            if any(e["type"] == "agent:stream:end" and e["data"].get("stopReason") == "interrupted" for e in batch):
                break
        pending = call("agent.listInterrupted")
        out["enrolled"] = {"end": [[e["data"].get("stopReason"), e["data"].get("interruptReason")] for e in seen if e["type"] == "agent:stream:end"],
                           "failed": [e["type"] for e in seen if e["type"] == "agent:failed"],
                           "pending": [[r.get("agentId"), r.get("prevStatus")] for r in pending.get("agents") or []]}
        # The self-heal resumes it: the continuation turn completes on the next prompt.
        deadline = time.time() + 60
        resumed_end = lambda e: e["type"] == "agent:stream:end" and e["data"].get("stopReason") != "interrupted"
        done = any(resumed_end(e) for e in seen)
        while time.time() < deadline and not done:
            batch = [e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent]
            seen.extend(batch)
            done = any(resumed_end(e) for e in batch)
        conv = call("agent.getConversation", agentId=agent)["messages"]
        out["resumed"] = {"done": done,
                          "rows": [[m["role"], (m.get("metadata") or {}).get("interruptReason"), (m.get("metadata") or {}).get("type")] for m in conv],
                          "lastReply": "".join(b.get("text", "") for b in conv[-1]["contentBlocks"]) if conv else None,
                          "pendingAfter": len(call("agent.listInterrupted").get("agents") or [])}
        # A terminal error in the same overlapping window still fails the turn.
        seen.clear()
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="TERMINAL now")
        deadline = time.time() + 60
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.4) if e["event"]["data"].get("agentId") == agent]
            seen.extend(batch)
            if any(e["type"] in ("agent:failed", "agent:idle") for e in batch):
                break
        out["terminal"] = sorted(set(e["type"] for e in seen if e["type"] in ("agent:failed",)) | set(
            "interrupted" for e in seen if e["type"] == "agent:stream:end" and e["data"].get("stopReason") == "interrupted"))
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
