#!/usr/bin/env python3
"""A skipped completion is redelivered once the child's last wait ends without a turn (intentd
redeliver_completion_after_queue_mutation, monorepo#1280; turn fields kept, intentd bb43d11ce) on a second daemon with
mock agents behind the MCP bridge. Boss watches Kid; Kid's turn schedules a long background hook, so its agent:idle is
an interim idle (it still waits) and the watch stays armed. The user cancels the hook: no Kid turn runs, but the daemon
synthesizes Kid's completion as agent:idle reason queue_retraction, carrying the skipped idle's reply summary, and Boss
gets the completion wake. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    os.environ["INTENTD_MCP_BRIDGE_EXE"] = binary
    watch = "const k = (await ws.agent.list()).find(x => x.name === 'Kid').id; const w = await ws.agent.watch(k); return 'watching';"
    hook = "return await ws.hook.schedule({name: 'Later', delayMs: 3600000, ttlMs: 7200000, code: 'return {dispatch: false};'});"
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "ok", "rules": [
        {"ifPromptContains": "watch-now", "response": "watching", "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "watch", "code": watch}}]},
        {"ifPromptContains": "hook-now", "response": "Kid is waiting on its hook.", "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "hook", "code": hook}}]}]})
    d, _, proc, sock = daemon(binary, scratch, "d", log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Retract")["workspace"]["id"]
        boss = ids["BOSS"] = call("agent.create", workspaceId=ws, provider="mock", name="Boss")["agent"]["id"]
        kid = ids["KID"] = call("agent.create", workspaceId=ws, provider="mock", name="Kid")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        seen = []

        def idle_of(agent, limit=60):
            deadline = time.time() + limit
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3)]
                seen.extend(batch)
                if any(e["data"].get("agentId") == agent for e in batch):
                    return True
            return False

        call("agent.sendMessage", agentId=boss, workspaceId=ws, content="watch-now")
        idle_of(boss)
        call("agent.sendMessage", agentId=kid, workspaceId=ws, content="hook-now")
        idle_of(kid)
        time.sleep(1.0)
        seen.extend(e["event"] for e in sub.events(0.5))
        subs = call("agent.getSubscriptions", agentId=boss, workspaceId=ws)
        out["armed"] = subs if not isinstance(subs, dict) else [s.get("actorIds") for s in subs.get("subscriptions") or []]
        hooks = call("hook.list", workspaceId=ws)["hooks"]
        out["kidHook"] = [h["name"] for h in hooks]
        seen.clear()
        call("hook.cancel", workspaceId=ws, hookId=hooks[0]["hookId"])
        deadline = time.time() + 30
        rebuilt = None
        while time.time() < deadline:
            seen.extend(e["event"] for e in sub.events(0.3))
            rebuilt = next((e for e in seen if e["data"].get("agentId") == kid and e["data"].get("reason") == "queue_retraction"), None)
            if rebuilt and any(e["data"].get("agentId") == boss for e in seen):
                break
        out["rebuilt"] = None if rebuilt is None else {k: rebuilt["data"].get(k) for k in ("reason", "status", "agentName", "lastResponseSummary", "isWaitingForOtherAgents")}
        conv = call("agent.getConversation", agentId=boss)["messages"]
        wakes = ["".join(b.get("text", "") for b in m["contentBlocks"]) for m in conv if m["role"] == "user"]
        out["bossWoken"] = [("Kid" in w and "completed" in w) for w in wakes[1:]]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
