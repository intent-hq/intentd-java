#!/usr/bin/env python3
"""The monitoring-idle advisory (intentd deliver_monitoring_idle_advisory, intent-hq/intent#4254) on a second daemon
with mock agents behind the MCP bridge. Boss watches Kid. Kid's turn subscribes to events and ends: its idle is not its
completion (an event subscription never expires), so Boss gets one advisory wake ("is idle but still waiting on
external monitoring", watchStillArmed, childExternallyWaiting, the live subscription) and the watch stays armed. A
second idle in the same wait is silent; a new subscription advises again marked (new). When Kid removes its
subscriptions, the deferred idle settles and Boss gets the real completion wake. Args: binary, scratch dir."""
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
    watch = "const k = (await ws.agent.list()).find(x => x.name === 'Kid').id; await ws.agent.watch(k); return 'watching';"
    keep = "await ws.note.create('sub-' + s.subscriptionId, s.subscriptionId);"
    sub1 = "const s = await ws.event.subscribe(['file:changed']); " + keep + " return 'subscribed';"
    sub2 = "const s = await ws.event.subscribe(['task:*']); " + keep + " return 'subscribed again';"
    unsub = ("const notes = await ws.note.list(); for (const n of notes) { if ((n.title || '').startsWith('sub-')) "
             "{ await ws.event.unsubscribe(n.title.slice(4)); } } return 'cleared';")
    rule = lambda word, code: {"ifPromptContains": word, "response": word + " done",
                               "toolCalls": [{"name": "workspace_api", "arguments": {"summary": word, "code": code}}]}
    os.environ["MOCK_AGENT_BEHAVIOR"] = json.dumps({"response": "ok", "rules": [
        rule("watch-now", watch), rule("sub-one", sub1), rule("sub-two", sub2), rule("unsub-all", unsub)]})
    d, _, proc, sock = daemon(binary, scratch, "d", log)
    out = {}
    ids = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Advise")["workspace"]["id"]
        boss = ids["BOSS"] = call("agent.create", workspaceId=ws, provider="mock", name="Boss")["agent"]["id"]
        kid = ids["KID"] = call("agent.create", workspaceId=ws, provider="mock", name="Kid")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)

        def turn(agent, text, settle=1.5):
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=text)
            deadline = time.time() + 60
            while time.time() < deadline:
                if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.3)):
                    break
            time.sleep(settle)

        def boss_wakes():
            conv = call("agent.getConversation", agentId=boss)["messages"]
            return [m for m in conv if m["role"] == "user"][1:]

        turn(boss, "watch-now")
        turn(kid, "sub-one")
        wakes = boss_wakes()
        first = wakes[-1] if wakes else None
        text = "".join(b.get("text", "") for b in first["contentBlocks"]) if first else ""
        meta = (first or {}).get("metadata") or {}
        out["advisory"] = [len(wakes), "is idle but still waiting on external monitoring" in text, "Live event subscriptions:" in text,
                           "file:changed" in text, "(new)" in text, meta.get("watchStillArmed"), meta.get("childExternallyWaiting"),
                           len(meta.get("waitingOnEventSubscriptions") or [])]
        turn(boss, "plain hello")
        n = len(boss_wakes())
        turn(kid, "nothing new here")
        out["sameWait"] = len(boss_wakes()) - n
        turn(kid, "sub-two")
        wakes = boss_wakes()
        text = "".join(b.get("text", "") for b in wakes[-1]["contentBlocks"]) if wakes else ""
        out["newSub"] = [len(wakes) - n, "task:*" in text, "(new)" in text]
        n = len(boss_wakes())
        turn(kid, "unsub-all", settle=3.0)
        wakes = boss_wakes()
        text = "".join(b.get("text", "") for b in wakes[-1]["contentBlocks"]) if wakes else ""
        out["settled"] = [len(wakes) - n >= 1, "still waiting on external monitoring" not in text, "Kid" in text]
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
