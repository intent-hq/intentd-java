#!/usr/bin/env python3
"""Mid-turn stall detection (intentd agent_session.rs: stream stall advisory monorepo#3402, terminal provider stall
intent#5395, the daemon-raised blocker and its clearing intent#7182) on a second daemon of the binary under test with
the mock ACP agent behind a fake npx and short thresholds: a prompt silent past the advisory threshold emits one
agent:stream:status "stalled" and, when output arrives, "resumed"; a prompt silent past the terminal threshold fails
with "provider stall: ..." and raises a blocker under the reserved "Turn ended after a provider stall: " prefix; the
agent's next successful turn clears it; an agent cannot raise a blocker with that prefix itself. Args: binary,
scratch dir. A turn that ends normally after a silent tail past INTENTD_SILENT_TAIL_SUSPECT_MS carries silentTailMs and
suspectedTruncated on agent:idle; a delegated child whose task is still in progress is redriven with the
[SYSTEM NOTE] Automatic redrive nudge (an auto_redrive user row) instead (monorepo#2669, #2863)."""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

DELEGATE = """const notes = await ws.note.list();
const n = notes.find((x) => x.title === 'Trunc task');
const r = await ws.agent.delegate({ taskNoteId: n.id, provider: 'claude-code', model: 'mock-model' });
return { ok: r.ok };"""
RESERVED = """try { await ws.agent.reportBlocker('Turn ended after a provider stall: made up'); return 'raised'; }
catch (e) { return e.message.split('\\n')[0]; }"""


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    behavior = {"response": "Fine.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "rules": [{"ifPromptContains": "SLOWISH", "response": "Late but here.", "delayMs": 1500},
                          {"ifPromptContains": "HANG", "response": "never", "delayMs": 8000},
                          {"ifPromptContains": "TAIL-ROOT", "response": "Root reply.", "silentTailBeforeResultMs": 1400},
                          {"ifPromptContains": "TRUNCATE-ME", "response": "Partial child reply.", "silentTailBeforeResultMs": 1400},
                          {"ifPromptContains": "DELEGATE-NOW", "response": "Delegated.", "emitToolBlocks": True,
                           "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "delegate", "code": DELEGATE}}]},
                          {"ifPromptContains": "RESERVED", "response": "Tried.", "emitToolBlocks": True,
                           "toolCalls": [{"name": "workspace_api", "arguments": {"summary": "reserve", "code": RESERVED}}]}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0", "INTENTD_STREAM_STALL_MS": "600", "INTENTD_PROVIDER_STALL_TERMINAL_MS": "3000", "INTENTD_SILENT_TAIL_SUSPECT_MS": "1000",
                "INTENTD_MCP_BRIDGE_EXE": binary})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Stalls")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Staller", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:stream:status"]})
        idle_sub = Conn(sock)
        idle_sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        idle_sub.events(0.2)
        sub.events(0.2)

        def turn(content):
            seen = []
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
            deadline = time.time() + 60
            while time.time() < deadline:
                batch = [e["event"] for e in sub.events(0.3) if e["event"]["data"].get("agentId") == agent]
                seen.extend(batch)
                if any(e["type"] in ("agent:idle", "agent:failed") for e in batch):
                    break
            rows = []
            for e in seen:
                if e["type"] == "agent:stream:status" and e["data"].get("phase") in ("stalled", "resumed"):
                    rows.append([e["data"]["phase"], e["data"].get("level"), "silentMs" in e["data"]])
                elif e["type"] == "agent:failed":
                    rows.append(["agent:failed", re.sub(r"for [0-9.]+m?s", "for <d>", e["data"].get("error") or "")])
                elif e["type"] == "agent:idle":
                    rows.append(["agent:idle"])
            return rows

        def attention():
            a = call("agent.get", agentId=agent)["agent"]
            a = a.get("metadata") or a
            reason = a.get("attentionRequestReason") or ""
            return [a.get("attentionRequestKind"), reason[:len("Turn ended after a provider stall: ")], "error class: provider stall" in reason]

        out["stalledThenResumed"] = turn("SLOWISH please")
        out["terminal"] = turn("HANG please")
        out["blocker"] = attention()
        # The failed turn's message is requeued for agent.retry; drop it so the next send runs alone.
        q = call("agent.getQueue", agentId=agent, workspaceId=ws)
        for m in q.get("queue") or q.get("messages") or []:
            call("agent.removeQueuedMessage", agentId=agent, workspaceId=ws, messageId=m["id"])
        out["recovered"] = turn("all good now")
        out["blockerCleared"] = attention()
        turn("RESERVED prefix")
        conv = call("agent.getConversation", agentId=agent)["messages"]
        results = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if b.get("type") == "tool_result"]
        last = results[-1] if results else None
        text = last[0]["text"] if isinstance(last, list) and last and isinstance(last[0], dict) else last
        out["reservedRefused"] = text
        # Silent tail: a root agent's suspicious normal ending only carries the advisory fields.
        idle_sub.events(0.2)
        turn("TAIL-ROOT please")
        idles = [e["event"]["data"] for e in idle_sub.events(0.5) if e["event"]["data"].get("agentId") == agent]
        last_idle = idles[-1] if idles else {}
        out["silentTail"] = [last_idle.get("suspectedTruncated"), (last_idle.get("silentTailMs") or 0) >= 1000]
        # A delegated child whose task is in progress gets the auto-redrive nudge instead.
        task = call("note.create", workspaceId=ws, title="Trunc task", content="TRUNCATE-ME and finish the work")["note"]["id"]
        call("task.markAsTask", workspaceId=ws, noteId=task, status="not_started")
        turn("DELEGATE-NOW please")
        child = None
        deadline = time.time() + 60
        while time.time() < deadline and child is None:
            child = next((a for a in call("agent.list", workspaceId=ws)["agents"] if a.get("parentAgentId") == agent), None)
            time.sleep(0.3)
        rows = []
        deadline = time.time() + 60
        while child and time.time() < deadline:
            conv = call("agent.getConversation", agentId=child["id"])["messages"]
            rows = [[m["role"], ((m["contentBlocks"][0].get("text") or "")[:70] if m["contentBlocks"] else None), (m.get("metadata") or {}).get("type")] for m in conv]
            if len(rows) >= 4 and rows[-1][0] == "assistant":
                break
            time.sleep(0.5)
        out["truncationRedrive"] = [r for r in rows if r[0] in ("assistant", "user")][1:]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
