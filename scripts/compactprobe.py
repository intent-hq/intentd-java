#!/usr/bin/env python3
"""Tool-payload compaction (intentd retention.rs run_tool_payload_compaction_tick, agent_repo
compact_tool_payloads_before, agent_ops.rs mark_pruned_tool_bodies, message_payload.rs replay previews) on a second
daemon of the binary under test with the mock ACP agent behind a fake npx: a turn's 6000-character tool output is
stored as a full side row; once its message is older than agents.toolPayloadRetentionDays the retention tick (moved
to 1 s, INTENTD_RETENTION_FIRST_TICK_MS) replaces it with a tool_result_output_replay preview at
agents.historyReplayToolContentChars; agent.getMessageBlock then serves the stored preview with outputPruned: true;
the session recovery replay after a restart quotes the preview marked with the original size. With the setting at 0
nothing is compacted. Args: binary, scratch dir."""
import json
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def kinds(db):
    con = sqlite3.connect(db)
    out = sorted(r[0] for r in con.execute("SELECT kind FROM agent_message_payload"))
    con.close()
    return out


def age(db):
    con = sqlite3.connect(db)
    con.execute("UPDATE agent_message SET created_at = '2020-01-01T00:00:00.000Z'")
    con.commit()
    con.close()


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    prompts = os.path.join(scratch, "prompts.log")
    long_output = "".join(chr(ord("a") + i % 26) for i in range(6000))
    behavior = {"response": "Compact reply.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "rules": [{"ifPromptContains": "TOOLTIME", "response": "Compact reply.", "rawUpdates": [
                    {"sessionUpdate": "tool_call", "toolCallId": "t-big", "title": "Read file", "kind": "read", "status": "in_progress",
                     "rawInput": {"path": "big.txt"}},
                    {"sessionUpdate": "tool_call_update", "toolCallId": "t-big", "status": "completed", "rawOutput": long_output,
                     "content": [{"type": "content", "content": {"type": "text", "text": long_output}}]}]}]}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0", "INTENTD_RETENTION_FIRST_TICK_MS": "1000"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    db = os.path.join(d, "intentd.db")
    out = {}
    agent = ws = None

    def turn(sock, content):
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        res(Conn(sock).call("agent.sendMessage", {"agentId": agent, "workspaceId": ws, "content": content}))
        deadline = time.time() + 120
        while time.time() < deadline:
            if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                return

    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Compact")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Compact", model="mock-model")["agent"]["id"]
        turn(sock, "hello")
        turn(sock, "please TOOLTIME")
        call("settings.update", changes=[{"path": "agents.historyReplayToolContentChars", "value": 500}])
    finally:
        stop(binary, d, proc)
    out["stored"] = kinds(db)
    age(db)
    proc, sock = start(binary, d, env, log)
    time.sleep(3)
    out["disabled"] = kinds(db)
    try:
        res(Conn(sock).call("settings.update", {"changes": [{"path": "agents.toolPayloadRetentionDays", "value": 1}]}))
    finally:
        stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    try:
        time.sleep(3)
        out["compacted"] = kinds(db)
        call = lambda m, **p: res(Conn(sock).call(m, p))
        conv = call("agent.getConversation", agentId=agent)["messages"]
        found = None
        for m in conv:
            for b in m.get("contentBlocks", []):
                if b.get("type") == "tool_result":
                    found = (m["id"], b["id"])
        block = call("agent.getMessageBlock", agentId=agent, messageId=found[0], blockId=found[1]) if found else {}
        b = (block.get("block") if isinstance(block, dict) else None) or {}
        out["block"] = [b.get("outputPruned"), b.get("outputTruncated"), isinstance(b.get("output"), str) and len(b.get("output")) < 6000]
        turn(sock, "after compaction")
    finally:
        stop(binary, d, proc)
    texts = [json.loads(line)["text"] for line in open(prompts)]
    last = texts[-1] if texts else ""
    body = last[last.find("<exchange>"):]
    out["replay"] = [last.startswith("<supervisor>"), '<tool_result tool_use_id="t-big" is_error="false" truncated="true" original_chars="6000">' in body,
                     "... [5560 characters truncated] ..." in body]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
