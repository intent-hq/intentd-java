#!/usr/bin/env python3
"""Session recovery history replay (intentd history_xml.rs format_history_as_xml, agent_manager.rs take_recreated):
on a second daemon of the binary under test, a claude-code agent (the mock ACP agent behind a fake npx; no real CLI)
whose provider cannot reopen its session (no loadSession) talks two turns; after a daemon restart its stored session
is recreated, so the next prompt starts with the prior conversation as <supervisor> XML (user rows and agent
responses grouped in exchanges, text XML-escaped, tool inputs and outputs middle-truncated to
agents.historyReplayToolContentChars and marked) and then the new message; the turn after it has no replay. A provider
that reopens its session (loadSession) gets no replay. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def run(binary, scratch, name, behavior):
    d = os.path.join(scratch, name)
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, name + "-bin")
    fake_toolchain(bindir, os.path.join(scratch, name + "-report"))
    prompts = os.path.join(scratch, name + "-prompts.log")
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "MOCK_AGENT_PROMPT_LOG": prompts, "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, name + ".log"), "w")
    proc, sock = start(binary, d, env, log)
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

    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        call("settings.update", changes=[{"path": "agents.historyReplayToolContentChars", "value": 500}])
        ws = call("workspace.create", title="Replay " + name)["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Replay", model="mock-model")["agent"]["id"]
        turn(sock, "first <b>question</b> & more")
        turn(sock, "second question with TOOLTIME")
    finally:
        stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    try:
        turn(sock, "third after restart")
        turn(sock, "fourth")
    finally:
        stop(binary, d, proc)
    return [json.loads(line) for line in open(prompts)]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    long_output = "x" * 2000
    behavior = {"response": "Replay reply.", "agentInfo": {"name": "@agentclientprotocol/claude-agent-acp", "version": "0.95.0"},
                "rules": [{"ifPromptContains": "TOOLTIME", "response": "Replay reply.", "rawUpdates": [
                    {"sessionUpdate": "tool_call", "toolCallId": "t-read", "title": "Read file", "kind": "read", "status": "in_progress",
                     "rawInput": {"path": "a.txt"}},
                    {"sessionUpdate": "tool_call_update", "toolCallId": "t-read", "status": "completed", "rawOutput": long_output,
                     "content": [{"type": "content", "content": {"type": "text", "text": long_output}}]}]}]}
    out = {}
    prompts = run(binary, scratch, "plain", behavior)
    texts = [p["text"] for p in prompts]
    third = texts[2] if len(texts) > 2 else ""
    out["turns"] = len(texts)
    out["beforeRestart"] = ["<supervisor>" in t for t in texts[:2]]
    out["replayed"] = [third.startswith("<supervisor>\nThe previous ACP session was lost."), third.count("<exchange>"),
                       "first &lt;b&gt;question&lt;/b&gt; &amp; more" in third, "<text>Replay reply.</text>" in third,
                       "</supervisor>\n\nthird after restart" in third, "third after restart</text>" not in third]
    body = third[third.find("<exchange>"):]
    out["toolBlocks"] = ['<tool_use name="Read file" tool_use_id="t-read">' in body, '<tool_result tool_use_id="t-read" is_error="false" truncated="true" original_chars="2000">' in body,
                         "... [1560 characters truncated] ..." in body]
    out["afterReplay"] = "<supervisor>" in (texts[3] if len(texts) > 3 else "")
    reopened = run(binary, scratch, "load", dict(behavior, loadSession=True))
    out["withLoadSession"] = [len(reopened), any("<supervisor>" in p["text"] for p in reopened)]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
