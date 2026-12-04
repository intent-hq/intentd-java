#!/usr/bin/env python3
"""The Codex ::browser-complete directive strip (intentd intent-acp control_marker.rs, intent-hq/intent#10267) on a
second daemon of the binary under test with the mock ACP agent behind a fake npx. A well-formed directive at the very
start of an assistant text block is removed even when it arrives split over chunks; the same text later in a block
stays; a block that is only the directive is dropped; a malformed start is kept as written. Each case is one turn whose
reply is read back from agent.getConversation. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersprobe import fake_toolchain  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def chunks(*texts):
    return [{"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": t}} for t in texts]


CASES = {
    "SPLIT": chunks("::browser-", 'complete{title="Done \\"x\\""}', "\n\nReal answer."),
    "LATER": chunks("Hi ::browser-complete{title=\"x\"} there"),
    "ONLY": chunks('\n::browser-complete{title="x"}\n'),
    "BAD": chunks("::browser-complete{oops"),
    "THOUGHT": None,  # its rule is built below
}


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    bindir = os.path.join(scratch, "bin")
    fake_toolchain(bindir, os.path.join(scratch, "report"))
    rules = [{"ifPromptContains": k, "rawUpdates": v, "omitResponse": True} for k, v in CASES.items() if k != "THOUGHT"]
    # A thought chunk first: the directive check applies to the first assistant text block after it.
    rules.append({"ifPromptContains": "THOUGHT", "omitResponse": True,
                  "rawUpdates": [{"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}}] + chunks('::browser-complete{a="b"}', " kept")})
    behavior = {"response": "fallback", "rules": rules}
    env = dict(os.environ)
    env.update({"PATH": bindir + os.pathsep + "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "MOCK_AGENT_BEHAVIOR": json.dumps(behavior),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "MOCK_AGENT_SESSION_MCP", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Directive")["workspace"]["id"]
        agent = call("agent.create", workspaceId=ws, provider="claude-code", name="Model", model="mock-model")["agent"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
        sub.events(0.2)
        for case in CASES:
            call("agent.sendMessage", agentId=agent, workspaceId=ws, content="case " + case)
            deadline = time.time() + 60
            while time.time() < deadline:
                if any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.3)):
                    break
            conv = call("agent.getConversation", agentId=agent)["messages"]
            last = conv[-1] if conv else {}
            out[case] = [b.get("text") for b in last.get("contentBlocks") or [] if b.get("type") == "text"] if last.get("role") == "assistant" else "no reply"
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
