#!/usr/bin/env python3
"""Real-provider launch: a grok agent whose binary (providers.paths.grok) is a
wrapper around the mock ACP agent. Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import stat
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    mock = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mock-acp-agent.mjs")
    wrapper = os.path.join(scratch, "bin", "grok")
    os.makedirs(os.path.dirname(wrapper), exist_ok=True)
    open(wrapper, "w").write(
        "#!/bin/sh\n"
        f"env > '{scratch}/env.txt'\n"
        f"pwd > '{scratch}/cwd.txt'\n"
        f"MOCK_AGENT_RPC_LOG='{scratch}/rpc.jsonl' exec node '{mock}' \"$@\"\n")
    os.chmod(wrapper, os.stat(wrapper).st_mode | stat.S_IXUSR)
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    call("settings.update", changes=[{"path": "providers.paths", "value": {"grok": wrapper}}])
    ws = call("workspace.create", title="Launch")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="grok", model="grok-4.5")["agent"]["id"]
    sub.events(0.3)
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello launch")
    deadline = time.time() + 40
    idle = False
    while time.time() < deadline and not idle:
        for e in sub.events(0.5):
            if e["event"]["type"] == "agent:idle":
                idle = True
    rpc = [json.loads(line) for line in open(os.path.join(scratch, "rpc.jsonl"))] if os.path.exists(os.path.join(scratch, "rpc.jsonl")) else []
    env = dict(line.rstrip("\n").split("=", 1) for line in open(os.path.join(scratch, "env.txt")) if "=" in line)
    out = {"idle": idle}
    out["argv"] = rpc[0]["argv"] if rpc else None
    out["methods"] = [r["method"] for r in rpc]
    new = next((r["params"] for r in rpc if r["method"] == "session/new"), {})
    proc_cwd = open(os.path.join(scratch, "cwd.txt")).read().strip()
    out["sessionNew"] = {"cwdIsProcessCwd": os.path.realpath(new.get("cwd", "")) == os.path.realpath(proc_cwd),
                         "mcpServers": [{"name": m.get("name"), "args": m.get("args", [])[:2]}
                                        for m in new.get("mcpServers") or []],
                         "meta": new.get("_meta")}
    out["setModel"] = next((r["params"] for r in rpc if r["method"] == "session/set_model"), None)
    prompt = next((r["params"] for r in rpc if r["method"] == "session/prompt"), {})
    text = "".join(b.get("text", "") for b in prompt.get("prompt", []))
    out["firstPrompt"] = {"hasBody": "hello launch" in text, "carriesSystemPrompt": len(text) > 2000}
    out["env"] = {"pathHead": env.get("PATH", "").split(":")[0] == os.path.dirname(wrapper),
                  "codexConfig": "CODEX_CONFIG" in env, "nodeOptions": env.get("NODE_OPTIONS"),
                  "opencodeConfig": "OPENCODE_CONFIG_CONTENT" in env}
    conv = call("agent.getConversation", agentId=agent)
    out["roles"] = [m["role"] for m in conv["messages"]]
    call("settings.update", changes=[{"path": "providers.paths", "value": {}}])
    print(json.dumps(out).replace(ws, "<ws>").replace(agent, "<agent>").replace(scratch, "<s>"))


if __name__ == "__main__":
    main()
