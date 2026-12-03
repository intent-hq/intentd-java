#!/usr/bin/env python3
"""host.exec (wire) and ws.host.exec (agent binding): output, exit codes, timeouts, the cwd guard
and the parameter errors. Args: sock, scratch dir."""
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    folder = os.path.realpath(tempfile.mkdtemp(dir=sys.argv[2]))
    os.makedirs(os.path.join(folder, "sub"))
    ws = call("workspace.create", title="Exec", plainFolder=True, repositoryPath=folder)["workspace"]["id"]
    wire = {
        "echo": call("host.exec", command="echo", args=["hi", "there"]),
        "exit": call("host.exec", command="sh", args=["-c", "echo oops >&2; exit 7"]),
        "timeout": call("host.exec", command="sleep", args=["30"], timeoutMs=200),
        "env": call("host.exec", command="sh", args=["-c", "printf %s \"$FOO\""], env={"FOO": "bar"}),
        "pwd": call("host.exec", command="pwd", workspaceId=ws),
        "subCwd": call("host.exec", command="pwd", workspaceId=ws, cwd="sub"),
        "escape": call("host.exec", command="pwd", workspaceId=ws, cwd="../.."),
        "noCommand": call("host.exec", command="  "),
        "badArgs": call("host.exec", command="echo", args=[1]),
        "badEnv": call("host.exec", command="echo", env={"A": 1}),
        "badTimeout": call("host.exec", command="echo", timeoutMs=-5),
        "cwdNoWs": call("host.exec", command="pwd", cwd="sub"),
        "secretEnv": call("host.exec", command="echo", secretEnv={}),
        "spawn": call("host.exec", command="definitely-not-a-command-xyz"),
    }
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Execer")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-hostexec now")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"]["agentId"] == agent for e in sub.events(0.5)):
        pass
    conv = call("agent.getConversation", agentId=agent)
    tool = [b.get("output") for m in conv["messages"] if m["role"] == "assistant"
            for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    out = json.dumps({"wire": wire, "binding": tool[0][0]["text"] if tool else ""})
    print(out.replace(folder, "WS"))


if __name__ == "__main__":
    main()
