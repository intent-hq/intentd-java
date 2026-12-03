#!/usr/bin/env python3
"""agent.create / get / list over the Unix socket (no live session yet). Args: sock, scratch dir. Prints one JSON line."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = call("workspace.create", title="Agents")["workspace"]["id"]
    ids = {}

    def hide(v):
        text = json.dumps(v).replace(ws, "<ws>")
        for k, i in ids.items():
            text = text.replace(i, "<" + k + ">")
        text = re.sub(r'"(createdAt|updatedAt|lastActivity)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'"Agent [0-9a-f]{6}"', '"Agent <hex>"', text)
        return json.loads(text)

    out = {}
    out["noDefault"] = call("agent.create", workspaceId=ws)
    a = call("agent.create", workspaceId=ws, provider="mock", name="Worker", metadata={"initialMessage": " ", "remotePlacement": 1, "x": 1})
    ids["a"] = a["agent"]["id"]
    out["create"] = [hide(a), bool(re.fullmatch(r"agent-[0-9a-f-]{36}", ids["a"]))]
    b = call("agent.create", workspaceId=ws, provider="mock", model="m1", reasoningEffort="high", isBackground=True)
    ids["b"] = b["agent"]["id"]
    out["createUnnamed"] = hide(b)
    out["get"] = hide(call("agent.get", agentId=ids["a"]))
    out["list"] = hide(call("agent.list", workspaceId=ws))
    live = sub.events(0.5)
    stored = {r["id"]: r.get("sessionId") for r in call("event.query", workspaceId=ws, eventType="agent:created")}
    out["events"] = hide([[e["event"]["type"], stored.get(e["event"]["id"]), "sessionId" in e["event"], e["event"]["data"]] for e in live])
    out["errors"] = hide({
        "agentId": call("agent.create", workspaceId=ws, agentId="x"),
        "noWs": call("agent.create"),
        "compound": call("agent.create", workspaceId=ws, model="a:b"),
        "unknownProvider": call("agent.create", workspaceId=ws, provider="nope"),
        "badFlag": call("agent.create", workspaceId=ws, nameExplicitlySet="yes"),
        "unknownWs": call("agent.create", workspaceId="nope", provider="mock"),
        "getMissing": call("agent.get", agentId="agent-x"),
        "getOtherWs": call("agent.get", agentId=ids["a"], workspaceId="other"),
        "listBoth": call("agent.list", workspaceId=ws, includeRetired=True, retiredOnly=True),
    })
    print(json.dumps(out))


if __name__ == "__main__":
    main()
