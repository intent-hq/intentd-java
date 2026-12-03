#!/usr/bin/env python3
"""Agent secret requests (ws.secret, PROTOCOL §5.56): request errors and reuse, the card at turn
end, secret.list / provide / dismiss over the wire with their notices and recorded outcomes,
host.exec secretEnv (env injection, output redaction, mapping, errors) and forget.
Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"], (r["error"].get("data") or {}).get("code")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))

    def wait_idle(agent, secs=60):
        deadline = time.time() + secs
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                return

    ws = call("workspace.create", title="Secrets")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Keeper")["agent"]["id"]

    def turn(content):
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content)
        wait_idle(agent, 90)
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
        last = [m for m in conv if m["role"] == "assistant"][-1]
        tool = [b.get("output") for b in last["contentBlocks"] if "output" in b and b.get("type") != "text"]
        return last, tool[0][0]["text"] if tool else ""

    last, ask = turn("wsapi-secretask now")
    cards = [json.loads(b["resource"]["text"]) for b in last["contentBlocks"]
             if b.get("type") == "resource" and b["resource"].get("mimeType") == "application/vnd.intent.secret-request+json"]
    out = {"ask": ask, "cards": [[k["name"], k["reason"], k["agentId"] == agent, k["requestId"].startswith("sec-")] for k in cards]}
    listed = call("secret.list", workspaceId=ws, agentId=agent)
    out["list"] = [[p["name"] for p in listed["pendingRequests"]], listed["secrets"], listed["answeredRequests"]]
    token = next(k["requestId"] for k in cards if k["name"] == "PROBE_TOKEN")
    other = next(k["requestId"] for k in cards if k["name"] == "OTHER_KEY")
    out["provideErrors"] = [call("secret.provide", workspaceId=ws, requestId="sec-nope", value="x"),
                            call("secret.provide", workspaceId=ws, requestId=token, value=""),
                            call("secret.provide", workspaceId=ws, requestId=token),
                            call("secret.provide", workspaceId="ws-nope", requestId=token, value="x")]
    out["provide"] = call("secret.provide", workspaceId=ws, requestId=token, value="s3cr3t-VALUE")
    wait_idle(agent)
    out["again"] = call("secret.provide", workspaceId=ws, requestId=token, value="other")
    out["dismiss"] = call("secret.dismiss", workspaceId=ws, requestId=other)
    wait_idle(agent)
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    out["notices"] = [[m["contentBlocks"][0]["text"], m["metadata"]["type"], m["metadata"]["name"]] for m in conv
                      if m["role"] == "user" and (m.get("metadata") or {}).get("type", "").startswith("secret_")]
    md = call("agent.get", agentId=agent, workspaceId=ws)["agent"].get("metadata") or {}
    out["resolutions"] = sorted((md.get("secretRequestResolutions") or {}).values())
    listed = call("secret.list", workspaceId=ws, agentId=agent)
    out["listAfter"] = [listed["secrets"], [a["name"] + ":" + a["outcome"] for a in listed["answeredRequests"]]]
    _, use = turn("wsapi-secretuse now")
    out["use"] = use
    out["leak"] = "s3cr3t-VALUE" in json.dumps(call("agent.getConversation", agentId=agent, workspaceId=ws))
    out["forgetWire"] = [call("secret.forget", workspaceId=ws, agentId=agent, name="OTHER_KEY"), call("secret.forget", workspaceId=ws, agentId=agent, name="bad name")]
    print(json.dumps(out).replace(ws, "WS").replace(agent, "AGENT").replace(token, "REQ1").replace(other, "REQ2"))


if __name__ == "__main__":
    main()
