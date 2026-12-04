#!/usr/bin/env python3
"""chat.subscribe (§7.1): parameter checks; the seq-0 snapshot (the newest getConversation
page, activity flags); a turn's deltas (the user row added with streamingComplete, assistant
text chunks added then updated, the terminal reconcile with messageSeq); the incremental
encoding echo and textDelta fragments; sinceMessageId resume (found / not found); progressive
history (newest row, history frames, terminal completion); chat.unsubscribe. Args: sock."""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def keep(conn, sink, method, params):
    rid = conn.send(method, params)
    while True:
        f = conn.recv(5)
        if f is None:
            raise SystemExit(f"no reply to {method}")
        if f.get("method") == "subscription.push":
            sink.append(f["params"])
        elif f.get("id") == rid:
            return f


def drain(conn, sink, timeout, stop=None):
    end = time.time() + timeout
    while time.time() < end:
        f = conn.recv(0.2)
        if f is not None and f.get("method") == "subscription.push":
            sink.append(f["params"])
            if stop and stop(f["params"]):
                end = min(end, time.time() + 0.5)


def terminal(p):
    d = p.get("delta") or {}
    return any(e.get("role") == "assistant" and e.get("streamingComplete") for e in d.get("updated", []) + d.get("added", []))


def shape(p):
    if p["kind"] != "delta":
        snap = p.get("snapshot") or p.get("history") or {}
        msgs = snap.get("messages")
        return [p["kind"], p["seq"], [[m["role"], m.get("isStreaming")] for m in msgs] if msgs is not None else None,
                {k: snap.get(k) for k in ("resumed", "deltaEncoding", "historyDelivery", "initialHistory", "complete",
                                         "received", "target", "isResponding", "turnInFlight") if k in snap}]
    d = p["delta"]
    def ent(e):
        b = e["block"]
        return [e["role"], b.get("type"), b.get("text", b.get("textDelta")), "textDelta" in b,
                bool(e.get("streamingComplete")), "messageSeq" in e]
    return ["delta", p["seq"], {k: [ent(e) for e in v] if k != "removedIds" else v for k, v in d.items()}]


def main():
    path = sys.argv[1]
    plain = Conn(path)
    call = lambda m, **p: res(plain.call(m, p))
    ws = call("workspace.create", title="Chat channel")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Chatty")["agent"]["id"]
    out = {}
    c, cp = Conn(path), []
    cs = lambda **p: res(keep(c, cp, "chat.subscribe", p))
    out["errors"] = [cs(), cs(agentId=agent, limit=0), cs(agentId=agent, limit=201), cs(agentId=agent, limit="5"),
                     cs(agentId=agent, sinceMessageId=5), cs(agentId=agent, historyDelivery="all"),
                     cs(agentId=agent, deltaEncoding="diff"), cs(agentId=agent, projection="full"),
                     res(keep(c, cp, "chat.unsubscribe", {}))]
    ack = cs(agentId=agent)
    out["ack"] = sorted(ack) if isinstance(ack, dict) else ack
    drain(c, cp, 0.5)
    i, ip = Conn(path), []
    keep(i, ip, "chat.subscribe", {"agentId": agent, "deltaEncoding": "incremental"})
    drain(i, ip, 0.5)
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello chat")
    drain(c, cp, 30, terminal)
    drain(i, ip, 2, terminal)
    out["full"] = [shape(p) for p in cp]
    out["incremental"] = [shape(p) for p in ip]
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)
    last = conv["messages"][-1]["id"]
    r, rp = Conn(path), []
    keep(r, rp, "chat.subscribe", {"agentId": agent, "sinceMessageId": last})
    keep(r, rp, "chat.subscribe", {"agentId": agent, "sinceMessageId": "no-such-message"})
    drain(r, rp, 0.5)
    out["resume"] = [shape(p) for p in rp]
    g, gp = Conn(path), []
    keep(g, gp, "chat.subscribe", {"agentId": agent, "historyDelivery": "progressive", "limit": 2})
    drain(g, gp, 0.8)
    out["progressive"] = [shape(p) for p in gp]
    out["unsubscribe"] = [res(keep(c, cp, "chat.unsubscribe", {"subscriptionId": ack.get("subscriptionId")})),
                          res(keep(c, cp, "chat.unsubscribe", {"subscriptionId": ack.get("subscriptionId")}))]
    text = json.dumps(out).replace(agent, "AGENT").replace(ws, "WS")
    print(re.sub(r'"nextToken": "[^"]*"', '"nextToken": "TOKEN"', text))


if __name__ == "__main__":
    main()
