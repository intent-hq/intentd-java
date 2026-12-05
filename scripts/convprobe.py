#!/usr/bin/env python3
"""agent.getConversation with intentd's mock ACP agent. Args: sock, scratch dir. Prints one JSON line.

The mock's tools-test rule streams text and tool calls (a 5 KB input and a 6 KB output that move
to agent_message_payload, a stale anonymous update, a collapsed proposal echo); park-test keeps a
turn in flight for includeInProgress. Expects the daemon's environment from scripts/e2e.sh.
"""
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    c = Conn(sock)
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["agent:*"]})
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: err(c.call(m, p))
    ws = call("workspace.create", title="Conv")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Talky")["agent"]["id"]
    ids = {"agent": agent}

    def hide(v):
        text = json.dumps(v).replace(ws, "<ws>")
        for k, i in sorted(ids.items(), key=lambda kv: -len(kv[1])):
            text = text.replace(i, "<" + k + ">")
        text = re.sub(r'"(timestamp|lastStreamActivityAt|createdAt|updatedAt|turnStartedAt|turnEndedAt)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'user-msg-[0-9a-f-]{36}', '<turn>', text)
        text = re.sub(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}', '<uuid>', text)
        text = re.sub(r'"(nextToken|prevToken)": "[^"]+"', r'"\1": "<tok>"', text)
        return json.loads(text)

    def until(pred, limit=20):
        got = []
        deadline = time.time() + limit
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.3)]
            got += batch
            if any(pred(e) for e in batch):
                break
        return got

    def summary(v):
        """Each block's identity and the keys/sizes that the projection changes."""
        if not isinstance(v, dict) or "messages" not in v:
            return v
        rows = []
        for m in v["messages"]:
            blocks = []
            for b in m["contentBlocks"]:
                d = {k: b[k] for k in b if k not in ("input", "output", "text", "resource")}
                for k in ("input", "output", "text"):
                    if k in b:
                        d[k + "Len"] = len(json.dumps(b[k]))
                if "resource" in b:
                    d["resource"] = {k: b["resource"][k] for k in ("uri", "name", "mimeType")}
                blocks.append(d)
            rows.append({k: m[k] for k in m if k != "contentBlocks"} | {"blocks": blocks})
        return {k: v[k] for k in v if k != "messages"} | {"messages": rows}

    out = {}
    sub.events(0.3)
    sent = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please tools-test now")
    ids["user"] = sent["messageId"]
    events = until(lambda e: e["type"] == "agent:idle", 30)
    for e in events:
        if e["type"] == "agent:message" and e["data"]["role"] == "assistant":
            ids["reply"] = e["data"]["messageId"]
    sized = lambda d: {k: (len(json.dumps(v)) if k in ("input", "output") else v) for k, v in d.items()}
    out["toolEvents"] = hide([sized(e["data"]) for e in events if e["type"] == "agent:tool:call"])
    full = call("agent.getConversation", agentId=agent)
    out["page"] = hide(summary(full))
    reply = next(m for m in full["messages"] if m["role"] == "assistant")
    out["previews"] = hide({
        "inputKeys": list(reply["contentBlocks"][1]["input"].keys()),
        "blobLen": len(reply["contentBlocks"][1]["input"]["blob"]),
        "stdoutLen": len(reply["contentBlocks"][3]["output"]["stdout"]),
    })
    first = call("agent.getConversation", agentId=agent, limit=1)
    older = call("agent.getConversation", agentId=agent, limit=1, nextToken=first["nextToken"])
    out["paging"] = hide({"first": summary(first), "older": summary(older)})
    around = call("agent.getConversation", agentId=agent, aroundMessageId=ids["user"], limit=1)
    fwd = call("agent.getConversation", agentId=agent, limit=1, nextToken=around["prevToken"])
    out["seek"] = hide({
        "around": summary(around), "forward": summary(fwd),
        "index": summary(call("agent.getConversation", agentId=agent, aroundIndex=99)),
    })
    out["errors"] = hide({
        "unknownAgent": call("agent.getConversation", agentId="agent-nope"),
        "otherWs": call("agent.getConversation", agentId=agent, workspaceId="nope"),
        "both": call("agent.getConversation", agentId=agent, aroundMessageId="x", aroundIndex=0),
        "badIndex": call("agent.getConversation", agentId=agent, aroundIndex=-1),
        "badProjection": call("agent.getConversation", agentId=agent, projection="full"),
        "badInProgress": call("agent.getConversation", agentId=agent, includeInProgress="yes"),
        "unknownMessage": call("agent.getConversation", agentId=agent, aroundMessageId="nope"),
        "missing": call("agent.getConversation"),
    })
    blk = lambda **p: call("agent.getMessageBlock", agentId=agent, messageId=ids["reply"], **p)
    def bsum(r):
        if not isinstance(r, dict) or "block" not in r:
            return r
        b = r["block"]
        return {k: r[k] for k in r if k != "block"} | {"block": {k: (len(json.dumps(v)) if k in ("input", "output", "text") else v) for k, v in b.items()}}
    p1 = blk(blockId=ids["reply"] + ":3", maxBytes=4096)
    out["messageBlock"] = hide({
        "input": bsum(blk(blockId=ids["reply"] + ":1")),
        "outputPage1": bsum(p1),
        "outputPage2": bsum(blk(blockId=ids["reply"] + ":3", maxBytes=4096, offset=p1["nextOffset"])),
        "text": bsum(blk(blockId=ids["reply"] + ":0")),
        "proposal": bsum(blk(blockId=ids["reply"] + ":6")),
        "errors": {
            "unknownBlock": blk(blockId="nope"),
            "unknownMessage": call("agent.getMessageBlock", agentId=agent, messageId="nope", blockId="x"),
            "otherWs": blk(blockId=ids["reply"] + ":0", workspaceId="nope"),
            "badOffset": blk(blockId=ids["reply"] + ":0", offset=-1),
            "badMax": blk(blockId=ids["reply"] + ":0", maxBytes=0),
            "pastEnd": blk(blockId=ids["reply"] + ":0", offset=99999),
            "offsetOnResource": blk(blockId=ids["reply"] + ":6", offset=1),
            "missing": call("agent.getMessageBlock", agentId=agent, messageId=ids["reply"]),
        },
    })
    sess = call("agent.getSession", agentId=agent)["session"]
    pb = sess.get("promptBreakdown") or {}
    if pb.get("available"):
        # The recorded breakdown is summarized: its sections add up to the stored prompt and the totals agree.
        sp = sum(x["chars"] for x in pb["sections"] if x["location"] == "systemPrompt")
        sess["promptBreakdown"] = {"available": True, "systemPromptMatches": sp == pb["systemPromptChars"] == len(sess.get("systemPrompt") or ""),
                                   "totalsAgree": pb["totalChars"] == pb["systemPromptChars"] + pb["toolDescriptionChars"],
                                   "doctrineFirst": pb["sections"][0]["id"] == "doctrine"}
    out["session"] = hide({k: v for k, v in sess.items() if k not in ("messages", "systemPrompt")}
                          | {"hasSystemPrompt": "<system>" not in (sess.get("systemPrompt") or "<system>"), "messages": summary({"messages": sess["messages"]})["messages"]})
    out["sessionErrors"] = hide({"unknown": call("agent.getSession", agentId="agent-nope"), "otherWsIgnored": "session" in call("agent.getSession", agentId=agent, workspaceId="nope")})
    lum = lambda **p: call("agent.listUserMessages", agentId=agent, **p)
    page1 = lum(limit=1)
    out["userMessages"] = hide({
        "all": lum(),
        "short": lum(previewChars=6),
        "page1": page1,
        "page2": lum(limit=1, nextToken=page1["nextToken"]) if isinstance(page1, dict) and page1.get("nextToken") else None,
        "errors": {
            "badToken": lum(nextToken="x"),
            "negToken": lum(nextToken="um1:-3"),
            "tokenType": lum(nextToken=5),
            "unknown": call("agent.listUserMessages", agentId="agent-nope"),
            "otherWs": lum(workspaceId="nope"),
        },
    })
    stats1 = call("agent.getSessionStats", sessionId=agent)
    stats2 = call("agent.getSessionStats", sessionId=agent, workspaceId=ws)
    out["sessionStats"] = hide({
        "stats": stats1, "again": stats2,
        "events": [[e["event"]["type"], e["event"]["data"]] for e in sub.events(0.4) if e["event"]["type"] == "agent:session-stats-changed"],
        "errors": {
            "missing": call("agent.getSessionStats"),
            "unknown": call("agent.getSessionStats", sessionId="agent-nope"),
            "otherWs": call("agent.getSessionStats", sessionId=agent, workspaceId="nope"),
        },
    })
    out["listActiveIdle"] = hide(call("agent.listActive"))
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please park-test now")
    until(lambda e: e["type"] == "agent:stream:status")
    time.sleep(0.5)
    active = call("agent.listActive")
    out["listActiveBusy"] = hide({"streams": [{k: ("<ms>" if k == "startTime" and isinstance(v, int) and v > 0 else v) for k, v in st.items()} for st in active["streams"]]})
    live = call("agent.getConversation", agentId=agent, includeInProgress=True)
    for m in live["messages"]:
        if m.get("inProgress"):
            ids["live"] = m["id"]
    out["inProgress"] = hide({
        "live": summary(live),
        "plain": {k: v for k, v in call("agent.getConversation", agentId=agent).items() if k != "messages"},
    })
    call("agent.stop", agentId=agent)
    until(lambda e: e["type"] == "agent:idle", 20)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
