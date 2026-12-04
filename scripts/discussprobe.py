#!/usr/bin/env python3
"""Workspace discussions: the default conversation, idempotent sends and their conflicts, an
agent addressed by mention (queued turn, activity completed, its ws.discussion.send reply),
reactions, a created conversation (rename, delete), recipients, controls and errors.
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
    res = lambda r: [r["error"]["code"], r["error"]["message"], (r["error"].get("data") or {}).get("detail") if isinstance(r["error"].get("data"), dict) else r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Talk")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Helper")["agent"]["id"]
    out = {}
    convs = call("discussion.conversations", workspaceId=ws)
    out["conversations"] = [[cv["id"], cv["kind"]] for cv in convs["conversations"]] + [convs["hasMore"]]
    first = call("discussion.send", workspaceId=ws, messageId="m1", body="Hello all")
    again = call("discussion.send", workspaceId=ws, messageId="m1", body="Hello all")
    out["send"] = [first["message"]["sequence"], first["message"]["body"], first["conversation"]["id"], again["message"]["id"] == first["message"]["id"],
                   sorted(first["message"])]
    out["conflict"] = call("discussion.send", workspaceId=ws, messageId="m1", body="Changed")
    body = "@Helper please review"
    addressed = call("discussion.send", workspaceId=ws, messageId="m2", body=body, recipientAgentIds=[agent],
                     agentMentions=[{"agentId": agent, "name": "Helper", "start": 0, "end": 7}])
    out["addressed"] = [addressed["message"]["recipientAgentIds"] == [agent], [a["state"] for a in addressed["message"]["agentActivity"]]]
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    time.sleep(1)
    page = call("discussion.list", workspaceId=ws, limit=10)
    msgs = page["messages"]
    out["after"] = [[m["sequence"], m["body"], m["author"].get("agentId") == agent] for m in msgs] + [page["hasMore"], page["conversation"]["id"]]
    m2 = next(m for m in msgs if m["id"] == addressed["message"]["id"])
    out["activity"] = [[a["state"], a["attempt"], a["agentId"] == agent] for a in m2["agentActivity"]]
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
    first_user = next((m for m in conv if m["role"] == "user"), None)
    out["agentTurn"] = [first_user["contentBlocks"][0]["text"].startswith("[EXPLICIT DISCUSSION MESSAGE]") if first_user else None,
                        tool[0][0]["text"].replace(ws, "WS").replace(agent, "HELPER") if tool else None]
    thumbs = "\U0001F44D"
    r1 = call("discussion.react", workspaceId=ws, messageId=first["message"]["id"], reaction=thumbs, active=True)
    r2 = call("discussion.react", workspaceId=ws, messageId=first["message"]["id"], reaction=thumbs, active=True)
    r3 = call("discussion.react", workspaceId=ws, messageId=first["message"]["id"], reaction=thumbs, active=False)
    out["react"] = [[(x["reaction"], x["count"], x["reacted"], len(x["reactors"])) for x in r1["reactions"]], r1["reactionVersion"], r2["reactionVersion"],
                    r3["reactions"], r3["reactionVersion"]]
    created = call("discussion.send", workspaceId=ws, messageId="m3", body="Side topic", createConversation=True)
    cid = created["conversation"]["id"]
    renamed = call("discussion.rename", workspaceId=ws, conversationId=cid, name="  Planning  ")
    listed = call("discussion.conversations", workspaceId=ws)
    deleted = call("discussion.delete", workspaceId=ws, conversationId=cid)
    out["named"] = [created["message"]["sequence"], created["conversation"]["kind"], renamed["conversation"].get("name"),
                    [cv.get("name") for cv in listed["conversations"]], [deleted["deleted"], deleted["conversationId"] == cid],
                    call("discussion.list", workspaceId=ws, conversationId=cid)]
    out["recipients"] = call("discussion.recipients", workspaceId=ws, query="")
    out["control"] = [call("discussion.retryAgent", workspaceId=ws, messageId=m2["id"], agentId=agent, attempt=1)["activity"]["state"],
                      call("discussion.stopAgent", workspaceId=ws, messageId=m2["id"], agentId=agent, attempt=1)["activity"]["state"],
                      call("discussion.stopAgent", workspaceId=ws, messageId=m2["id"], agentId=agent, attempt=5),
                      call("discussion.stopAgent", workspaceId=ws, messageId=m2["id"], agentId=agent, attempt=0)]
    out["errors"] = [
        call("discussion.list", workspaceId=ws, limit=0),
        call("discussion.list", workspaceId=ws, beforeSequence=2, afterSequence=1),
        call("discussion.send", workspaceId=ws, messageId="m9", body="   "),
        call("discussion.react", workspaceId=ws, messageId=first["message"]["id"], reaction="x", active=True),
        call("discussion.send", workspaceId=ws, messageId="m8", body="@Nobody hi", recipientAgentIds=[agent],
             agentMentions=[{"agentId": agent, "name": "Helper", "start": 0, "end": 7}]),
        call("discussion.send", workspaceId=ws, messageId="m7", body="x", recipientPrincipalIds=["p1"]),
        call("discussion.conversations", workspaceId="nope"),
        call("discussion.rename", workspaceId=ws, conversationId="default", name=" "),
    ]
    print(json.dumps(out).replace(ws, "WS").replace(agent, "HELPER"))


if __name__ == "__main__":
    main()
