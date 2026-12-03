#!/usr/bin/env python3
"""Message queueing with intentd's mock ACP agent. Args: sock, scratch dir. Prints one JSON line.

A parked turn (the mock's parkIfPromptContains rule) keeps the agent busy; sends queue and
merge; agent.stop ends the turn and the queue drains into a new turn. Expects the daemon's
environment from scripts/e2e.sh (MOCK_AGENT_*, INTENTD_DEQUEUE_WAIT_MIN_MS=300).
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
    ws = call("workspace.create", title="Queue")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Queuey")["agent"]["id"]
    ids = {"agent": agent}

    def hide(v):
        text = json.dumps(v).replace(ws, "<ws>")
        for k, i in sorted(ids.items(), key=lambda kv: -len(kv[1])):
            text = text.replace(i, "<" + k + ">")
        text = re.sub(r'"(queuedAt|createdAt|updatedAt|lastActivity|turnStartedAt|turnEndedAt)": "[^"]+"', r'"\1": "<t>"', text)
        text = re.sub(r'"(timestamp|waitedMs)": \d+', r'"\1": "<n>"', text)
        text = re.sub(r'queued at \d{4}-[0-9T:.\-]+Z and waited \d+s', 'queued at <t> and waited <w>', text)
        text = re.sub(r'user-msg-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<turn>', text)
        text = re.sub(r'[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}', '<uuid>', text)
        return json.loads(text)

    def until(pred, limit=20):
        got = []
        deadline = time.time() + limit
        while time.time() < deadline:
            batch = [e["event"] for e in sub.events(0.3)]
            got += batch
            if any(pred(e) for e in batch):
                got += [e["event"] for e in sub.events(0.4)]
                break
        return got

    out = {}
    sub.events(0.3)
    parked = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please park-test now")
    ids["parked"] = parked["messageId"]
    until(lambda e: e["type"] == "agent:stream:status")
    second = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="second message", messageId="m-second")
    third = call("agent.sendMessage", agentId=agent, workspaceId=ws, content="third message", messageId="m-third")
    queued = call("agent.queueMessage", agentId=agent, content="fourth via queueMessage", messageId="m-fourth")
    events = until(lambda e: False, 1)
    out["send"] = hide({"second": second, "third": third, "queueMessage": queued})
    out["queueEvents"] = hide([[e["type"], e["actor"]["type"], e["data"]] for e in events if e["type"].startswith("agent:queue")])
    out["getQueue"] = hide(call("agent.getQueue", agentId=agent))
    out["getQueueWs"] = hide(call("agent.getQueue", agentId=agent, workspaceId=ws, limit=1))
    out["queueErrors"] = hide({
        "otherWs": call("agent.getQueue", agentId=agent, workspaceId="nope"),
        "unknown": call("agent.getQueue", agentId="agent-nope"),
        "badLimit": call("agent.getQueue", agentId=agent, limit="x"),
        "badToken": call("agent.getQueue", agentId=agent, nextToken="nope"),
        "queueUnknown": call("agent.queueMessage", agentId="agent-nope", content="x"),
        "queueBadId": call("agent.queueMessage", agentId=agent, content="x", messageId=""),
        "queueBadMeta": call("agent.queueMessage", agentId=agent, content="x", messageMetadata=5),
        "removeUnknown": call("agent.removeQueuedMessage", agentId=agent, messageId="nope"),
        "removeMissing": call("agent.removeQueuedMessage", agentId=agent),
    })
    time.sleep(0.5)
    call("agent.stop", agentId=agent)
    drained = until(lambda e: e["type"] == "agent:idle" and e["data"].get("reason") == "stream_complete", 30)
    for e in drained:
        if e["type"] == "agent:message" and e["data"]["role"] == "user":
            ids["drainedRow"] = e["data"]["messageId"]
        if e["type"] == "agent:stream:end" and e["data"].get("stopReason") == "interrupted" and "messageId" in e["data"]:
            ids["marker"] = e["data"]["messageId"]
        if e["type"] == "agent:stream:end" and "stopReason" not in e["data"] and "messageId" in e["data"]:
            ids["reply"] = e["data"]["messageId"]
    out["drain"] = hide([[e["type"], e["actor"]["type"], e["data"]] for e in drained])
    out["afterQueue"] = hide(call("agent.getQueue", agentId=agent))
    out["agent"] = hide({k: v for k, v in call("agent.get", agentId=agent)["agent"].items()
                         if k in ("status", "messageCount", "lastUserMessage", "lastAgentResponse", "lastMessageRole")})
    # queueMessage on an idle agent is delivered at once.
    idle_q = call("agent.queueMessage", agentId=agent, content="idle queue")
    delivered = until(lambda e: e["type"] == "agent:idle", 20)
    out["idleQueue"] = hide({"reply": idle_q, "types": [e["type"] for e in delivered]})
    # editQueuedMessage holds and releases a draft; sendQueuedMessageNow preempts a parked turn.
    a2 = call("agent.create", workspaceId=ws, provider="mock", name="Editor")["agent"]["id"]
    ids["a2"] = a2
    sub.events(0.3)
    call("agent.sendMessage", agentId=a2, workspaceId=ws, content="please park-test again")
    until(lambda e: e["type"] == "agent:stream:status" and e["data"]["agentId"] == a2)
    call("agent.sendMessage", agentId=a2, workspaceId=ws, content="edit me", messageId="m-edit")
    held = call("agent.editQueuedMessage", agentId=a2, messageId="m-edit", content="edit me", editing=True)
    held_queue = call("agent.getQueue", agentId=a2)
    released = call("agent.editQueuedMessage", agentId=a2, messageId="m-edit", content="edited text", editing=False)
    sub.events(0.4)
    out["edit"] = hide({
        "held": held, "heldQueue": held_queue, "released": released,
        "unknown": call("agent.editQueuedMessage", agentId=a2, messageId="nope", content="x"),
        "missing": call("agent.editQueuedMessage", agentId=a2, messageId="m-edit"),
    })
    out["sendNowErrors"] = hide({
        "unknownEntry": call("agent.sendQueuedMessageNow", agentId=a2, workspaceId=ws, messageId="nope"),
        "badMode": call("agent.sendQueuedMessageNow", agentId=a2, workspaceId=ws, messageId="m-edit", mode="x"),
        "noWs": call("agent.sendQueuedMessageNow", agentId=a2, messageId="m-edit"),
        "unknownAgent": call("agent.sendQueuedMessageNow", agentId="agent-nope", workspaceId=ws, messageId="m-edit"),
    })
    now = call("agent.sendQueuedMessageNow", agentId=a2, workspaceId=ws, messageId="m-edit")
    sent = until(lambda e: e["type"] == "agent:idle" and e["data"]["agentId"] == a2, 30)
    for e in sent:
        if e["type"] == "agent:stream:end" and e["data"].get("stopReason") == "interrupted" and "messageId" in e["data"]:
            ids["preempted"] = e["data"]["messageId"]
        if e["type"] == "agent:stream:end" and "stopReason" not in e["data"] and "messageId" in e["data"]:
            ids["nowReply"] = e["data"]["messageId"]
    out["sendNow"] = hide({"reply": now, "events": [[e["type"], e["data"]] for e in sent if e["data"].get("agentId") == a2]})
    print(json.dumps(out))


if __name__ == "__main__":
    main()
