#!/usr/bin/env python3
"""agent.retry (lift a failed agent's park, redrive its queue: a failed turn's message is requeued at the front) and
agent.editAndRegenerate (cut the transcript at a user message and send the edited one). Args: sock, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:failed", "agent:updated"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Retry")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Flaky")["agent"]["id"]
    seen = []

    def wait(kind, secs=30):
        deadline = time.time() + secs
        while time.time() < deadline:
            for e in sub.events(0.3):
                seen.append(e["event"])
                if e["event"]["type"] == kind and e["event"]["data"].get("agentId") == agent:
                    return True
        return False

    status = lambda: call("agent.get", agentId=agent, workspaceId=ws)["agent"]["status"]
    out = {"notFailed": call("agent.retry", agentId=agent, workspaceId=ws)}
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="please fail-turn now")
    wait("agent:failed")
    out["afterFail"] = status()
    time.sleep(0.5)
    q = call("agent.getQueue", agentId=agent, workspaceId=ws)["queue"]
    # The failed message is requeued at the front for agent.retry.
    out["parked"] = {"status": status(), "queued": len(q), "front": [q[0].get("content"), q[0].get("requeuedAfterFailure")]}
    r = call("agent.retry", agentId=agent, workspaceId=ws)
    out["retry"] = {"ok": r.get("ok"), "redriven": r.get("redriven"), "turnId": bool(r.get("turnId"))}
    wait("agent:failed")
    time.sleep(0.5)
    q = call("agent.getQueue", agentId=agent, workspaceId=ws)["queue"]
    out["retryFailedAgain"] = {"status": status(), "queued": len(q), "front": q[0].get("content")}
    # Dropping the failing entry; a message queued while failed waits for the next retry.
    call("agent.removeQueuedMessage", agentId=agent, workspaceId=ws, messageId=q[0]["id"])
    call("agent.queueMessage", agentId=agent, workspaceId=ws, content="quick hello while failed")
    time.sleep(1)
    out["waiting"] = {"status": status(), "queued": len(call("agent.getQueue", agentId=agent, workspaceId=ws)["queue"])}
    call("agent.retry", agentId=agent, workspaceId=ws)
    wait("agent:idle")
    out["afterRetry"] = status()
    out["retryMissing"] = call("agent.retry", agentId="agent-nope", workspaceId=ws)
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    users = [m for m in conv if m["role"] == "user"]
    first_user = users[0]["id"]
    out["before"] = [m["role"] for m in conv]
    out["editBad"] = call("agent.editAndRegenerate", agentId=agent, workspaceId=ws, messageId="nope", content="x")
    assistant = next(m["id"] for m in conv if m["role"] == "assistant")
    out["editAssistant"] = call("agent.editAndRegenerate", agentId=agent, workspaceId=ws, messageId=assistant, content="x")[1].replace(assistant, "A")
    e = call("agent.editAndRegenerate", agentId=agent, workspaceId=ws, messageId=first_user, content="quick edited hello")
    out["edit"] = {"truncatedCount": e.get("truncatedCount"), "queued": e.get("queued"), "keys": sorted(e)}
    wait("agent:idle")
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    out["after"] = [[m["role"], (m["contentBlocks"][0].get("text", "") if m["contentBlocks"] else "")[:40]] for m in conv]
    out["updated"] = [e["data"].get("truncatedCount") for e in seen if e["type"] == "agent:updated" and "truncatedCount" in e["data"]]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="slow-target busy")
    time.sleep(0.5)
    call("agent.queueMessage", agentId=agent, workspaceId=ws, content="queued one")
    call("agent.queueMessage", agentId=agent, workspaceId=ws, content="queued two")
    q = call("agent.getQueue", agentId=agent, workspaceId=ws)["queue"]
    ids = [e["id"] for e in q]
    out["batchMissing"] = call("agent.sendQueuedMessagesNow", agentId=agent, workspaceId=ws, messageIds=[ids[0], "nope"])
    out["batchNoIds"] = call("agent.sendQueuedMessagesNow", agentId=agent, workspaceId=ws)
    out["queueKept"] = len(call("agent.getQueue", agentId=agent, workspaceId=ws)["queue"])
    b = call("agent.sendQueuedMessagesNow", agentId=agent, workspaceId=ws, messageIds=ids)
    out["batch"] = {"queued": b.get("queued"), "n": len(b.get("messageIds", [])), "turnId": bool(b.get("turnId"))}
    wait("agent:idle")
    time.sleep(1)
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    out["afterBatch"] = [m["contentBlocks"][0].get("text", "")[:20] for m in conv if m["role"] == "user"]
    print(json.dumps(out).replace(agent, "AGENT").replace(first_user, "U1"))


if __name__ == "__main__":
    main()
