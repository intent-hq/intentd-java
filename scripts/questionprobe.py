#!/usr/bin/env python3
"""Questions and proposals: ws.app.question.ask cards drained at turn end (trailingBlocks), the
pending-questions marker and its answer clear, agent.dismissQuestions with its one-time notice,
the pending-proposals list and agent.resolveProposal (dismiss, idempotent, reopen, apply).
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
    sub.call("events.subscribe", {"eventTypes": ["agent:idle", "agent:updated", "agent:stream:end"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Questions")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Asker")["agent"]["id"]
    seen = []

    def wait_idle(secs=40):
        deadline = time.time() + secs
        while time.time() < deadline:
            for e in sub.events(0.3):
                seen.append(e["event"])
                if e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent:
                    time.sleep(0.3)
                    for e2 in sub.events(0.2):
                        seen.append(e2["event"])
                    return True
        return False

    def send(content, **kw):
        r = call("agent.sendMessage", agentId=agent, workspaceId=ws, content=content, **kw)
        wait_idle()
        return r

    get = lambda: call("agent.get", agentId=agent, workspaceId=ws)["agent"].get("metadata") or {}
    conv = lambda: call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
    ids = {}

    def mask(v):
        s = json.dumps(v)
        for real, name in ids.items():
            s = s.replace(real, name)
        return json.loads(s)

    out = {}
    send("wsapi-question now")
    msgs = conv()
    asked = [m for m in msgs if m["role"] == "assistant"][-1]
    ids[asked["id"]] = "Q1"
    tool = [b.get("output") for b in asked["contentBlocks"] if "output" in b and b.get("type") != "text"]
    out["tool"] = tool[0][0]["text"] if tool else None
    cards = [b for b in asked["contentBlocks"] if b.get("type") == "resource"]
    out["cards"] = [[b["resource"]["mimeType"], b["resource"]["name"], b["resource"]["uri"][:20],
                     {k: v for k, v in json.loads(b["resource"]["text"]).items() if k != "attachmentId"}] for b in cards]
    ends = [e["data"] for e in seen if e["type"] == "agent:stream:end" and e["data"].get("agentId") == agent]
    out["trailing"] = [len(e.get("trailingBlocks", [])) for e in ends]
    out["marker"] = mask(get().get("pendingQuestionsMessageId"))
    # A plain message does not clear; a question_answers row naming the marked message does.
    send("quick plain reply")
    out["afterPlain"] = mask(get().get("pendingQuestionsMessageId"))
    send("quick answers", messageMetadata={"type": "question_answers", "answeredQuestionsMessageId": "nope"})
    out["afterForeign"] = mask(get().get("pendingQuestionsMessageId"))
    send("Q: Which auth?\nA: OAuth", messageMetadata={"type": "question_answers", "answeredQuestionsMessageId": asked["id"]})
    out["afterAnswer"] = get().get("pendingQuestionsMessageId")
    # Ask again, then dismiss.
    send("wsapi-question again")
    asked2 = [m for m in conv() if m["role"] == "assistant"][-1]
    ids[asked2["id"]] = "Q2"
    out["marker2"] = mask(get().get("pendingQuestionsMessageId"))
    out["dismissErrors"] = [call("agent.dismissQuestions", agentId=agent, workspaceId=ws),
                            call("agent.dismissQuestions", agentId=agent, workspaceId="ws-nope", messageId=asked2["id"])]
    out["dismiss"] = mask(call("agent.dismissQuestions", agentId=agent, workspaceId=ws, messageId=asked2["id"]))
    wait_idle()
    out["dismissAgain"] = mask(call("agent.dismissQuestions", agentId=agent, workspaceId=ws, messageId=asked2["id"]))
    time.sleep(1)
    a = get()
    out["afterDismiss"] = mask({k: a.get(k) for k in ("pendingQuestionsMessageId", "dismissedQuestionsMessageId")})
    out["dismissNotices"] = [[m["contentBlocks"][0]["text"], m.get("metadata", {}).get("type")] for m in conv()
                             if m["role"] == "user" and (m.get("metadata") or {}).get("type") == "questions_dismissed"]
    # Proposals: the tools-test turn lifts a settings-change proposal card.
    send("tools-test")
    prop_msg = [m for m in conv() if m["role"] == "assistant"][-1]
    ids[prop_msg["id"]] = "P1"
    out["pending"] = mask(get().get("pendingProposals"))
    pid = "Turn on dark mode"
    out["resolveErrors"] = [call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId=pid, outcome="maybe"),
                            call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId="nope", outcome="applied"),
                            call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId=" ", outcome="applied")]
    out["dismissed"] = call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId=pid, outcome="dismissed")
    wait_idle()
    out["again"] = call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId=pid, outcome="applied")
    a = get()
    out["afterResolve"] = {k: a.get(k) for k in ("pendingProposals", "proposalResolutions")}
    send("tools-test")
    a = get()
    out["reopened"] = {k: a.get(k) for k in ("pendingProposals", "proposalResolutions")}
    ids[[m for m in conv() if m["role"] == "assistant"][-1]["id"]] = "P2"
    out["reopened"] = mask(out["reopened"])
    out["applied"] = call("agent.resolveProposal", agentId=agent, workspaceId=ws, proposalId=pid, outcome="applied", detail="  Theme is dark now.  ")
    wait_idle()
    out["notices"] = [[m["contentBlocks"][0]["text"], m["metadata"].get("outcome")] for m in conv()
                      if m["role"] == "user" and (m.get("metadata") or {}).get("type") == "proposal_resolved"]
    out["updated"] = sorted({k for e in seen if e["type"] == "agent:updated" for k in e["data"]
                             if k in ("pendingQuestionsMessageId", "dismissedQuestionsMessageId", "pendingProposals", "proposalResolutions", "proposalCreatedWorkspaces")})
    print(json.dumps(out).replace(ws, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
