#!/usr/bin/env python3
"""ws.rpc (the Assistant's generic daemon RPC): the top-level-Assistant gate, info/backends/methods,
a read that runs now, refusals (forbidden, unsupported, unknown backend), argument errors, a
mutation and a batch held as rpc-call cards; then agent.resolveRpcProposal reject and approve
(the per-call report notice), the plain-resolve guard and agent.rpcMethods; also ws.app.workspaces.* (list filters, get, the
workspace-create and bulk-op cards, open). Args: sock, scratch."""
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
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))

    def wait_idle(agent, secs=60):
        deadline = time.time() + secs
        while time.time() < deadline:
            if any(e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
                return

    def run(ws, name):
        agent = call("agent.create", workspaceId=ws, provider="mock", name=name)["agent"]["id"]
        call("agent.sendMessage", agentId=agent, workspaceId=ws, content="wsapi-rpc now")
        wait_idle(agent, 90)
        conv = call("agent.getConversation", agentId=agent, workspaceId=ws)["messages"]
        tool = [b.get("output") for m in conv if m["role"] == "assistant" for b in m["contentBlocks"] if "output" in b and b.get("type") != "text"]
        return agent, tool[0][0]["text"] if tool else "", [t[0]["text"][:58] for t in tool[1:3]], tool[3][0]["text"] if len(tool) > 3 else ""

    ws = call("workspace.create", title="RpcNormal")["workspace"]["id"]
    _, normal, _, _ = run(ws, "Normal")
    chief, text, held, apps = run("__chief__", "Chief")
    md = call("agent.get", agentId=chief, workspaceId="__chief__")["agent"].get("metadata") or {}
    pending = [p["proposalId"] for p in md.get("pendingProposals", [])]
    out = {"normal": normal, "tool": text, "workspaces": apps, "held": held, "pending": [p.startswith("rpc-") for p in pending]}
    if len(pending) < 2:
        print(json.dumps(out))
        return
    single, batch = pending[0], pending[1]
    out["plainApply"] = call("agent.resolveProposal", agentId=chief, workspaceId="__chief__", proposalId=single, outcome="applied")
    out["badDecision"] = call("agent.resolveRpcProposal", agentId=chief, workspaceId="__chief__", proposalId=single, decision="maybe")
    out["unknown"] = call("agent.resolveRpcProposal", agentId=chief, workspaceId="__chief__", proposalId="rpc-nope", decision="approve")
    rej = call("agent.resolveRpcProposal", agentId=chief, workspaceId="__chief__", proposalId=batch, decision="reject")
    out["reject"] = [rej.get("outcome"), rej.get("items")]
    wait_idle(chief)
    app = call("agent.resolveRpcProposal", agentId=chief, workspaceId="__chief__", proposalId=single, decision="approve")
    items = app.get("items") or []
    out["approve"] = [app.get("outcome"), [[i["index"], i["method"], i["status"], sorted(i.get("result", {}))] for i in items]]
    wait_idle(chief)
    out["again"] = call("agent.resolveRpcProposal", agentId=chief, workspaceId="__chief__", proposalId=single, decision="approve")
    titles = [w["title"] for w in call("workspace.list")["workspaces"]]
    out["created"] = ["From RPC" in titles, "Batch RPC" in titles]
    conv = call("agent.getConversation", agentId=chief, workspaceId="__chief__")["messages"]
    out["notices"] = [[m["metadata"].get("outcome"), m["contentBlocks"][0]["text"][:120]] for m in conv
                      if m["role"] == "user" and (m.get("metadata") or {}).get("type") == "proposal_resolved"]
    rm = call("agent.rpcMethods")
    out["rpcMethods"] = [rm["count"] == len(rm["methods"]), rm["count"] > 100]
    print(json.dumps(out).replace(ws, "WS").replace(chief, "CHIEF").replace(single, "RPC1").replace(batch, "RPC2"))


if __name__ == "__main__":
    main()
