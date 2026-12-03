#!/usr/bin/env python3
"""Wire agent.delegate / reportToParent / sendToTask / wakeOrCreate, crossWorkspace.* and
primitive.addAgentAction (the FE front door, no agent caller). Args: sock, scratch dir."""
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
    mk = lambda title, **p: call("workspace.create", title=title, plainFolder=True,
                                  repositoryPath=tempfile.mkdtemp(dir=sys.argv[2]), **p)["workspace"]["id"]
    ws = mk("Wire")
    child_ws = mk("Child", parentWorkspaceId=ws)
    out = {}
    out["reportNoCaller"] = call("agent.reportToParent", workspaceId=ws, report="done")
    out["reportMissing"] = call("agent.reportToParent", workspaceId=ws)
    task_id = call("note.create", workspaceId=ws, title="Do it")["note"]["id"]
    call("task.markAsTask", workspaceId=ws, noteId=task_id, status="not_started")
    out["sendNoAgent"] = call("agent.sendToTask", workspaceId=ws, taskNoteId=task_id, message="hi")
    d = call("agent.delegate", workspaceId=ws, taskNoteId=task_id, provider="mock")
    out["delegateKeys"] = sorted(d.keys()) if isinstance(d, dict) else d
    agent = d.get("agentId") if isinstance(d, dict) else None
    deadline = time.time() + 30
    while time.time() < deadline and not any(e["event"]["data"]["agentId"] == agent for e in sub.events(0.5)):
        pass
    out["delegateMisplaced"] = call("agent.delegate", workspaceId=ws, taskText="x", provider="mock", nodeId="n1")
    sent = call("agent.sendToTask", workspaceId=ws, taskNoteId=task_id, message="quick hello again",
                messageMetadata={"fromAgentId": "spoofed", "kind": "x"})
    out["sendToTask"] = {"ok": sent.get("ok"), "agent": sent.get("agentId") == agent, "result": sorted(sent.get("result", {}).keys())} if isinstance(sent, dict) else sent
    time.sleep(2)
    w = call("agent.wakeOrCreate", workspaceId=ws, taskNoteId=task_id, contextMessage="continue please")
    out["wake"] = {k: (v == agent if k == "agentId" else v) for k, v in w.items() if k in ("agentId", "action", "created", "woken")} if isinstance(w, dict) else w
    out["wakeNoContext"] = call("agent.wakeOrCreate", workspaceId=ws, taskNoteId=task_id)
    nid = call("note.create", workspaceId=ws, title="Plan")["note"]["id"]
    c.call("note.update", {"workspaceId": ws, "noteId": nid, "content": "a\nb\nc"})
    out["siblings"] = call("crossWorkspace.listSiblings", workspaceId=child_ws)
    out["siblingsBad"] = call("crossWorkspace.listSiblings", workspaceId=child_ws, includeRetired="yes")
    out["notes"] = [n["title"] for n in call("crossWorkspace.listNotes", workspaceId=child_ws, targetWorkspaceId=ws)]
    rn = call("crossWorkspace.readNote", workspaceId=child_ws, targetWorkspaceId=ws, noteId=nid, startLine=2, maxLines=1)
    out["readNote"] = {k: rn[k] for k in ("content", "numberedContent", "startLine", "endLine", "truncated", "nextStartLine", "lineCount")}
    out["readNoteBad"] = call("crossWorkspace.readNote", workspaceId=child_ws, targetWorkspaceId=ws, noteId=nid, startLine=0)
    out["readNoteMissing"] = call("crossWorkspace.readNote", workspaceId=child_ws, targetWorkspaceId=ws, noteId="nope")
    aa = call("primitive.addAgentAction", workspaceId=ws, noteId=nid, agentId="agent-x", goal="Ship", description="Ship it")
    out["agentAction"] = {"ok": aa.get("ok"), "block": "```ws-block:agent_action" in aa.get("content", ""), "inputs": '"inputs": []' in aa.get("content", "")}
    link = call("task.linkAgent", workspaceId=ws, noteId=nid, taskText="Write docs", agentId="agent-y")
    out["link"] = {k: v for k, v in link["link"].items() if k != "createdAt"}
    out["linkNoAgent"] = call("task.linkAgent", workspaceId=ws, noteId=nid, taskText="x", agentId=" ")
    out["linkNoWs"] = call("task.linkAgent", workspaceId="nope", noteId=nid, taskText="x", agentId="a")
    links = call("task.listAgentLinks", workspaceId=ws)
    out["links"] = {"n": len(links["links"]), "byNote": {n: sorted(v) for n, v in links["linksByNoteId"].items()}}
    out["unlink"] = [call("task.unlinkAgent", workspaceId=ws, noteId=nid, taskKey="Write docs"),
                     call("task.unlinkAgent", workspaceId=ws, noteId=nid, taskKey="Write docs")]
    out["removeFromAll"] = call("task.removeAgentFromAllTasks", workspaceId=ws, agentId=agent or "none")
    s = json.dumps(out)
    for k, v in {ws: "WS", child_ws: "CHILD", (agent or "none"): "AGENT", (task_id or "none"): "TASK", nid: "NOTE"}.items():
        s = s.replace(k, v)
    print(s)


if __name__ == "__main__":
    main()
