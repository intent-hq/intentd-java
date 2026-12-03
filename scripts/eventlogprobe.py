#!/usr/bin/env python3
"""event.query / event.workspaceSummary / event.agentActivity over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    ws = c.call("workspace.create", {"title": "Event log"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    for i in range(3):
        n = call("note.create", title=f"n{i}", content="x")["result"]["note"]["id"]
    call("note.update", noteId=n, title="renamed")
    rows = call("event.query")["result"]
    types = [r["type"] for r in rows]
    notes_only = [r["type"] for r in call("event.query", eventType="note:*")["result"]]
    exact = [r["type"] for r in call("event.query", eventType="note:updated")["result"]]
    limited = len(call("event.query", limit=2)["result"])
    page1 = call("event.query", paginate=True, limit=2)["result"]
    page2 = call("event.query", nextToken=page1["nextToken"], limit=2)["result"]
    walk = [r["id"] for r in page1["items"] + page2["items"]]
    summary = call("event.workspaceSummary")["result"]
    print(json.dumps({
        "keys": list(rows[0]), "actor": {k: ("<principal>" if rows[0]["actor"]["type"] == "user" and k in ("id", "name") else v) for k, v in rows[0]["actor"].items()}, "types": types,
        "newestFirst": [r["timestamp"] for r in rows] == sorted((r["timestamp"] for r in rows), reverse=True),
        "notesOnly": notes_only, "exact": exact, "limited": limited,
        "page1": {"n": len(page1["items"]), "token": page1["nextToken"]}, "walk": walk == [r["id"] for r in rows[:4]],
        "unknownActor": call("event.query", actorType="robot")["result"], "unknownActorPaged": call("event.query", actorType="robot", paginate=True)["result"],
        "userActor": len(call("event.query", actorType="user")["result"]) == len(rows),
        "noTransient": "line-attribution:updated" not in types,
        "summary": {k: summary[k] for k in ("recentFiles", "activeAgents", "topChangedFiles")}, "rate": summary["eventRate"] > 0,
        "agents": call("event.agentActivity")["result"], "agentFiles": call("event.agentActivity", agentId="agent-x")["result"],
        "other": c.call("event.query", {"workspaceId": "nope"})["result"],
    }))


if __name__ == "__main__":
    main()
