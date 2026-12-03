#!/usr/bin/env python3
"""workspace.get / workspace.list over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    err = lambda r: r.get("error", {}).get("message")
    ws = c.call("workspace.create", {"title": "Shape"})["result"]["workspace"]
    got = c.call("workspace.get", {"workspaceId": ws["id"]})["result"]["workspace"]
    c.call("task.createPrerequisite", {"workspaceId": ws["id"], "dependentNoteId": "spec", "title": "One", "status": "in_progress"})
    busy = c.call("workspace.get", {"workspaceId": ws["id"]})["result"]["workspace"]
    pre = c.call("task.list", {"workspaceId": ws["id"]})["result"]["tasks"][0]["id"]
    c.call("task.updateNoteStatus", {"workspaceId": ws["id"], "noteId": pre, "status": "complete"})
    done = c.call("workspace.get", {"workspaceId": ws["id"]})["result"]["workspace"]
    chief = c.call("workspace.get", {"workspaceId": "__chief__"})["result"]["workspace"]
    page = c.call("workspace.list", {"limit": 1})["result"]
    walk, token, pages = [], None, 0
    while True:
        r = c.call("workspace.list", {"limit": 1, **({"nextToken": token} if token else {})})["result"]
        walk += [w["id"] for w in r["workspaces"]]
        pages += 1
        token = r["nextToken"]
        if not token or pages > 50:
            break
    full = [w["id"] for w in c.call("workspace.list")["result"]["workspaces"]]
    print(json.dumps({
        "keys": list(got), "status": got["status"], "activity": got["activity"], "attention": got["attention"],
        "agentSummary": got["agentSummary"], "stats": [got["taskStats"], busy["taskStats"], done["taskStats"]],
        "display": [got["displayStatus"], busy["displayStatus"], done["displayStatus"]],
        "lastActivity": done["lastActivity"] >= done["updatedAt"],
        "chief": {k: chief.get(k) for k in ("id", "title", "createdAt", "lastActivity", "status")}, "chiefListed": "__chief__" in full,
        "page": {"n": len(page["workspaces"]), "token": page["nextToken"] is not None}, "walk": walk == full,
        "errors": {
            "missing": err(c.call("workspace.get", {"workspaceId": "nope"})),
            "badToken": err(c.call("workspace.list", {"nextToken": "x"})),
            "badLimit": err(c.call("workspace.list", {"limit": "x"})),
            "badRetired": err(c.call("workspace.list", {"includeRetired": "yes"})),
            "noId": err(c.call("workspace.get", {})),
        },
    }))


if __name__ == "__main__":
    main()
