#!/usr/bin/env python3
"""workspace.update / archive / unarchive / markSeen / dismissAttention / delete over the Unix socket. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c, sub = Conn(sys.argv[1]), Conn(sys.argv[1])
    err = lambda r: r.get("error", {}).get("message")
    ws = c.call("workspace.create", {"title": "Life"})["result"]["workspace"]["id"]
    sub.call("events.subscribe", {"eventTypes": ["workspace:*"], "workspaceId": ws})
    up = lambda **p: c.call("workspace.update", {"workspaceId": ws, **p})
    u1 = up(title="Renamed", statusMessage="working", label="  Home ", tags=["a"], baseRef="origin/main", prStatus="Open", prNumber=7)["result"]["workspace"]
    u2 = up(statusMessage="  ", statusImageAssetId=" ")["result"]["workspace"]
    u3 = up(prStatus=None, label=None)["result"]["workspace"]
    ev = [p["event"]["data"]["changes"] for p in sub.events(0.5) if p["event"]["type"] == "workspace:updated"]
    arch = c.call("workspace.archive", {"workspaceId": ws})["result"]["workspace"]
    listed = [w["id"] for w in c.call("workspace.list")["result"]["workspaces"]]
    listed_all = [w["id"] for w in c.call("workspace.list", {"includeArchived": True})["result"]["workspaces"]]
    unarch = c.call("workspace.unarchive", {"workspaceId": ws})["result"]["workspace"]
    via_update = up(archived=True)["result"]["workspace"]
    back = up(status="Active")["result"]["workspace"]
    lifecycle = [[p["event"]["type"], p["event"]["data"].get("changes")] for p in sub.events(0.5)]
    up(attention="unread")
    sub.events(0.3)
    seen = c.call("workspace.markSeen", {"workspaceId": ws})["result"]["workspace"]
    up(attention="review_required")
    review = c.call("workspace.get", {"workspaceId": ws})["result"]["workspace"]["displayStatus"]
    dismissed = c.call("workspace.dismissAttention", {"workspaceId": ws})["result"]["workspace"]
    # The workspace id is random (intentd's adjective-animal slug); report it as "life".
    attention_events = [{**p["event"]["data"], "workspaceId": "life" if p["event"]["data"]["workspaceId"] == ws else "other"}
                        for p in sub.events(0.5) if p["event"]["type"] == "workspace:attention-changed"]
    sched = c.call("workspace.delete", {"workspaceId": ws, "undoDelayMs": 30000})["result"]
    pending = "pendingDeleteAt" in c.call("workspace.get", {"workspaceId": ws})["result"]["workspace"]
    cancel = c.call("workspace.cancelDelete", {"workspaceId": ws})["result"]
    cancel2 = c.call("workspace.cancelDelete", {"workspaceId": ws})["result"]
    gone = c.call("workspace.delete", {"workspaceId": ws})["result"]
    after = err(c.call("workspace.get", {"workspaceId": ws}))
    del_events = [p["event"]["type"] for p in sub.events(0.5)]
    other = c.call("workspace.create", {"title": "Errors"})["result"]["workspace"]["id"]
    e = lambda **p: err(c.call("workspace.update", {"workspaceId": other, **p}))
    print(json.dumps({
        "u1": {k: u1.get(k) for k in ("title", "statusMessage", "label", "tags", "baseRef", "prStatus", "prNumber")},
        "u2": {k: u2.get(k) for k in ("statusMessage", "statusImageAssetId")}, "u3": {k: u3.get(k) for k in ("prStatus", "label")},
        "changes": ev,
        "arch": {k: arch.get(k) for k in ("status", "archived")}, "archivedAt": "archivedAt" in arch, "noAggregates": "taskStats" not in arch,
        "listed": ws in listed, "listedAll": ws in listed_all,
        "unarch": {k: unarch.get(k) for k in ("status", "archived")}, "viaUpdate": via_update["status"], "back": back["status"],
        "lifecycle": [[t, sorted(ch) if ch else None] for t, ch in lifecycle],
        "seen": seen["attention"], "review": review, "dismissed": dismissed["attention"], "attentionEvents": attention_events,
        "sched": {"scheduled": sched.get("scheduled"), "deleteAt": "deleteAt" in sched}, "pending": pending,
        "cancel": [cancel, cancel2], "gone": gone, "after": after, "delEvents": del_events,
        "errors": {
            "plainFolder": e(plainFolder=True), "parent": e(parentWorkspaceId="x"), "retired": e(status="Retired"),
            "disagree": e(archived=True, status="Active"), "emptyLabel": e(label=" "), "longLabel": e(label="x" * 65),
            "badStatus": e(status="Gone"), "badTitle": e(title=3), "badDelay": err(c.call("workspace.delete", {"workspaceId": other, "undoDelayMs": -1})),
            "chiefArchiveOpt": err(c.call("workspace.update", {"workspaceId": "__chief__", "autoArchiveDisabled": True})),
        },
    }))


if __name__ == "__main__":
    main()
