#!/usr/bin/env python3
"""task.subscribe over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def pushes(conn, timeout):
    out = []
    while (frame := conn.recv(timeout)) is not None:
        if frame.get("method") == "subscription.push":
            out.append(frame["params"])
    return out


def main():
    path = sys.argv[1]
    c, chan = Conn(path), Conn(path)
    ws = c.call("workspace.create", {"title": "Task channel"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    a = call("note.create", title="A", content="a")["result"]["note"]["id"]
    call("task.markAsTask", noteId=a, status="not_started")
    chan.send("task.subscribe", {"workspaceId": ws})
    ack = chan.recv(5)["result"]
    snap = pushes(chan, 0.5)
    names = {a: "A"}

    def deltas():
        out = []
        for p in pushes(chan, 0.8):
            d = p["delta"]
            for key in sorted(d):
                for row in d[key]:
                    if isinstance(row, str):
                        out.append([key, names.get(row, row)])
                    else:
                        out.append([key, names.get(row["id"], row["id"]), row["metadata"]["task"]["status"], row["specLinked"]])
        return out

    b = call("note.create", title="B", content="b")["result"]["note"]["id"]
    names[b] = "B"
    plain = deltas()
    call("task.markAsTask", noteId=b, status="in_progress")
    marked = deltas()
    call("note.setContent", noteId="spec", content=f"- [ ] [A](intent://local/task/{a})")
    linked = deltas()
    call("note.setContent", noteId="spec", content=f"- [ ] [A](intent://local/task/{a})\nmore text")
    same = deltas()
    call("task.updateNoteStatus", noteId=a, status="complete")
    status = deltas()
    call("note.delete", noteId=b)
    deleted = deltas()
    call("note.setContent", noteId="spec", content="no links", confirmReplacement=True)
    unlinked = deltas()
    row = snap[0]["snapshot"][0]
    print(json.dumps({
        "ack": "subscriptionId" in ack,
        "snapshot": {"seq": snap[0]["seq"], "rows": len(snap[0]["snapshot"]), "next": snap[0]["nextToken"], "last": list(row)[-1], "specLinked": row["specLinked"], "task": row["metadata"]["task"]["status"]},
        "plain": plain, "marked": marked, "linked": linked, "same": same, "status": status, "deleted": deleted, "unlinked": unlinked,
        "noWorkspace": chan.call("task.subscribe", {}).get("error", {}).get("message"),
    }))


if __name__ == "__main__":
    main()
