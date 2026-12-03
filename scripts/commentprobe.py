#!/usr/bin/env python3
"""Comments, anchors and the comment channel over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


def pushes(conn, timeout):
    out = []
    while (frame := conn.recv(timeout)) is not None:
        if frame.get("method") == "subscription.push":
            out.append(frame["params"])
    return out


def main():
    path = sys.argv[1]
    c, sub, chan = Conn(path), Conn(path), Conn(path)
    ws = c.call("workspace.create", {"title": "Comments"})["result"]["workspace"]["id"]
    other = c.call("workspace.create", {"title": "Other"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    err = lambda r: r.get("error", {}).get("message")
    note = call("note.create", title="Doc", content="# Plan\n\nShip the **daemon** soon.\nThen test it.")["result"]["note"]["id"]
    sub.call("events.subscribe", {"eventTypes": ["note:updated", "comment:*"], "workspaceId": ws})
    rid = chan.send("comment.subscribe", {"workspaceId": ws, "noteId": note})
    ack = chan.recv(5)["result"]
    snapshot = pushes(chan, 0.5)
    # add: the plaintext fallback finds "the daemon" across the ** markers
    added = call("comment.add", noteId=note, searchContext="Ship the daemon soon", commentTarget="daemon", comment="Which one?", authorType="user", idempotencyKey="c1")["result"]
    cid = added["commentId"]
    replay = call("comment.add", noteId=note, searchContext="Ship the daemon soon", commentTarget="daemon", comment="Which one?", authorType="user", idempotencyKey="c1")["result"]
    got = call("note.get", noteId=note)["result"]["note"]
    content = got["content"]
    add_events = [[p["event"]["type"], p["event"]["data"].get("commentId") == cid] for p in sub.events(0.5)]
    reply = call("comment.respond", noteId=note, threadId=cid, comment="The Java one", author="Ada")["result"]
    sugg = err(call("comment.respond", noteId=note, threadId=cid, comment="x", type="suggestion"))
    listed = call("comment.list", noteId=note, includeComments=True)["result"]
    thread = call("comment.getThread", noteId=note, commentId=reply["comment"]["id"])["result"]
    resolved = call("comment.resolveThread", noteId=note, threadId=cid)["result"]
    after_resolve = call("comment.list", noteId=note, status="resolved")["result"]["totalThreads"]
    # note.edit across the markers keeps the anchor; removing the text orphans the comment
    edit = call("note.edit", noteId=note, old="**daemon** soon", new="**daemon** today")["result"]
    edited = call("note.get", noteId=note)["result"]["note"]["content"].replace(cid, "C")
    call("note.setContent", noteId=note, content="# Plan\n\nAll new text.", confirmReplacement=True)
    orphan = call("comment.getThread", noteId=note, threadId=cid)["result"]["rootComment"].get("isOrphaned")
    gone = re.search("<!--anchor:", call("note.get", noteId=note)["result"]["note"]["content"]) is None
    # scope: another workspace's spec does not see this spec's threads
    spec_add = call("comment.add", noteId="spec", searchContext="", commentTarget="x", comment="y")
    call("note.setContent", noteId="spec", content="Spec body here.")
    spec_c = call("comment.add", noteId="spec", searchContext="Spec body here.", commentTarget="body", comment="spec note")["result"]["commentId"]
    cross = err(c.call("comment.getThread", {"workspaceId": other, "noteId": "spec", "threadId": spec_c}))
    cross_resolve = err(c.call("comment.resolveThread", {"workspaceId": other, "noteId": "spec", "threadId": spec_c}))
    deleted = call("comment.delete", noteId=note, commentId=reply["comment"]["id"])["result"]
    channel = []
    for p in pushes(chan, 1.0):
        d = p["delta"]
        row = (d.get("updated") or [{}])[0]
        channel.append([p["seq"], sorted(d), row.get("status"), row.get("commentCount")])
    errors = {
        "dupContext": err(call("comment.add", noteId=note, searchContext="e", commentTarget="e", comment="z")),
        "notFound": err(call("comment.add", noteId=note, searchContext="nowhere at all", commentTarget="nowhere", comment="z")),
        "badId": err(call("comment.add", noteId=note, searchContext="All new text.", commentTarget="new", comment="z", commentId="nope")),
        "badType": err(call("comment.list", noteId=note, authorType="robot")),
        "badSince": err(call("comment.list", noteId=note, since="yesterday")),
        "noThread": err(call("comment.getThread", noteId=note)),
        "missingComment": err(call("comment.getThread", noteId=note, commentId="nope")),
        "deleteMissing": err(call("comment.delete", noteId=note, commentId="nope")),
        "subNoNote": err(chan.call("comment.subscribe", {"workspaceId": ws})),
    }
    out = json.dumps({
        "ack": "subscriptionId" in ack, "snapshot": [[s["kind"], s["seq"], s["snapshot"], s["nextToken"]] for s in snapshot],
        "added": {k: added[k] for k in ("success", "message", "anchored", "location")}, "replay": replay == added,
        "noteRev": added["noteRev"] == got["rev"] == 1, "content": content.replace(cid, "C"), "addEvents": add_events,
        "reply": {"parentId": reply["comment"]["parentId"] == cid, "author": reply["comment"]["author"], "authorType": reply["comment"]["authorType"], "thread": reply["thread"]["totalComments"]},
        "suggestion": sugg,
        "listed": {"totals": [listed["totalThreads"], listed["totalComments"]], "keys": list(listed["threads"][0].keys()), "targetedText": listed["threads"][0]["targetedText"], "anchorId": listed["threads"][0]["anchorId"].replace(cid, "C"), "next": listed["nextToken"]},
        "rootContext": thread["rootComment"]["anchorContext"], "replies": len(thread["replies"]),
        "resolved": {k: resolved[k] for k in ("success", "resolved", "status", "commentCount")}, "afterResolve": after_resolve,
        "edit": edit["ok"], "edited": edited, "orphan": orphan, "markersGone": gone,
        "specAdd": err(spec_add), "cross": cross, "crossResolve": cross_resolve,
        "deleted": deleted["message"].startswith("Comment "), "channel": channel,
        "errors": errors,
    })
    print(out)


if __name__ == "__main__":
    main()
