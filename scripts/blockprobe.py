#!/usr/bin/env python3
"""@@@task block conversion over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import os
import json
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

BLOCKS = """Intro
@@@task key=a effort=small
# First **task**
Do it.
@@@
@@@task dependsOn=a bogus=1
# Second
@@@
@@@task
no title here
@@@"""


def main():
    path = sys.argv[1]
    c, sub = Conn(path), Conn(path)
    ws = c.call("workspace.create", {"title": "Blocks"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    sub.call("events.subscribe", {"eventTypes": ["note:*", "task:*"], "workspaceId": ws})
    created = call("note.create", title="Plan", content=BLOCKS, idempotencyKey="k1")["result"]
    parent = created["note"]["id"]
    kids = {t["title"]: t["noteId"] for t in created["createdTasks"]}
    names = {parent: "P", **{v: n for n, v in zip(("C1", "C2"), kids.values())}}
    events = [[p["event"]["type"], p["event"]["data"].get("noteId")] for p in sub.events(1.0)]
    replay = call("note.create", title="Plan", content=BLOCKS, idempotencyKey="k1")["result"]
    child = call("note.get", noteId=list(kids.values())[0])["result"]["note"]
    second = call("note.get", noteId=list(kids.values())[1])["result"]["note"]
    # a block whose title matches an existing child reuses it
    reuse = call("note.add", noteId=parent, content="@@@task effort=big\n# Second\n@@@")["result"]
    nothing = call("task.convertBlocks", noteId=parent)["result"]
    setc = call("note.setContent", noteId=parent, content=reuse["newContent"] + "\n@@@task dependsOn=nope\n# Third\n@@@")["result"]
    upd = call("note.update", noteId=list(kids.values())[0], content="@@@task\n# Sub\n@@@")["result"]["note"]
    for k, v in ((setc["createdTasks"][0]["noteId"], "C3"), (upd["id"], "C1")):
        names[k] = v
    sub_id = next(n["id"] for n in call("note.list")["result"]["notes"] if n["title"] == "Sub")
    names[sub_id] = "SUB"
    out = json.dumps({
        "created": {k: created[k] for k in ("convertedCount", "createdTasks", "warnings")},
        "content": created["note"]["content"], "rev": created["note"]["rev"],
        "events": events,
        "replay": replay == created,
        "child": {"title": child["title"], "parentId": child["parentId"], "content": child["content"], "task": child["metadata"]["task"]},
        "second": {"dependsOn": second["metadata"]["task"].get("dependsOn"), "peerOrder": second["metadata"]["task"].get("peerOrder")},
        "reuse": {k: reuse[k] for k in ("convertedCount", "createdTaskNoteIds", "warnings")}, "reuseTail": reuse["newContent"].split("\n")[-1],
        "nothing": nothing,
        "setContent": {k: setc[k] for k in ("convertedCount", "warnings", "rev")},
        "update": {"content": upd["content"], "rev": upd["rev"]},
    }, ensure_ascii=False)
    for nid, name in names.items():
        out = out.replace(nid, name)
    print(out)


if __name__ == "__main__":
    main()
