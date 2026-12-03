#!/usr/bin/env python3
"""Task model, reads and status/relation writes over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    path = sys.argv[1]
    c, sub = Conn(path), Conn(path)
    ws = c.call("workspace.create", {"title": "Tasks"})["result"]["workspace"]["id"]
    new = lambda title, content="": c.call("note.create", {"workspaceId": ws, "title": title, "content": content})["result"]["note"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    sub.call("events.subscribe", {"eventTypes": ["note:*", "task:*"], "workspaceId": ws})
    a, b = new("Task A"), new("Task B")
    mark = call("task.markAsTask", noteId=a, status="not_started", acceptanceCriteria='["one","two"]', effort="small")["result"]
    call("task.markAsTask", noteId=b, status="in_progress")
    mark_events = [p["event"]["type"] for p in sub.events(0.5)]
    got = call("task.get", taskNoteId=a)["result"]["task"]
    meta = call("note.get", noteId=a)["result"]["note"]["metadata"]["task"]
    # relations
    rel_errors = [call("task.setRelations", noteId=a, dependsOn=deps).get("error", {}).get("message") for deps in ([a], ["nope"])]
    rel = call("task.setRelations", noteId=a, dependsOn=[b, b], conflictsWith=[])["result"]
    cycle = call("task.setRelations", noteId=b, dependsOn=[a]).get("error", {}).get("message")
    unmet_get = call("note.get", noteId=a)["result"]["note"]["metadata"]["task"].get("unmetDependsOn")
    listed = call("task.list")["result"]
    rel_events = [(p["event"]["type"], p["event"]["data"].get("triggeredBy", {}).get("reason")) for p in sub.events(0.5)]
    # prerequisite under the spec, spec links, stats
    pre = call("task.createPrerequisite", dependentNoteId="spec", title="**Bold** [pre](x)", status="complete")["result"]
    pre_events = [p["event"]["type"] for p in sub.events(0.5)]
    call("note.setContent", noteId="spec", content=f"- [ ] [B link](intent://local/task/{b})\n- [ ] [pre](intent://local/task/{pre['prerequisiteNoteId']})")
    stats = call("task.list")["result"]["stats"]
    linked = {t["id"]: t["specLinked"] for t in call("task.list")["result"]["tasks"]}
    c_note = new("Checklist", f"- [ ] [B](intent://local/task/{b})\n- [ ] other")
    sub.events(0.5)
    # status write: B complete
    before_rev = call("note.get", noteId=b)["result"]["note"]["rev"]
    done = call("task.updateNoteStatus", noteId=b, status="complete")["result"]
    status_events = []
    for p in sub.events(1.0):
        e = p["event"]
        status_events.append([e["type"], e["data"].get("noteId") if e["type"] == "note:updated" else e["data"].get("readyTaskIds", e["data"].get("newStatus"))])
    c_content = call("note.get", noteId=c_note)["result"]["note"]["content"]
    c_author = call("note.listVersions", noteId=c_note)["result"][-1]["author"]["id"]
    unmet_after = call("note.get", noteId=a)["result"]["note"]["metadata"]["task"].get("unmetDependsOn")
    my = call("task.getMyTask", taskNoteId="spec").get("error", {}).get("message")
    mine = call("task.getMyTask", taskNoteId=b)["result"]
    paged = call("task.list", limit=1)["result"]
    page2 = call("task.list", limit=1, nextToken=paged["nextToken"])["result"]
    errors = {
        "badStatus": call("task.updateNoteStatus", noteId=a, status="done").get("error", {}).get("message"),
        "notTask": call("task.updateNoteStatus", noteId=c_note, status="complete").get("error", {}).get("message"),
        "stale": call("task.updateNoteStatus", noteId=a, status="blocked", expectedVersion=0).get("error", {}).get("code"),
        "markBad": call("task.markAsTask", noteId=a, status="nope").get("error", {}).get("message"),
        "getMissing": call("task.get", taskNoteId="nope").get("error", {}).get("message"),
        "listBad": call("task.list", status="nope").get("error", {}).get("message"),
        "preMissing": call("task.createPrerequisite", dependentNoteId="nope", title="x").get("error", {}).get("message"),
        "myMissing": call("task.getMyTask", taskNoteId="nope").get("error", {}).get("message"),
    }
    out = json.dumps({
        "mark": mark, "markEvents": mark_events,
        "get": got, "meta": meta,
        "relErrors": rel_errors, "rel": rel, "cycle": cycle, "unmetGet": unmet_get,
        "listedA": next(t for t in listed["tasks"] if t["id"] == a), "relEvents": rel_events,
        "pre": {"title": pre["title"], "dependent": pre["dependentNoteId"]}, "preEvents": pre_events,
        "stats": stats, "linked": [linked[a], linked[b]],
        "done": {"status": done["status"], "rev": done["note"]["rev"] == before_rev, "completedAt": "completedAt" in done["note"]["metadata"]["task"]},
        "statusEvents": status_events, "ids": {"a": a, "b": b, "c": c_note},
        "cContent": c_content, "cAuthor": c_author, "unmetAfter": unmet_after,
        "specNotTask": my, "mine": {k: mine[k] for k in ("noteId", "status", "subtasks", "assignedAgents")},
        "paged": {"rows": len(paged["tasks"]), "workspaceId": paged["tasks"][0].get("workspaceId") == ws, "next": paged["nextToken"] is not None, "page2": len(page2["tasks"])},
        "errors": errors,
    })
    for name, nid in (("A", a), ("B", b), ("C", c_note), ("PRE", pre["prerequisiteNoteId"])):
        out = out.replace(nid, name)
    print(out)


if __name__ == "__main__":
    main()
