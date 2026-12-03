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
    # checkbox writes: a plain checklist is written directly; a linked line redirects to the task
    d_note = new("Plain", "- [ ] alpha\n  - [ ] beta\n\nplain text")
    e_note = new("Linked", f"- [ ] [A link](intent://local/task/{a})")
    sub.events(0.5)
    get = lambda nid: call("note.get", noteId=nid)["result"]["note"]["content"]
    kinds = lambda: [[p["event"]["type"], p["event"]["data"].get("noteId", p["event"]["data"].get("newStatus"))] for p in sub.events(0.8)]
    plain = call("task.updateStatus", noteId=d_note, taskText=" alpha ", status="done")["result"]
    plain_events = kinds()
    line_upd = call("task.update", noteId=d_note, line=2, text=" gamma ", status="in-progress", expected="beta")["result"]
    line_upd_events = kinds()
    plain_content = get(d_note)
    redirect = call("task.updateStatus", noteId=e_note, taskText="A link", status="in-progress")["result"]
    redirect_events = kinds()
    a_status = call("task.get", taskNoteId=a)["result"]["task"]["status"]
    e_after = get(e_note)
    line_redirect = call("task.update", noteId=e_note, line="1", status="done")["result"]
    line_redirect_events = kinds()
    e_done = get(e_note)
    rows = call("note.listTasks", noteId=e_note)["result"]["tasks"]
    checkbox_errors = {
        "noText": call("task.updateStatus", noteId=d_note, taskText="", status="done").get("error", {}).get("message"),
        "badWord": call("task.updateStatus", noteId=d_note, taskText="x", status="complete").get("error", {}).get("message"),
        "missingText": call("task.updateStatus", noteId=d_note, taskText="zzz", status="done").get("error", {}).get("message"),
        "noLine": call("task.update", noteId=d_note, status="done").get("error", {}).get("message"),
        "neither": call("task.update", noteId=d_note, line=1).get("error", {}).get("message"),
        "zero": call("task.update", noteId=d_note, line=0, status="done").get("error", {}).get("message"),
        "past": call("task.update", noteId=d_note, line=9, status="done").get("error", {}).get("message"),
        "notTask": call("task.update", noteId=d_note, line=4, status="done").get("error", {}).get("message"),
        "expected": call("task.update", noteId=d_note, line=1, text="y", expected="nope").get("error", {}).get("message"),
        "noNote": call("task.update", noteId="nope", line=1, status="done").get("error", {}).get("message"),
    }
    # fixes of intentd bugs: a task under the spec can be ready; a same-status markAsTask keeps the metadata
    open_pre = call("task.createPrerequisite", dependentNoteId="spec", title="Open pre", status="not_started")["result"]["prerequisiteNoteId"]
    sub.events(0.5)
    call("task.updateNoteStatus", noteId=open_pre, status="in_progress")
    ready_spec_child = [p["event"]["data"]["readyTaskIds"] for p in sub.events(0.8) if p["event"]["type"] == "task:ready-tasks-changed"]
    call("task.markAsTask", noteId=a, status="complete")
    kept = call("note.get", noteId=a)["result"]["note"]["metadata"]["task"]
    kept = {k: k in kept for k in ("acceptanceCriteria", "estimatedEffort", "startedAt", "completedAt")}
    stamp = call("note.get", noteId=a)["result"]["note"]["updatedAt"]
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
        "done": {"status": done["status"], "rev": done["note"]["rev"] == before_rev + 1 == call("note.get", noteId=b)["result"]["note"]["rev"], "completedAt": "completedAt" in done["note"]["metadata"]["task"]},
        "statusEvents": status_events, "ids": {"a": a, "b": b, "c": c_note},
        "cContent": c_content, "cAuthor": c_author, "unmetAfter": unmet_after,
        "specNotTask": my, "mine": {k: mine[k] for k in ("noteId", "status", "subtasks", "assignedAgents")},
        "paged": {"rows": len(paged["tasks"]), "workspaceId": paged["tasks"][0].get("workspaceId") == ws, "next": paged["nextToken"] is not None, "page2": len(page2["tasks"])},
        "errors": errors,
        "plain": plain, "plainEvents": plain_events, "lineUpd": line_upd, "lineUpdEvents": line_upd_events, "plainContent": plain_content,
        "redirect": redirect, "redirectEvents": redirect_events, "aStatus": a_status, "eAfter": e_after,
        "lineRedirect": line_redirect, "lineRedirectEvents": line_redirect_events, "eDone": e_done,
        "rows": rows, "checkboxErrors": checkbox_errors,
        "readySpecChild": ready_spec_child, "kept": kept,
        "stampShape": bool(__import__("re").fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{9}Z", stamp)),
    })
    for name, nid in (("A", a), ("B", b), ("C", c_note), ("D", d_note), ("E", e_note), ("PRE", pre["prerequisiteNoteId"]), ("OPEN", open_pre)):
        out = out.replace(nid, name)
    print(out)


if __name__ == "__main__":
    main()
