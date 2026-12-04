#!/usr/bin/env python3
"""Payload-bearing task updates (PROTOCOL 06-events; intentd events/bus/task_push.rs) on a second daemon of the binary
under test: note and task events carry data.note (the committed note without content; metadata empty for a plain
note); a task change is followed by task:updated { workspaceId, tasks (changed rows), removedIds } and, when the
statistics changed, workspace:task-stats-changed { workspaceId, taskStats }; deleting a task note lists it in
removedIds. Args: binary, scratch dir."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    for k in ("INTENTD_TCP_PORT", "CLAUDE_CONFIG_DIR"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Push")["workspace"]["id"]
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["note:created", "note:updated", "note:deleted", "task:created", "task:status-changed",
                                                     "task:updated", "workspace:task-stats-changed"], "workspaceId": ws})
        sub.events(0.2)

        def drain():
            time.sleep(0.4)
            rows = []
            for e in sub.events(0.4):
                ev = e["event"]
                if ev.get("workspaceId") != ws:
                    continue
                data = ev["data"]
                note = data.get("note")
                if ev["type"] == "task:updated":
                    rows.append(["task:updated", [[t["id"], t["status"], t.get("parentId")] for t in data["tasks"]], data["removedIds"]])
                elif ev["type"] == "workspace:task-stats-changed":
                    rows.append(["stats", data["taskStats"]])
                else:
                    md = json.loads(json.dumps(note.get("metadata"))) if note is not None else None
                    for key in ("startedAt", "completedAt"):
                        ((md or {}).get("task") or {}).pop(key, None)
                    rows.append([ev["type"], None if note is None else ["content" in note, md, note.get("title")]])
            return rows

        plain = ids["PLAIN"] = call("note.create", workspaceId=ws, title="Plain note", content="hello")["note"]["id"]
        out["plain"] = drain()
        task = ids["TASK"] = call("note.create", workspaceId=ws, title="Do it", content="work", parentId="spec")["note"]["id"]
        call("task.markAsTask", workspaceId=ws, noteId=task, status="not_started")
        out["markTask"] = drain()
        call("task.updateNoteStatus", workspaceId=ws, noteId=task, status="in_progress")
        out["status"] = drain()
        call("note.update", workspaceId=ws, noteId=plain, content="edited")
        out["plainEdit"] = drain()
        call("note.delete", workspaceId=ws, noteId=task)
        out["deleted"] = drain()
    finally:
        stop(binary, d, proc)
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    print(text)


if __name__ == "__main__":
    main()
