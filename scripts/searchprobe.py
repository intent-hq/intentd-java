#!/usr/bin/env python3
"""search.notes / search.events / search.cancel over the Unix socket, for scripts/e2e.sh. Prints one JSON line."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c, sub = Conn(sys.argv[1]), Conn(sys.argv[1])
    ws = c.call("workspace.create", {"title": "Search"})["result"]["workspace"]["id"]
    other = c.call("workspace.create", {"title": "Other"})["result"]["workspace"]["id"]
    call = lambda method, **params: c.call(method, {"workspaceId": ws, **params})
    names = {}
    for title, content, w in (("Deploy plan", "How we deploy the daemon to hosts.", ws),
                              ("Notes", "Nothing about it here, except deployment once.", ws),
                              ("Elsewhere", "deploy deploy deploy", other)):
        nid = c.call("note.create", {"workspaceId": w, "title": title, "content": content})["result"]["note"]["id"]
        names[nid] = title
    s = lambda **p: c.call("search.notes", p)
    hits = s(query="deploy", workspaceId=ws)["result"]
    rows = [[names[m["noteId"]], m["preview"], sorted(m)] for m in hits["matches"]]
    prefix = [names[m["noteId"]] for m in s(query="depl", workspaceId=ws)["result"]["matches"]]
    glob = s(query="deploy", preferWorkspaceId=other)["result"]["matches"]
    page1 = s(query="deploy", limit=1)["result"]
    page2 = s(query="deploy", limit=1, nextToken=page1["nextToken"])["result"]
    walk = [names[m["noteId"]] for m in page1["matches"] + page2["matches"]]
    c.call("note.update", {"workspaceId": ws, "noteId": next(k for k, v in names.items() if v == "Notes"), "content": "now only about cats"})
    after_edit = [names[m["noteId"]] for m in s(query="deploy", workspaceId=ws)["result"]["matches"]]
    errors = {
        "badToken": s(query="deploy", nextToken="x").get("error", {}).get("message"),
        "otherSearch": s(query="other", nextToken=page1["nextToken"]).get("error", {}).get("message"),
        "negative": s(query="deploy", limit=-1).get("error", {}).get("message"),
        "emptyWs": s(query="deploy", workspaceId="").get("error", {}).get("message"),
        "badArchived": s(query="deploy", includeArchived="yes").get("error", {}).get("message"),
        "noQuery": s().get("error", {}).get("message"),
    }
    # search.events: inline, then streamed above 25 matches
    ev = c.call("search.events", {"query": "note:created", "workspaceId": ws, "requestId": "r1"})["result"]
    sub.call("events.subscribe", {"eventTypes": ["search:*"], "workspaceId": ws})
    for i in range(30):
        call("note.create", title=f"t{i}", content="x")
    streamed = c.call("search.events", {"query": "note:created", "workspaceId": ws, "requestId": "r2"})["result"]
    got = [p["event"] for p in sub.events(2.0)]
    stored = [r["type"] for r in call("event.query", eventType="search:*")["result"]]
    print(json.dumps({
        "keys": sorted(hits), "indexed": hits["indexed"], "next": hits["nextToken"], "rows": rows,
        "prefix": prefix, "preferred": [names[m["noteId"]] for m in glob][0], "walk": walk, "last": page2["nextToken"],
        "afterEdit": after_edit, "zero": s(query="deploy", limit=0)["result"]["matches"], "punct": s(query="!!!")["result"]["matches"],
        "errors": errors,
        "events": {"requestId": ev["requestId"], "n": len(ev["matches"]), "keys": sorted(ev["matches"][0])},
        "streamed": {"inline": streamed["matches"], "results": sum(len(e["data"]["matches"]) for e in got if e["type"] == "search:result"),
                     "done": [e["data"] for e in got if e["type"] == "search:done"]},
        "notStored": stored, "cancel": c.call("search.cancel", {"requestId": "nope"})["result"],
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
