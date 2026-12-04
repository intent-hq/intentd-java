#!/usr/bin/env python3
"""Presence (§5.47): presence.update needs a hello and checks its body, replaces the
connection's focus and typing target (pulse advances, since is kept) and publishes
presence:changed to the workspaces it left and entered; presence.snapshot reads the roster;
note.presence.subscribe / update / unsubscribe with the 100 ms caret coalescing (note:presence
never reaches the firehose); presence.focus.subscribe follows a person's focus; REV-2 rule 5
prefers the client that focused an unassigned workspace. Args: sock."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def keep(conn, sink, method, params):
    """A call that keeps the subscription pushes arriving before its reply."""
    rid = conn.send(method, params)
    while True:
        f = conn.recv(5)
        if f is None:
            raise SystemExit(f"no reply to {method}")
        if f.get("method") == "subscription.push":
            sink.append(f["params"])
        elif f.get("id") == rid:
            return f


def pushes(conn, timeout, out=None):
    out = [] if out is None else out
    end = time.time() + timeout
    while time.time() < end:
        f = conn.recv(0.2)
        if f is not None and f.get("method") == "subscription.push":
            out.append(f["params"])
    return out


def main():
    path = sys.argv[1]
    plain = Conn(path)
    call = lambda m, **p: res(plain.call(m, p))
    ws1 = call("workspace.create", title="Presence one")["workspace"]["id"]
    ws2 = call("workspace.create", title="Presence two")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws1, provider="mock", name="Typing target")["agent"]["id"]
    note = call("note.create", workspaceId=ws1, title="Shared", content="x")["note"]["id"]
    me = call("principal.me")["id"]
    sub = Conn(path)
    sub.call("events.subscribe", {"eventTypes": ["presence:changed", "note:presence"]})
    other = Conn(path)
    other.call("client.hello", {"clientId": "prs-other", "name": "Other", "capabilities": {"browserExec": True}})
    a = Conn(path)
    a.call("client.hello", {"clientId": "prs-a", "name": "A", "capabilities": {"browserExec": True}})
    sub.events(0.5)  # online transitions depend on other live connections
    up = lambda c, **p: res(c.call("presence.update", p))
    out = {"errors": [up(plain, focus=[]), up(a, focus=5), up(a, focus=[5]), up(a, focus=[{}]),
                      up(a, focus=[{"workspaceId": ws1, "agentId": 5}]), up(a, focus=[], typing=5),
                      up(a, focus=[], typing={}), up(a, focus=[], typing={"agentId": "no-such-agent"}),
                      up(a, focus=[], discussionTyping={"workspaceId": ""})]}
    first = up(a, focus=[{"workspaceId": ws1, "agentId": agent}, {"workspaceId": ws1, "agentId": agent}],
               typing={"agentId": agent})
    source = first.get("typingSource") if isinstance(first, dict) else None
    out["first"] = [sorted(first), (source or "").startswith("ts-")] if isinstance(first, dict) else first
    up(a, focus=[{"workspaceId": ws1, "agentId": agent}], typing={"agentId": agent},
       discussionTyping={"workspaceId": ws1})
    snap = call("presence.snapshot", workspaceId=ws1)
    out["snapshot"] = snap
    out["snapshotErrors"] = [call("presence.snapshot", workspaceId="no-such-ws"), call("presence.snapshot")]
    out["routing"] = call("workspace.getBrowserClient", workspaceId=ws1)
    up(a, focus=[{"workspaceId": ws2}])
    out["afterMove"] = call("presence.snapshot", workspaceId=ws1)["members"]

    f = Conn(path)
    fp = []
    fsub = res(keep(f, fp, "presence.focus.subscribe", {"workspaceId": ws2, "principalId": me}))
    out["focus"] = [sorted(fsub) if isinstance(fsub, dict) else fsub]
    out["focusErrors"] = [res(keep(f, fp, "presence.focus.subscribe", {"workspaceId": ws2, "principalId": "nobody"})),
                          res(keep(f, fp, "presence.focus.subscribe", {"workspaceId": ws2}))]
    pushes(f, 0.5, fp)
    up(a, focus=[{"workspaceId": ws1, "noteId": note}])
    out["focusPushes"] = [[p["kind"], p["seq"], p["snapshot"]["target"]] for p in pushes(f, 1.0, fp)]

    np = []
    n = res(keep(a, np, "note.presence.subscribe", {"workspaceId": ws1, "noteId": note}))
    out["noteSub"] = sorted(n) if isinstance(n, dict) else n
    nu = lambda c, **p: res(keep(c, np, "note.presence.update", {"workspaceId": ws1, "noteId": note, **p}))
    out["noteErrors"] = [nu(other, rev=1, anchor=0, head=0), nu(a, rev=-1, anchor=0, head=0), nu(a, anchor=0, head=0),
                         res(keep(a, np, "note.presence.update", {"noteId": note, "rev": 1, "anchor": 0, "head": 0}))]
    nu(a, rev=1, anchor=2, head=3)
    nu(a, rev=1, anchor=4, head=5)
    nu(a, rev=1, anchor=6, head=7)
    deltas = pushes(a, 1.0, np)
    out["notePushes"] = [[p["kind"], p["seq"], (p.get("snapshot") or p.get("delta"))] for p in deltas]
    out["unsubscribe"] = res(a.call("note.presence.unsubscribe", {"subscriptionId": n.get("subscriptionId")}))
    out["unsubscribeAgain"] = res(a.call("note.presence.unsubscribe", {"subscriptionId": n.get("subscriptionId")}))
    a.sock.close()
    time.sleep(0.5)
    out["offline"] = call("presence.snapshot", workspaceId=ws1)["members"]
    seen = []
    for e in sub.events(0.5):
        ev = e["event"]
        if ev["workspaceId"] not in (ws1, ws2):
            continue
        members = ev["data"].get("members", [])
        seen.append([ev["type"], ev["workspaceId"], [[m.get("focus"), len(m.get("typing", []))] for m in members]])
    out["events"] = seen
    other.sock.close()
    text = json.dumps(out)
    for k, v in (("WS1", ws1), ("WS2", ws2), ("AGENT", agent), ("NOTE", note), ("ME", me), ("TS", source)):
        if v:
            text = text.replace(v, k)
    import re
    text = re.sub(r'"since": "[^"]+"', '"since": "SINCE"', text)
    print(text)


if __name__ == "__main__":
    main()
