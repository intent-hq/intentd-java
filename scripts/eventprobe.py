#!/usr/bin/env python3
"""Stdlib-only events.* probe over the Unix socket for scripts/e2e.sh. Each command prints one line."""
import json
import re
import socket
import sys
import threading
import time

UUID_V7 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
EVENT_KEYS = ["type", "workspaceId", "id", "timestamp", "actor", "data"]


def emsg(reply):
    """An error's text: the message, or for intentd's Error::Internal ("Internal error") the data detail."""
    e = reply.get("error", {})
    return e.get("data") if e.get("message") == "Internal error" and isinstance(e.get("data"), str) else e.get("message")


class Conn:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(path)
        self.buf = b""
        self.next_id = 0

    def send(self, method, params=None):
        self.next_id += 1
        msg = {"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params or {}}
        self.sock.sendall(json.dumps(msg).encode() + b"\n")
        return self.next_id

    def recv(self, timeout):
        """Next frame, or None after `timeout` seconds of silence."""
        self.sock.settimeout(timeout)
        while b"\n" not in self.buf:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                return None
            if not chunk:
                return None
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return json.loads(line)

    def call(self, method, params=None):
        rid = self.send(method, params)
        while True:
            frame = self.recv(5)
            if frame is None:
                raise SystemExit(f"no reply to {method}")
            if frame.get("id") == rid:
                return frame

    def events(self, timeout=1.0):
        out = []
        while (frame := self.recv(timeout)) is not None:
            if frame.get("method") == "events.event":
                out.append(frame["params"])
        return out


def label(params):
    event = params["event"]
    action = event["data"].get("action")
    return event["type"] + (":" + action if action else "")


def flow(path):
    """Subscribe, mutate from a second connection, and report what arrived."""
    sub, other = Conn(path), Conn(path)
    reply = sub.call("events.subscribe", {"eventTypes": ["note:*", "workspace:created"]})
    sid = reply["result"]["subscriptionId"]
    ws = other.call("workspace.create", {"title": "Events"})["result"]["workspace"]["id"]
    note = other.call("note.create", {"workspaceId": ws, "title": "N1", "content": "a"})["result"]["note"]["id"]
    other.call("note.update", {"workspaceId": ws, "noteId": note, "content": "b"})
    other.call("note.delete", {"workspaceId": ws, "noteId": note})
    got = sub.events()
    bad = [p for p in got if p["subscriptionId"] != sid or list(p["event"]) != EVENT_KEYS
           or not UUID_V7.match(p["event"]["id"]) or p["event"]["workspaceId"] != ws
           or not (p["event"]["actor"]["type"] == "user" and re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", p["event"]["actor"]["id"]) and p["event"]["actor"]["name"] == p["event"]["actor"]["id"] and list(p["event"]["actor"]) == ["type", "id", "name"])]
    created = got[0]["event"]["data"] if got else {}
    print(json.dumps({
        "subscriptionId": sid,
        "events": ",".join(label(p) for p in got),
        "shape": "ok" if got and not bad else f"bad {bad[:1]}",
        "workspacePayload": created.get("workspaceId") == ws and created.get("workspace", {}).get("id") == ws,
        "noteData": got[1]["event"]["data"] if len(got) > 1 else None,
    }))


def filters(path):
    """Scoped, exact, overlapping and replaceGroup subscriptions on one connection."""
    sub, other = Conn(path), Conn(path)
    a = other.call("workspace.create", {"title": "Scope A"})["result"]["workspace"]["id"]
    b = other.call("workspace.create", {"title": "Scope B"})["result"]["workspace"]["id"]
    scoped = sub.call("events.subscribe", {"eventTypes": ["note:*"], "workspaceId": a})["result"]["subscriptionId"]
    exact = sub.call("events.subscribe", {"eventTypes": ["note:deleted"]})["result"]["subscriptionId"]
    g1 = sub.call("events.subscribe", {"eventTypes": ["note:created"], "replaceGroup": "g"})["result"]["subscriptionId"]
    g2 = sub.call("events.subscribe", {"eventTypes": ["note:created"], "replaceGroup": "g"})["result"]["subscriptionId"]
    for ws in (a, b):
        n = other.call("note.create", {"workspaceId": ws, "title": "x"})["result"]["note"]["id"]
        other.call("note.delete", {"workspaceId": ws, "noteId": n})
    seen = {}
    for p in sub.events():
        seen.setdefault(p["subscriptionId"], []).append(label(p) + "@" + p["event"]["workspaceId"])
    print(json.dumps({
        "scoped": seen.get(scoped) == [f"note:created:create@{a}", f"note:deleted:delete@{a}"],
        "exact": seen.get(exact) == [f"note:deleted:delete@{a}", f"note:deleted:delete@{b}"],
        "replaced": g1 not in seen and seen.get(g2) == [f"note:created:create@{a}", f"note:created:create@{b}"],
        "seen": seen,
    }))


def unsubscribe(path):
    sub, other = Conn(path), Conn(path)
    sid = sub.call("events.subscribe", {"eventTypes": ["workspace:*"]})["result"]["subscriptionId"]
    first = sub.call("events.unsubscribe", {"subscriptionId": sid})["result"]
    again = sub.call("events.unsubscribe", {"subscriptionId": sid})["result"]
    other.call("workspace.create", {"title": "Quiet"})
    print(json.dumps({"first": first, "again": again, "afterwards": len(sub.events())}))


def restore(path):
    """note.restoreVersion announces the restored note with note:updated."""
    sub, other = Conn(path), Conn(path)
    ws = other.call("workspace.create", {"title": "Restore"})["result"]["workspace"]["id"]
    note = other.call("note.create", {"workspaceId": ws, "title": "R", "content": "a"})["result"]["note"]["id"]
    other.call("note.update", {"workspaceId": ws, "noteId": note, "content": "b"})
    sub.call("events.subscribe", {"eventTypes": ["note:*"], "workspaceId": ws})
    other.call("note.restoreVersion", {"workspaceId": ws, "noteId": note, "v": 1})
    print(",".join(label(p) + "@" + p["event"]["data"]["noteId"] for p in sub.events()) + " expected note:updated:update@" + note)


def foreign(path):
    """A connection cannot remove another connection's subscription."""
    owner, intruder = Conn(path), Conn(path)
    sid = owner.call("events.subscribe", {"eventTypes": ["note:*"]})["result"]["subscriptionId"]
    print(json.dumps(intruder.call("events.unsubscribe", {"subscriptionId": sid})["result"]))


def reply_first(path, seconds):
    """While another connection updates a note nonstop, every subscribe reply precedes its events."""
    other = Conn(path)
    ws = other.call("workspace.create", {"title": "Race"})["result"]["workspace"]["id"]
    note = other.call("note.create", {"workspaceId": ws, "title": "hot"})["result"]["note"]["id"]
    stop = threading.Event()

    def hammer():
        c = Conn(path)
        while not stop.is_set():
            c.call("note.update", {"workspaceId": ws, "noteId": note, "content": str(time.time())})

    threads = [threading.Thread(target=hammer) for _ in range(4)]
    for t in threads:
        t.start()
    sub = Conn(path)
    early, delivered = 0, 0
    acked = set()
    rounds = 0
    deadline = time.time() + seconds
    while time.time() < deadline:
        rounds += 1
        rid = sub.send("events.subscribe", {"eventTypes": ["note:updated"], "workspaceId": ws})
        while True:
            frame = sub.recv(5)
            if frame is None:
                raise SystemExit("no reply to events.subscribe")
            if frame.get("method") == "events.event":
                delivered += 1
                if frame["params"]["subscriptionId"] not in acked:
                    early += 1
            elif frame.get("id") == rid:
                sid = frame["result"]["subscriptionId"]
                acked.add(sid)
                sub.send("events.unsubscribe", {"subscriptionId": sid})
                break
    stop.set()
    for t in threads:
        t.join()
    print(f"rounds={rounds} events={delivered} early={early}")


def channel(path):
    """note.subscribe: ack, paged seq-0 snapshot, ordered deltas, projection, maxContentBytes, unsubscribe."""
    sub, other = Conn(path), Conn(path)
    ws = other.call("workspace.create", {"title": "Channel"})["result"]["workspace"]["id"]
    for i in range(2):
        other.call("note.create", {"workspaceId": ws, "title": f"n{i}", "content": f"body {i}"})
    rid = sub.send("note.subscribe", {"workspaceId": ws, "limit": 2})
    first = sub.recv(5)
    second = sub.recv(5)
    sid = first["result"]["subscriptionId"]
    snap = second["params"]
    rest = other.call("note.list", {"workspaceId": ws, "nextToken": snap["nextToken"]})["result"]["notes"]
    nid = other.call("note.create", {"workspaceId": ws, "title": "live", "content": "x"})["result"]["note"]["id"]
    other.call("note.update", {"workspaceId": ws, "noteId": nid, "content": "y"})
    other.call("note.delete", {"workspaceId": ws, "noteId": nid})
    deltas = [f["params"] for f in iter(lambda: sub.recv(1.0), None) if f.get("method") == "subscription.push"]
    slim = Conn(path)
    slim.call("note.subscribe", {"workspaceId": ws, "projection": "slim"})
    slim_snap = slim.recv(5)["params"]["snapshot"][0]
    cut = Conn(path)
    cut_id = cut.call("note.subscribe", {"workspaceId": ws, "maxContentBytes": 3})["result"]["subscriptionId"]
    cut.recv(5)
    nid2 = other.call("note.create", {"workspaceId": ws, "title": "cut", "content": "abcdef"})["result"]["note"]["id"]
    cut_row = cut.recv(5)["params"]["delta"]["added"][0]
    unsub = cut.call("note.unsubscribe", {"subscriptionId": cut_id})["result"]
    other.call("note.update", {"workspaceId": ws, "noteId": nid2, "content": "zz"})
    after_unsub = cut.recv(1.0)
    via_events = sub.call("events.unsubscribe", {"subscriptionId": sid})["result"]
    errs = Conn(path)
    bad = [emsg(errs.call("note.subscribe", params)) for params in (
        {}, {"workspaceId": ws, "projection": "x"}, {"workspaceId": ws, "limit": 1.5}, {"workspaceId": ws, "maxContentBytes": 0})]
    print(json.dumps({
        "ackFirst": first.get("id") == rid and sid.startswith("ws-sub-"),
        "snapshot": {"kind": snap["kind"], "seq": snap["seq"], "rows": len(snap["snapshot"]), "hasNext": snap["nextToken"] is not None},
        "pagedRest": len(rest),
        "deltas": [(d["seq"], d["kind"], sorted(d["delta"])[0]) for d in deltas],
        "removed": deltas[-1]["delta"].get("removedIds") == [nid] if deltas else False,
        "slimKeys": [k for k in ("content", "contentPreview", "contentLength") if k in slim_snap],
        "cutRow": {k: cut_row.get(k) for k in ("content", "contentTruncated", "contentBytes")},
        "unsubscribe": unsub, "afterUnsubscribe": after_unsub,
        "eventsUnsubscribeRemovesChannel": via_events,
        "errors": bad,
    }))


def main():
    path, cmd = sys.argv[1], sys.argv[2]
    if cmd == "flow":
        flow(path)
    elif cmd == "filters":
        filters(path)
    elif cmd == "unsubscribe":
        unsubscribe(path)
    elif cmd == "channel":
        channel(path)
    elif cmd == "restore":
        restore(path)
    elif cmd == "foreign":
        foreign(path)
    elif cmd == "reply-first":
        reply_first(path, float(sys.argv[3]))
    elif cmd == "call":  # call METHOD PARAMS on a fresh connection
        print(json.dumps(Conn(path).call(sys.argv[3], json.loads(sys.argv[4]))))
    else:
        sys.exit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
