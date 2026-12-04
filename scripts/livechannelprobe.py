#!/usr/bin/env python3
"""The workspace and agent collection channels (§6.9): workspace.subscribe pushes the lite
first page (no agentSummary) with nextToken, then added / updated / removedIds deltas from
list-row re-reads (an archived workspace stays as updated); a bare agent.subscribe
{ workspaceId } pushes the agent.list rows, then deltas; the eventTypes alias and the
workspaceId-bearing agent.unsubscribe keep their router behavior. Args: sock."""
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
    rid = conn.send(method, params)
    while True:
        f = conn.recv(5)
        if f is None:
            raise SystemExit(f"no reply to {method}")
        if f.get("method") == "subscription.push":
            sink.append(f["params"])
        elif f.get("id") == rid:
            return f


def drain(conn, sink, timeout):
    end = time.time() + timeout
    while time.time() < end:
        f = conn.recv(0.2)
        if f is not None and f.get("method") == "subscription.push":
            sink.append(f["params"])


def main():
    path = sys.argv[1]
    plain = Conn(path)
    call = lambda m, **p: res(plain.call(m, p))
    out = {}
    ws_conn, ws_pushes = Conn(path), []
    retired_conn, retired_pushes = Conn(path), []
    out["errors"] = [res(keep(ws_conn, ws_pushes, "workspace.subscribe", {"includeRetired": 5})),
                     res(keep(ws_conn, ws_pushes, "agent.subscribe", {})),
                     res(keep(ws_conn, ws_pushes, "workspace.unsubscribe", {}))]
    ack = res(keep(ws_conn, ws_pushes, "workspace.subscribe", {}))
    keep(retired_conn, retired_pushes, "workspace.subscribe", {"includeRetired": True})
    drain(ws_conn, ws_pushes, 0.8)
    drain(retired_conn, retired_pushes, 0.3)
    snap = ws_pushes[0] if ws_pushes else {}
    rows = snap.get("snapshot") or []
    out["snapshot"] = [sorted(ack), snap.get("kind"), snap.get("seq"), "nextToken" in snap,
                       isinstance(rows, list), any("agentSummary" in r for r in rows)]
    ws_pushes.clear()
    retired_pushes.clear()
    w = call("workspace.create", title="Channel probe")["workspace"]["id"]
    agent_conn, agent_pushes = Conn(path), []
    keep(agent_conn, agent_pushes, "agent.subscribe", {"workspaceId": w})
    drain(agent_conn, agent_pushes, 0.5)
    agent = call("agent.create", workspaceId=w, provider="mock", name="Channel agent")["agent"]["id"]
    call("agent.rename", agentId=agent, workspaceId=w, name="Renamed agent")
    call("agent.delete", agentId=agent, workspaceId=w)
    call("workspace.update", workspaceId=w, title="Channel probe 2")
    # Deltas re-read the list row when they are written (as intentd does); let the update's delta go
    # out before the archive, so it cannot already read the archived row.
    drain(ws_conn, ws_pushes, 0.3)
    drain(retired_conn, retired_pushes, 0.3)
    call("workspace.archive", workspaceId=w)
    drain(ws_conn, ws_pushes, 1.5)
    drain(retired_conn, retired_pushes, 0.5)
    drain(agent_conn, agent_pushes, 0.5)

    def shape(pushes, key):
        rows = []
        for p in pushes:
            if p["kind"] == "snapshot":
                rows.append(["snapshot", p["seq"], [r.get(key) for r in p.get("snapshot") or []]])
                continue
            d = p["delta"]
            mine = {k: [r.get(key) if isinstance(r, dict) else r for r in v] for k, v in d.items()}
            if any(w in vals or agent in vals for vals in mine.values()):
                rows.append([p["kind"], {k: [x == w or x == agent for x in v] for k, v in mine.items()},
                             [r.get("status") or r.get("name") for v in d.values() for r in v if isinstance(r, dict)]])
        return rows

    out["workspace"] = shape(ws_pushes, "id")
    out["withRetired"] = shape(retired_pushes, "id")
    out["agent"] = shape(agent_pushes, "id")
    alias = res(keep(agent_conn, agent_pushes, "agent.subscribe", {"workspaceId": w, "eventTypes": ["agent:idle"]}))
    out["alias"] = sorted(alias) if isinstance(alias, dict) else alias
    sid = None
    for p in agent_pushes:
        sid = p["subscriptionId"]
    out["unsubscribe"] = [res(keep(agent_conn, agent_pushes, "agent.unsubscribe", {"subscriptionId": sid})),
                          res(keep(agent_conn, agent_pushes, "agent.unsubscribe", {"subscriptionId": sid})),
                          res(keep(ws_conn, ws_pushes, "workspace.unsubscribe", {"subscriptionId": ws_pushes[0]["subscriptionId"]}))]
    print(json.dumps(out).replace(w, "WS").replace(agent, "AGENT"))


if __name__ == "__main__":
    main()
