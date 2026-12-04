#!/usr/bin/env python3
"""agent.workers.subscribe (PROTOCOL §5.5b): ack, the seq-0 snapshot, then one complete
snapshot per change of the selected agent's projection (other agents' changes are not pushed);
wire-id and not-found errors; at most 8 worker subscriptions per connection; deleting the agent
ends the stream and
the agent can no longer be subscribed. Args: sock."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def res(r):
    return [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]


def frames(conn, timeout, stop=None):
    out = []
    end = time.time() + timeout
    while time.time() < end:
        f = conn.recv(0.3)
        if f is None:
            continue
        out.append(f)
        if stop and stop(f):
            break
    return out


def push(f):
    p = f.get("params", {})
    snap = p.get("snapshot", {})
    return [p.get("kind"), p.get("seq"), snap.get("support"), snap.get("acpSessionId") is not None]


def main():
    c = Conn(sys.argv[1])
    call = lambda m, **p: res(c.call(m, p))
    ws = call("workspace.create", title="Workers sub")["workspace"]["id"]
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Subby")["agent"]["id"]
    other = call("agent.create", workspaceId=ws, provider="mock", name="Other")["agent"]["id"]
    out = {}
    s = Conn(sys.argv[1])
    out["errors"] = [res(s.call("agent.workers.subscribe", {})),
                     res(s.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": "\u0007"})),
                     res(s.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": "no-such-agent"}))]
    ack = res(s.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": agent}))
    sid = ack.get("subscriptionId") if isinstance(ack, dict) else None
    first = frames(s, 2, lambda f: f.get("method") == "subscription.push")
    out["ack"] = [sorted(ack) if isinstance(ack, dict) else ack, [push(f) for f in first],
                  all(f["params"]["subscriptionId"] == sid for f in first)]
    call("agent.sendMessage", agentId=other, workspaceId=ws, content="hello other")
    time.sleep(1.5)
    out["otherAgent"] = [push(f) for f in frames(s, 1) if f.get("method") == "subscription.push"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello subby")
    got = [push(f) for f in frames(s, 6) if f.get("method") == "subscription.push"]
    out["changes"] = got
    caps = [res(s.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": agent})) for _ in range(8)]
    out["capacity"] = [sum(1 for x in caps if isinstance(x, dict)), [x for x in caps if not isinstance(x, dict)]]
    frames(s, 1)
    out["unsubscribe"] = res(s.call("events.unsubscribe", {"subscriptionId": sid}))
    out["afterUnsubscribe"] = isinstance(res(s.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": agent})), dict)
    d = Conn(sys.argv[1])
    res(d.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": other}))
    frames(d, 1)
    call("agent.delete", agentId=other, workspaceId=ws)
    frames(d, 2)
    out["deleted"] = res(d.call("agent.workers.subscribe", {"workspaceId": ws, "agentId": other}))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
