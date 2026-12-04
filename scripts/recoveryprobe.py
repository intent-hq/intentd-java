#!/usr/bin/env python3
"""Event-stream recovery (eventStreamRecovery: 1): events.subscribe lossRecovery is exactly 1
(the ack echoes it; an empty workspaceId is refused for opted-in leases); events.fence needs
1-64 distinct live lossRecovery lease ids of this connection and answers behind the events
already published to the connection; otherwise the generic -32602. Args: sock."""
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


def main():
    path = sys.argv[1]
    plain = Conn(path)
    ws = res(plain.call("workspace.create", {"title": "Recovery"}))["workspace"]["id"]
    s = Conn(path)
    sub = lambda **p: res(s.call("events.subscribe", {"eventTypes": ["note:*"], **p}))
    out = {"errors": [sub(lossRecovery=2), sub(lossRecovery=True), sub(lossRecovery="1"), sub(lossRecovery=None),
                      sub(lossRecovery=1, workspaceId="")]}
    leg = sub(workspaceId="")
    rec = sub(lossRecovery=1, workspaceId=ws)
    glob = sub(lossRecovery=1)
    out["acks"] = [sorted(leg), rec.get("lossRecovery"), sorted(glob)]
    fence = lambda ids: res(s.call("events.fence", {"subscriptionIds": ids}))
    out["fenceErrors"] = [fence([]), fence([leg["subscriptionId"]]), fence([rec["subscriptionId"]] * 2),
                          fence(["nope"]), fence(["x"] * 65), fence([5]), res(s.call("events.fence", {}))]
    note = res(plain.call("note.create", {"workspaceId": ws, "title": "Fenced", "content": "x"}))["note"]["id"]
    rid = s.send("events.fence", {"subscriptionIds": [rec["subscriptionId"], glob["subscriptionId"]]})
    frames = []
    end = time.time() + 3
    while time.time() < end:
        f = s.recv(0.3)
        if f is None:
            continue
        if f.get("method") == "events.event":
            frames.append(["event", f["params"]["event"]["type"], f["params"]["subscriptionId"] == rec["subscriptionId"]])
        elif f.get("id") == rid:
            frames.append(["fence", f.get("result", {}).get("subscriptionIds") == [rec["subscriptionId"], glob["subscriptionId"]]])
            break
    out["order"] = frames
    print(json.dumps(out).replace(ws, "WS").replace(note, "NOTE"))


if __name__ == "__main__":
    main()
