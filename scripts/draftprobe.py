#!/usr/bin/env python3
"""Composer drafts (drafts.get / set / clear, §5.16): per-client storage keyed by workspace and
agent, attachments, the empty-draft delete, draft:changed events, a client minted on first
write, and the argument errors; principal.me; system.startupStatus. Args: sock, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    a = Conn(sys.argv[1])
    b = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["draft:changed"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    a.call("client.hello", {"clientId": "client-a", "name": "A"})
    key = {"workspaceId": "ws-draft", "agentId": "new-agent"}
    out = {
        "empty": res(a.call("drafts.get", key)),
        "set": sorted(res(a.call("drafts.set", {**key, "text": "half a thought"}))),
        "got": {k: v for k, v in res(a.call("drafts.get", key)).items() if k != "updatedAt"},
        "otherClient": res(b.call("drafts.get", key)),
        "withFiles": sorted(res(a.call("drafts.set", {**key, "text": "", "attachments": [{"name": "a.png"}]}))),
        "files": res(a.call("drafts.get", key)).get("attachments"),
        "emptyDeletes": res(a.call("drafts.set", {**key, "text": "", "attachments": []})),
        "afterDelete": res(a.call("drafts.get", key)),
        "minted": sorted(res(b.call("drafts.set", {**key, "text": "from b"}))),
        "bMinted": res(b.call("drafts.get", key)).get("text"),
        "clear": res(b.call("drafts.clear", key)),
        "afterClear": res(b.call("drafts.get", key)),
        "errors": [res(a.call("drafts.get", {"workspaceId": "ws-draft"})), res(a.call("drafts.set", key)),
                   res(a.call("drafts.set", {**key, "text": "x", "attachments": "nope"}))],
    }
    events = [e["event"]["data"] for e in sub.events(1.0)]
    out["events"] = [[e["agentId"], e["hasDraft"], e["clientId"] == "client-a"] for e in events]
    me = res(a.call("principal.me", {}))
    out["me"] = {k: (bool(v) if k == "id" else v) for k, v in me.items()}
    st = res(a.call("system.startupStatus", {}))
    out["startup"] = [list(st), st["phase"], st["startupStatus"], res(a.call("system.startupStatus", {"x": 1}))]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
