#!/usr/bin/env python3
"""Qualified review monitoring stays gated (PROTOCOL methods/pr.md "Planned qualified review monitoring (not yet
advertised)", client.hello "qualified monitor attachment"; intentd intent-transport conn.rs / client.rs): client.hello
does not advertise server.capabilities.reviewMonitoring, and a hello that asks for a connectionRole (a monitor
attachment) is refused with -32602 since production admits none. Args: sock, scratch dir."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock = sys.argv[1]
    hello = Conn(sock).call("client.hello", {"clientId": "review-gate-probe", "name": "probe"})
    caps = ((hello.get("result") or {}).get("server") or {}).get("capabilities") or {}
    out = {"advertised": "reviewMonitoring" in caps}
    for role in ("review-monitor", "other", None):
        r = Conn(sock).call("client.hello", {"clientId": "review-gate-probe", "connectionRole": role,
                                             "capabilities": {"reviewMonitoring": 1}})
        e = r.get("error") or {}
        out[str(role)] = [e.get("code"), e.get("message")]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
