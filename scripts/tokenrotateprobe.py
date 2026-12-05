#!/usr/bin/env python3
"""Owner token rotation closes what the old token admitted (intentd intent-transport auth.rs LegacyRotation, ws.rs
connection loop, tunnel.rs run_tunnel_connection) on a second daemon of the binary under test with its WSS listener
on. A /ws and a /tunnel connection admitted by the owner token are open; server.rotateToken (local socket) closes
both with 1008 "credential revoked". Afterwards the old token is refused (401) and the new one is admitted (101).
Args: binary, scratch dir."""
import argparse
import json
import os
import socket
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import daemon, res  # noqa: E402
from workersrestartprobe import stop  # noqa: E402
from wsprobe import close_code, recv_frame, send_frame, upgrade  # noqa: E402


def closed(sock, timeout=10):
    """The close frame's [code, reason] within timeout seconds (pings answered, other frames skipped)."""
    deadline = time.time() + timeout
    while True:
        left = deadline - time.time()
        if left <= 0:
            return "open"
        sock.settimeout(left)
        try:
            op, payload = recv_frame(sock)
        except socket.timeout:
            return "open"
        except (OSError, ValueError, IndexError):
            return "eof"
        if op == 0x9:
            try:
                send_frame(sock, 0xA, payload)
            except OSError:
                pass  # the server closed first: its close frame is still buffered
        elif op == 0x8:
            return [close_code(payload), payload[2:].decode()]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    d, _, proc, sock = daemon(binary, scratch, "d", log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        port = call("system.status")["port"]
        info = call("server.pairingInfo")
        args = argparse.Namespace(port=port, token=info["token"], fp=info["certFingerprint"], insecure=False)
        ws, s1 = upgrade(args, path="/ws")
        tunnel, s2 = upgrade(args, path="/tunnel")
        out["admitted"] = [s1, s2]
        out["beforeRotate"] = [closed(ws, 0.2), closed(tunnel, 0.2)]
        fresh = call("server.rotateToken")["token"]
        out["rotated"] = fresh != args.token
        out["closed"] = {"ws": closed(ws), "tunnel": closed(tunnel)}
        out["oldToken"] = [upgrade(args, path="/ws")[1], upgrade(args, path="/tunnel")[1]]
        args.token = fresh
        out["newToken"] = [upgrade(args, path="/ws")[1], upgrade(args, path="/tunnel")[1]]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
