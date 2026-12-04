#!/usr/bin/env python3
"""/tunnel loopback port forwarding (intentd intent-transport tunnel.rs) against the WSS listener under test: the
upgrade gate (no token 401, a foreign origin 403), then binary mux frames [opcode][streamId u32 BE][payload]. A
loopback echo server in this probe answers OPEN with OPEN_OK and echoes DATA; client EOF half-closes the loopback
write, the echo's own EOF comes back, then the final CLOSE. A closed port is OPEN_ERR with the connect error; a
duplicate id is OPEN_ERR; client CLOSE is confirmed. A loopback sender of 1.5 MiB stops at the 1 MiB initial credit
until a CREDIT grant. A text frame, a zero CREDIT and a daemon-only opcode close the connection with 1002 and the
reason. Args: --port, --token, --fp (as wsprobe.py)."""
import json
import os
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from wsprobe import close_code, recv_frame, send_frame, upgrade  # noqa: E402
import argparse  # noqa: E402

BIG = 1536 * 1024


def frame(op, sid, payload=b""):
    return bytes([op]) + struct.pack(">I", sid) + payload


def serve(kind):
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)

    def handle(c):
        if kind == "echo":
            while True:
                b = c.recv(65536)
                if not b:
                    break
                c.sendall(b)
            c.shutdown(socket.SHUT_WR)
        else:
            c.sendall(b"x" * BIG)
            c.shutdown(socket.SHUT_WR)
            try:
                while c.recv(65536):
                    pass
            except OSError:
                pass
        c.close()

    def loop():
        while True:
            c, _ = srv.accept()
            threading.Thread(target=handle, args=(c,), daemon=True).start()

    threading.Thread(target=loop, daemon=True).start()
    return srv.getsockname()[1]


def mux(sock, timeout=10):
    """The next tunnel frame as [opcode, streamId, payload] within timeout seconds; pings are answered."""
    deadline = time.time() + timeout
    while True:
        left = deadline - time.time()
        if left <= 0:
            raise socket.timeout("no tunnel frame")
        sock.settimeout(left)
        op, payload = recv_frame(sock)
        if op == 0x9:
            send_frame(sock, 0xA, payload)
        elif op == 0x2:
            return [payload[0], struct.unpack(">I", payload[1:5])[0], payload[5:]]
        elif op == 0x8:
            return ["closed", close_code(payload), payload[2:].decode()]


def show(f):
    if f[0] == "closed":
        return f
    names = {1: "OPEN", 2: "OPEN_OK", 3: "OPEN_ERR", 4: "DATA", 5: "EOF", 6: "CLOSE"}
    out = [names.get(f[0], f[0]), f[1]]
    if f[0] in (3, 4):
        out.append(f[2].decode())
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--token")
    p.add_argument("--fp")
    p.add_argument("--insecure", action="store_true")
    args = p.parse_args()
    out = {}
    out["noToken"] = upgrade(args, token=None, path="/tunnel")[1]
    out["foreignOrigin"] = upgrade(args, origin="https://evil.example", path="/tunnel")[1]
    echo, big = serve("echo"), serve("big")
    closed = socket.socket()
    closed.bind(("127.0.0.1", 0))
    dead = closed.getsockname()[1]
    closed.close()

    sock, status = upgrade(args, path="/tunnel")
    out["upgrade"] = status
    send_frame(sock, 0x2, frame(1, 7, struct.pack(">H", echo)))
    flow = [show(mux(sock))]
    send_frame(sock, 0x2, frame(4, 7, b"hello tunnel"))
    flow.append(show(mux(sock)))
    send_frame(sock, 0x2, frame(5, 7))
    flow.append(show(mux(sock)))
    flow.append(show(mux(sock)))
    out["echo"] = flow
    send_frame(sock, 0x2, frame(1, 9, struct.pack(">H", dead)))
    err = show(mux(sock))
    out["refused"] = [err[0], err[1], err[2].replace(str(dead), "PORT")]
    send_frame(sock, 0x2, frame(1, 10, struct.pack(">H", echo)))
    opened = show(mux(sock))
    send_frame(sock, 0x2, frame(1, 10, struct.pack(">H", echo)))
    dup = show(mux(sock))
    send_frame(sock, 0x2, frame(6, 10))
    out["dupAndClose"] = [opened, dup, show(mux(sock))]

    # Credit: 1.5 MiB waits behind the 1 MiB initial window until a grant.
    send_frame(sock, 0x2, frame(1, 11, struct.pack(">H", big)))
    first = show(mux(sock))
    got = 0
    try:
        while True:
            f = mux(sock, timeout=1.5)
            if f[0] == 4:
                got += len(f[2])
    except socket.timeout:
        pass
    before = got
    send_frame(sock, 0x2, frame(7, 11, struct.pack(">I", 1024 * 1024)))
    tail = []
    while True:
        f = mux(sock)
        if f[0] == 4:
            got += len(f[2])
        else:
            tail.append(show(f))
            if f[0] == 5:
                send_frame(sock, 0x2, frame(5, 11))
            if f[0] == 6 or f[0] == "closed":
                break
    out["credit"] = {"open": first, "beforeGrant": before, "afterGrant": got, "tail": tail}

    send_frame(sock, 0x2, frame(2, 12))
    out["daemonOnly"] = show(mux(sock))
    for name, op, payload in (("text", 0x1, b"{}"), ("zeroCredit", 0x2, frame(7, 1, b"\0\0\0\0")),
                              ("short", 0x2, b"\x04\x00")):
        s, _ = upgrade(args, path="/tunnel")
        send_frame(s, op, payload)
        out[name] = show(mux(s))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
