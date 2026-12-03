#!/usr/bin/env python3
"""Stdlib-only WebSocket probe for scripts/e2e.sh. Pins the server certificate by SHA-256 fingerprint."""
import argparse
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import sys
import time


def connect(args):
    raw = socket.create_connection(("127.0.0.1", args.port), timeout=10)
    if args.insecure:
        return raw
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    sock = ctx.wrap_socket(raw, server_hostname="127.0.0.1")
    der = sock.getpeercert(binary_form=True)
    fp = ":".join(f"{b:02X}" for b in hashlib.sha256(der).digest())
    if args.fp and fp != args.fp:
        print(f"fingerprint mismatch: {fp}", file=sys.stderr)
        sys.exit(4)
    return sock


def upgrade(args, token="__default__", origin=None, path="/ws", query_token=False):
    token = args.token if token == "__default__" else token
    sock = connect(args)
    key = base64.b64encode(os.urandom(16)).decode()
    target = path + (f"?token={token}" if query_token and token else "")
    lines = [f"GET {target} HTTP/1.1", f"Host: 127.0.0.1:{args.port}", "Upgrade: websocket",
             "Connection: Upgrade", f"Sec-WebSocket-Key: {key}", "Sec-WebSocket-Version: 13"]
    if token and not query_token:
        lines.append(f"Authorization: Bearer {token}")
    if origin is not None:
        lines.append(f"Origin: {origin}")
    sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
    head = b""
    while b"\r\n\r\n" not in head:
        chunk = sock.recv(1)
        if not chunk:
            break
        head += chunk
    status = int(head.split(b" ", 2)[1]) if head else 0
    if status == 101:
        expect = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        if f"Sec-WebSocket-Accept: {expect}".encode() not in head:
            print("bad Sec-WebSocket-Accept", file=sys.stderr)
            sys.exit(5)
    return sock, status


def send_frame(sock, opcode, payload, fin=True):
    mask = os.urandom(4)
    header = bytes([(0x80 if fin else 0) | opcode])
    n = len(payload)
    if n < 126:
        header += bytes([0x80 | n])
    elif n <= 0xFFFF:
        header += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        header += bytes([0x80 | 127]) + struct.pack(">Q", n)
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    sock.sendall(header + mask + masked)


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError
        buf += chunk
    return buf


def recv_frame(sock):
    b0, b1 = recv_exact(sock, 2)
    n = b1 & 0x7F
    if n == 126:
        n = struct.unpack(">H", recv_exact(sock, 2))[0]
    elif n == 127:
        n = struct.unpack(">Q", recv_exact(sock, 8))[0]
    return b0 & 0x0F, recv_exact(sock, n)


def close_code(payload):
    return struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--token")
    p.add_argument("--fp")
    p.add_argument("--insecure", action="store_true")
    p.add_argument("cmd")
    p.add_argument("rest", nargs="*")
    args = p.parse_args()

    if args.cmd == "status":  # status [none|query|bad] [origin] [path]
        mode = args.rest[0] if args.rest else "header"
        token = {"none": None, "bad": "0" * 64}.get(mode, args.token)
        origin = args.rest[1] if len(args.rest) > 1 and args.rest[1] != "-" else None
        path = args.rest[2] if len(args.rest) > 2 else "/ws"
        _, status = upgrade(args, token=token, origin=origin, path=path, query_token=(mode == "query"))
        print(status)
    elif args.cmd == "fingerprint":
        connect(args)
        print("pinned")
    elif args.cmd == "call":  # call METHOD [PARAMS]
        sock, status = upgrade(args)
        assert status == 101, status
        params = json.loads(args.rest[1]) if len(args.rest) > 1 else {}
        send_frame(sock, 0x1, json.dumps({"jsonrpc": "2.0", "id": 1, "method": args.rest[0], "params": params}).encode())
        while True:
            op, payload = recv_frame(sock)
            if op == 0x1:
                print(payload.decode())
                return
            if op == 0x8:
                print(f"closed {close_code(payload)}")
                return
    elif args.cmd == "subscribe":  # subscribe PARAMS COUNT: prints "ready", then COUNT event types
        sock, status = upgrade(args)
        assert status == 101, status
        send_frame(sock, 0x1, json.dumps({"jsonrpc": "2.0", "id": 1, "method": "events.subscribe",
                                          "params": json.loads(args.rest[0])}).encode())
        sock.settimeout(10)
        want, got = int(args.rest[1]), []
        try:
            while len(got) < want:
                op, payload = recv_frame(sock)
                if op == 0x9:
                    send_frame(sock, 0xA, payload)
                elif op == 0x1:
                    frame = json.loads(payload)
                    if frame.get("id") == 1:
                        print("ready " + frame["result"]["subscriptionId"], flush=True)
                    elif frame.get("method") == "events.event":
                        got.append(frame["params"]["event"]["type"])
        except socket.timeout:
            pass
        print("events " + ",".join(got))
    elif args.cmd == "fragmented":
        sock, _ = upgrade(args)
        msg = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "system.status"}).encode()
        send_frame(sock, 0x1, msg[:10], fin=False)
        send_frame(sock, 0x9, b"hi")
        send_frame(sock, 0x0, msg[10:20], fin=False)
        send_frame(sock, 0x0, msg[20:], fin=True)
        seen_pong = False
        while True:
            op, payload = recv_frame(sock)
            if op == 0xA:
                seen_pong = payload == b"hi"
            elif op == 0x1:
                print(("pong+" if seen_pong else "") + payload.decode())
                return
    elif args.cmd in ("oversize", "binary", "unmasked"):
        sock, _ = upgrade(args)
        if args.cmd == "oversize":
            n = int(args.rest[0])
            sock.sendall(bytes([0x81, 0x80 | 127]) + struct.pack(">Q", n) + b"\0\0\0\0")
        elif args.cmd == "binary":
            send_frame(sock, 0x2, b"\x01\x02")
        else:
            sock.sendall(bytes([0x81, 0x02]) + b"{}")
        try:
            while True:
                op, payload = recv_frame(sock)
                if op == 0x8:
                    print(f"closed {close_code(payload)}")
                    return
        except (EOFError, ConnectionError, ssl.SSLError):
            print("closed without frame")
    elif args.cmd == "idle":  # never answers pings; reports when the server drops us
        sock, _ = upgrade(args)
        sock.settimeout(float(args.rest[0]) if args.rest else 10)
        start, pings = time.time(), 0
        try:
            while True:
                op, _ = recv_frame(sock)
                if op == 0x9:
                    pings += 1
        except (EOFError, ConnectionError, ssl.SSLError):
            print(f"dropped after {pings} pings")
        except socket.timeout:
            print(f"still open after {time.time() - start:.1f}s")
    elif args.cmd == "await-close":  # holds a connection until the server closes it
        sock, _ = upgrade(args)
        sock.settimeout(30)
        print("ready", flush=True)
        try:
            while True:
                op, payload = recv_frame(sock)
                if op == 0x9:
                    send_frame(sock, 0xA, payload)
                elif op == 0x8:
                    print(f"closed {close_code(payload)}")
                    return
        except (EOFError, ConnectionError, ssl.SSLError):
            print("closed without frame")
    else:
        sys.exit(f"unknown command {args.cmd}")


if __name__ == "__main__":
    main()
