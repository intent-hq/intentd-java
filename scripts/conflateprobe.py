#!/usr/bin/env python3
"""Lossless egress conflation under backpressure (intentd intent-transport conflate.rs) on a second daemon of the
binary under test: a subscriber that stops reading while a terminal prints a large known output, then reads
everything, gets every output byte in order with no events.lost barrier, in fewer terminal:data frames than a
reader that keeps up, and the merged frames keep contiguous offsets. Args: binary, scratch dir."""
import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

LINES = 60000


def collect(conn, term, quiet=3.0, limit=180):
    data = bytearray()
    frames = 0
    lost = 0
    contiguous = True
    last_end = None
    end = time.time() + limit
    while time.time() < end:
        f = conn.recv(quiet)
        if f is None:
            break
        if f.get("method") == "events.lost":
            lost += 1
            continue
        ev = (f.get("params") or {}).get("event") or {}
        if ev.get("type") != "terminal:data" or ev["data"].get("terminalId") != term:
            continue
        d = ev["data"]
        frames += 1
        if last_end is not None and d.get("startOffset") != last_end:
            contiguous = False
        last_end = d.get("endOffset")
        data += base64.b64decode(d["chunk"])
    return bytes(data), frames, lost, contiguous


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0"})
    env.pop("INTENTD_TCP_PORT", None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        ws = call("workspace.create", title="Conflate")["workspace"]["id"]
        cmd = "seq 1 %d; sleep 30" % LINES
        expected = "".join("%d\r\n" % i for i in range(1, LINES + 1)).encode()

        def run(slow):
            reader = Conn(sock)
            reader.call("events.subscribe", {"eventTypes": ["terminal:data"], "workspaceId": ws, "lossRecovery": 1})
            r = call("terminal.create", workspaceId=ws, command="/bin/sh", cols=200, rows=50)
            if not isinstance(r, dict):
                raise SystemExit(json.dumps({"create": r}))
            term = r["terminalId"]
            call("terminal.write", terminalId=term, data=base64.b64encode((cmd + "\n").encode()).decode())
            if slow:
                time.sleep(8)  # stop reading while the output is produced
            data, frames, lost, contiguous = collect(reader, term)
            call("terminal.close", workspaceId=ws, terminalId=term)
            return data, frames, lost, contiguous

        fast = run(False)
        slow = run(True)
        out["fast"] = [fast[0].count(b"\n") >= LINES, fast[2]]
        out["slow"] = {"allBytes": expected in slow[0].replace(b"\x1b[?2004h", b""), "lost": slow[2], "contiguous": slow[3],
                       "fewerFrames": slow[1] < fast[1]}
        out["frames"] = [fast[1], slow[1]]
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
