#!/usr/bin/env python3
"""host.execStream / .write / .cancel (PROTOCOL §5.14): the requestId comes back at once, stdout
and stderr stream as base64 host:exec:stdout / host:exec:stderr chunks, the stored host:exec:exit
ends the stream; stdin is fed by the initial stdin and by writes, eof closes it; a live requestId
cannot be reused; a timeout and a cancel reap the child (no exitCode); param errors match
host.exec's. Args: sock."""
import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def res(r):
    return [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]


def collect(sub, rid, timeout=10):
    out, err, exit_ = b"", b"", None
    end = time.time() + timeout
    while time.time() < end and exit_ is None:
        for e in sub.events(0.2):
            ev = e["event"]
            if ev["data"].get("requestId") != rid:
                continue
            if ev["type"] == "host:exec:stdout":
                out += base64.b64decode(ev["data"]["chunk"])
            elif ev["type"] == "host:exec:stderr":
                err += base64.b64decode(ev["data"]["chunk"])
            elif ev["type"] == "host:exec:exit":
                exit_ = ev["data"]
    return [out.decode(), err.decode(), exit_]


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["host:exec:*"]})
    call = lambda m, **p: res(c.call(m, p))
    out = {}
    out["errors"] = [
        call("host.execStream"),
        call("host.execStream", command="cat", stdin="a", stdinBase64="YQ=="),
        call("host.execStream", command="cat", stdin=5),
        call("host.execStream", command="cat", stdinBase64="!!"),
        call("host.execStream.write", stdin="x"),
        call("host.execStream.write", requestId="no-such-stream", stdin="x"),
        call("host.execStream.cancel"),
        call("host.execStream.cancel", requestId="no-such-stream"),
    ]
    started = call("host.execStream", command="cat", requestId="xs-cat", stdin="hello\n")
    dup = call("host.execStream", command="cat", requestId="xs-cat")
    w1 = call("host.execStream.write", requestId="xs-cat", stdinBase64=base64.b64encode(b"more\n").decode())
    w2 = call("host.execStream.write", requestId="xs-cat", eof=True)
    out["cat"] = [started, dup, w1, w2, collect(sub, "xs-cat"),
                  call("host.execStream.write", requestId="xs-cat", stdin="late")]
    sh = call("host.execStream", command="sh", args=["-c", "echo out; echo err >&2; exit 3"])
    out["exit3"] = [sorted(sh), sh["requestId"].startswith("hexec-"), collect(sub, sh["requestId"])]
    t = call("host.execStream", command="sleep", args=["30"], requestId="xs-timeout", timeoutMs=300)
    out["timeout"] = [t, collect(sub, "xs-timeout")]
    k = call("host.execStream", command="sleep", args=["30"], requestId="xs-cancel")
    time.sleep(0.3)
    out["cancel"] = [k, call("host.execStream.cancel", requestId="xs-cancel"), collect(sub, "xs-cancel")]
    print(json.dumps(out).replace(sh["requestId"], "HEXEC"))


if __name__ == "__main__":
    main()
