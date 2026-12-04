#!/usr/bin/env python3
"""debug.sampleStacks: the report header, clamped duration and frequency, counts, and the
param error. Args: sock."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    r = call("debug.sampleStacks", durationMs=5, frequencyHz=1000)
    out = {"clamped": [sorted(r), r["durationMs"], r["frequencyHz"], r["report"].startswith("intentd stack sample — "),
                       r["sampleCount"] >= 0, r["distinctStacks"] >= 0, "Hz, CPU-time sampling" in r["report"]],
           "errors": [call("debug.sampleStacks", durationMs="1")]}
    print(json.dumps(out))


if __name__ == "__main__":
    main()
