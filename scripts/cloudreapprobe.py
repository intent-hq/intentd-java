#!/usr/bin/env python3
"""The E2B reaper (nodes.md "Cloud machines": sandboxes no machine knows) with a fast test clock
(INTENTD_E2B_MINUTE_MS=500: a check every 5 s, a 7.5 s grace) against a loopback stand-in for the E2B API (nothing
reaches E2B). E2B lists sandboxes tagged with this backend's id: an old one no machine row knows is deleted; one that
started after the grace began (a clock ahead) is kept; the list asks for this backend's metadata and the running and
paused states. Args: binary, scratch dir."""
import json
import os
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

KEY = "e2b_reap_probe_key_0123456789abcdef"
state = {"listed": [], "deletes": [], "queries": []}


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path.endswith("/e2b-templates.json"):
            return self.reply(200, json.dumps({"sizes": ["2x4", "4x8"]}).encode())
        if self.headers.get("X-API-Key") != KEY:
            return self.reply(401, b'{"code":401}')
        q = urllib.parse.parse_qs(query)
        if "metadata" in q:
            state["queries"].append({k: v for k, v in q.items()})
            wanted = dict(urllib.parse.parse_qsl(q["metadata"][0]))
            rows = [s for s in state["listed"] if all(s["metadata"].get(k) == v for k, v in wanted.items())]
            return self.reply(200, json.dumps(rows).encode())
        self.reply(200, b"[]")

    def do_DELETE(self):
        if self.headers.get("X-API-Key") != KEY:
            return self.reply(401, b'{"code":401}')
        sid = self.path.split("?")[0].rsplit("/", 1)[-1]
        state["deletes"].append(sid)
        state["listed"] = [s for s in state["listed"] if s["sandboxID"] != sid]
        self.reply(204)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    server = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases", "INTENTD_E2B_MINUTE_MS": "500"})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        backend = call("remoteMachines.backendInfo")["backendId"]
        ahead = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))
        state["listed"] = [
            {"sandboxID": "sbxold", "templateID": "t", "state": "running", "startedAt": "2026-01-01T00:00:00Z",
             "metadata": {"intentBackendId": backend, "agentId": "agent-gone"}},
            {"sandboxID": "sbxnew", "templateID": "t", "state": "paused", "startedAt": ahead,
             "metadata": {"intentBackendId": backend, "agentId": "agent-new"}},
            {"sandboxID": "sbxother", "templateID": "t", "state": "running", "startedAt": "2026-01-01T00:00:00Z",
             "metadata": {"intentBackendId": "another-backend"}},
        ]
        call("cloudMachines.configure", apiKey=KEY)
        deadline = time.time() + 30
        while time.time() < deadline and "sbxold" not in state["deletes"]:
            time.sleep(0.3)
        time.sleep(1)
        out["deletes"] = sorted(state["deletes"])
        q = state["queries"][0] if state["queries"] else {}
        out["query"] = [dict(urllib.parse.parse_qsl(q.get("metadata", [""])[0])) == {"intentBackendId": backend}, q.get("state")]
        out["kept"] = sorted(s["sandboxID"] for s in state["listed"])
    finally:
        stop(binary, d, proc)
        server.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
