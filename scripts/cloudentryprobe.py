#!/usr/bin/env python3
"""Cloud machine entries, first slice (nodes.md "Cloud machine methods", E2B) against a loopback stand-in for the E2B
API and the release's template manifest (INTENTD_E2B_API_URL, INTENTD_E2B_MANIFEST_BASE_URL; nothing reaches E2B or
GitHub): configure needs a key, tests it with one read (a rejected key is key-rejected) and the size against the
published template sizes (template-missing), validateOnly saves nothing, a save emits cloudMachine:changed, apiKeyFrom
copies another entry's key, names are unique, list never returns a key, remove drops an entry, and pause / kill of an
unknown machine are not-found. Uses its own daemon. Args: binary, scratch dir."""
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

GOOD = "e2b_probe_good_key"
seen = []


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        seen.append([self.path.split("?")[0], self.headers.get("X-API-Key") == GOOD])
        if self.path.startswith("/v2/sandboxes"):
            if self.headers.get("X-API-Key") != GOOD:
                self.send_response(401)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            body = b"[]"
        elif self.path.endswith("/e2b-templates.json"):
            body = json.dumps({"project": "intent", "version": "x", "sizes": ["2x4", "4x8"]}).encode()
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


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
                "INTENTD_E2B_API_URL": base, "INTENTD_E2B_MANIFEST_BASE_URL": base + "/releases"})
    proc, sock = start(binary, d, env, log)
    out = {}
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["cloudMachine:changed"]})
        sub.events(0.2)
        strip = lambda p: {k: v for k, v in p.items() if k not in ("configuredAt", "checkedAt", "template")} if isinstance(p, dict) else p
        out["noKey"] = call("cloudMachines.configure")
        out["badKey"] = call("cloudMachines.configure", apiKey="e2b_wrong")
        out["otherProvider"] = call("cloudMachines.configure", provider="northflank", name="NF", apiKey=GOOD)
        checked = call("cloudMachines.configure", apiKey=GOOD, validateOnly=True)
        out["validateOnly"] = [strip(checked.get("provider")), call("cloudMachines.list")["providers"]]
        saved = call("cloudMachines.configure", apiKey=GOOD)["provider"]
        out["saved"] = [strip(saved), saved["template"].endswith("intent/intent-node-4x8:" + saved["template"].split(":")[-1]),
                        "configuredAt" in saved]
        out["event"] = [sorted(e["event"]["data"]) for e in sub.events(0.5)]
        out["sizeMissing"] = call("cloudMachines.configure", cloudMachineId="e2b", size="8x16")
        out["badSize"] = call("cloudMachines.configure", cloudMachineId="e2b", size="3x3")
        team = call("cloudMachines.configure", name="Team", apiKeyFrom="e2b", size="2x4", idlePauseMinutes=5)["provider"]
        out["team"] = [team["id"].startswith("e2b-"), team["name"], team["size"], team["idlePauseMinutes"]]
        out["duplicate"] = call("cloudMachines.configure", name="team", apiKey=GOOD)
        listed = call("cloudMachines.list")
        out["list"] = [[p["name"] for p in listed["providers"]], listed["machines"], GOOD not in json.dumps(listed)]
        out["remove"] = [call("cloudMachines.remove", cloudMachineId=team["id"]), [p["name"] for p in call("cloudMachines.list")["providers"]],
                         call("cloudMachines.remove", cloudMachineId="nope")]
        out["unknown"] = [call("cloudMachines.pause", machineId="m-1"), call("cloudMachines.kill", machineId="m-1")]
        out["stub"] = sorted({tuple(x) for x in seen})
    finally:
        stop(binary, d, proc)
        server.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
