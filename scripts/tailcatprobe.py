#!/usr/bin/env python3
"""The Tailcat tunnel sidecar (intentd tunnel.rs, server.tunnel.*) on a second daemon of the binary under test, with a
fake tailcat (INTENTD_TAILCAT_BIN: a script that logs its argv, writes a key on genkey, and on serve prints
{"listenAddr": "tc-<key>"} and sleeps). Enabling the tunnel without the WSS listener fails with the listener hint;
with the listener up the first start runs genkey --fixed-region on <data>/tunnel/tailcat.private.json, then serve
--json --key=... <wss-port>; the address shows in system.status, server.pairingInfo and pairing.getInfo (a
loopback-only listener pairs through tc= alone). A killed child is restarted on the same key and address; turning
the tunnel off kills it and drops the address. A self-hosted relay (a loopback DERP map whose one node answers
/derp/probe) gets its own key and --derpmap-url; an unreachable relay map fails the start. A restart with the tunnel
enabled brings the same address back. Args: binary, scratch dir."""
import http.server
import json
import re
import os
import signal
import socket
import stat
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

FAKE = """#!/bin/sh
echo "$*" >> "$TAILCAT_PROBE_LOG"
key=""
for a in "$@"; do case "$a" in --key=*) key="${a#--key=}" ;; esac; done
case "$1" in
  genkey) printf 'key%s' "$(cat "$TAILCAT_PROBE_SEQ" 2>/dev/null)" > "$key"; echo x >> "$TAILCAT_PROBE_SEQ" ;;
  serve) echo $$ > "$TAILCAT_PROBE_PID"; printf '{"listenAddr":"tc-%s"}\\n' "$(cat "$key")"; exec sleep 600 ;;
esac
"""


def relay_server():
    probes = []

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/derpmap":
                body = json.dumps({"Regions": {"900": {"RegionID": 900, "Nodes": [
                    {"Name": "stun", "STUNOnly": True, "HostName": "127.0.0.1", "DERPPort": 1},
                    {"Name": "r1", "IPv4": "127.0.0.1", "DERPPort": self.server.server_port, "InsecureForTests": True}]}}}).encode()
            else:
                probes.append(self.path)
                body = b""
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, probes


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    fake = os.path.join(scratch, "tailcat")
    with open(fake, "w") as f:
        f.write(FAKE)
    os.chmod(fake, stat.S_IRWXU)
    logf, pidf, seqf = (os.path.join(scratch, n) for n in ("argv.log", "serve.pid", "seq"))
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    env = dict(os.environ)
    for k in ("INTENTD_TCP_PORT", "INTENTD_TEST_INVITE_TC_ADDRESS", "INTENTD_PRIVATE_TEST_PROFILE"):
        env.pop(k, None)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_TAILCAT_BIN": fake, "TAILCAT_PROBE_LOG": logf, "TAILCAT_PROBE_PID": pidf, "TAILCAT_PROBE_SEQ": seqf,
                "INTENTD_TAILCAT_ADDRESS_TIMEOUT_MS": "5000"})
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    relay, probes = relay_server()
    dead = socket.socket()
    dead.bind(("127.0.0.1", 0))
    dead_port = dead.getsockname()[1]
    dead.close()
    proc, sock = start(binary, d, env, log)
    port = None

    def call(m, **p):
        r = Conn(sock).call(m, p)
        return r.get("result") if "result" in r else [r["error"]["code"], r["error"]["message"]]

    def tc():
        return call("system.status").get("tcAddress")

    def wait_for(pred, secs=10):
        end = time.time() + secs
        while time.time() < end:
            v = pred()
            if v:
                return v
            time.sleep(0.1)
        return None

    try:
        out["noListener"] = call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": True}])
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": False}])
        call("settings.update", changes=[{"path": "server.wsApi.enabled", "value": True}])
        port = call("server.pairingInfo")["port"]
        out["before"] = [tc(), "tcAddress" in call("server.pairingInfo")]
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": True}])
        info = call("server.pairingInfo")
        pair = call("pairing.getInfo")
        out["up"] = {"status": tc(), "pairingInfo": info.get("tcAddress"),
                     "getInfo": [pair.get("hosts"), pair.get("tcAddress"), pair.get("uri", "").split("&tc=")[-1]]}
        first_pid = int(open(pidf).read())
        os.kill(first_pid, signal.SIGKILL)
        gone = wait_for(lambda: tc() is None, 5)
        back = wait_for(lambda: tc(), 15)
        out["restarted"] = [bool(gone), back, int(open(pidf).read()) != first_pid]
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": False}])
        pid = int(open(pidf).read())
        time.sleep(0.5)
        try:
            os.kill(pid, 0)
            alive = True
        except ProcessLookupError:
            alive = False
        out["off"] = [tc(), alive]
        url = "http://127.0.0.1:%d/derpmap" % relay.server_port
        call("settings.update", changes=[{"path": "server.tunnel.derpUrl", "value": url}])
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": True}])
        out["relay"] = [tc(), probes[:1]]
        bad = "http://127.0.0.1:%d/derpmap" % dead_port
        r = call("settings.update", changes=[{"path": "server.tunnel.derpUrl", "value": bad}])
        out["badRelay"] = [r[0], r[1].split(": its map")[0].replace(str(dead_port), "DEAD")] if isinstance(r, list) else r
        call("settings.update", changes=[{"path": "server.tunnel.derpUrl", "value": ""}])
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": False}])
        call("settings.update", changes=[{"path": "server.tunnel.enabled", "value": True}])
        out["defaultAgain"] = tc()
    finally:
        stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    try:
        out["afterRestart"] = wait_for(lambda: tc(), 10)
    finally:
        stop(binary, d, proc)
    relay.shutdown()
    lines = [line.strip() for line in open(logf)]
    out["argv"] = sorted(set(lines))
    text = json.dumps(out).replace(d, "DATA").replace(str(relay.server_port), "RELAY")
    text = re.sub(r"tailcat-relay-[0-9a-f]{16}", "tailcat-relay-HASH", text)
    if port:
        text = text.replace('"%d' % port, '"PORT').replace(" %d" % port, " PORT")
    print(text)


if __name__ == "__main__":
    main()
