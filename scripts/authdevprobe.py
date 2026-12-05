#!/usr/bin/env python3
"""Authenticated device roster (intentd client.list / client events, authenticatedDevices; shared-host-membership.md)
on a second daemon with a loopback GitHub stub (never api.github.com). A guest joins a workspace invitation by the gist
proof (redeemprobe's helpers) and connects over /ws with its own credential. The owner's client.list shows the guest's
device under the guest's principal with hostRole guest and its GitHub login; the owner's own device is hostRole
owner. The guest's client.list shows only its own principal's devices, and a client event of the owner's device does
not reach the guest while one of its own devices does. Args: binary, scratch dir."""
import json
import os
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from redeemprobe import GISTS, REFILL, Invite, Stub, gist, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402
from wsprobe import recv_frame, send_frame, upgrade  # noqa: E402


class Ws:
    def __init__(self, port, token):
        self.sock, self.status = upgrade(SimpleNamespace(port=port, insecure=False, fp=None, token=token), token)
        self.sock.settimeout(10)
        self.events = []
        self.n = 0

    def call(self, method, params):
        self.n += 1
        send_frame(self.sock, 1, json.dumps({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params}).encode())
        while True:
            op, payload = recv_frame(self.sock)
            if op == 9:
                send_frame(self.sock, 10, payload)
                continue
            if op != 1:
                continue
            msg = json.loads(payload)
            if msg.get("id") == self.n:
                return msg
            self.events.append(msg)

    def drain(self, seconds):
        self.sock.settimeout(0.3)
        deadline = time.time() + seconds
        while time.time() < deadline:
            try:
                op, payload = recv_frame(self.sock)
            except (TimeoutError, OSError):
                continue
            if op == 9:
                send_frame(self.sock, 10, payload)
            elif op == 1:
                self.events.append(json.loads(payload))
        self.sock.settimeout(10)


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    stub = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=stub.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % stub.server_address[1]
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"), "INTENTD_TCP_PORT": "0",
                "INTENTD_GITHUB_API_BASE_URI": base, "INTENTD_GITHUB_LOGIN_BASE_URI": base,
                "GITHUB_TOKEN": "authdev-fake-token", "INTENTD_DISABLE_GH_CREDENTIALS": "1",
                "INTENTD_TEST_INVITE_TC_ADDRESS": "tc.example:443"})
    env.pop("GH_TOKEN", None)
    log = open(os.path.join(scratch, "d.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    held = []
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        call("settings.update", changes=[{"path": "server.wsApi.enabled", "value": True}])
        port = call("system.status")["port"]
        ws = call("workspace.create", title="Devices")["workspace"]["id"]
        reusable = call("workspace.invite.create", workspaceId=ws)
        opn = lambda **p: {"inviteId": reusable["invite"]["id"], "secret": reusable["secret"], **p}
        inv = Invite(port)
        inv.idle(REFILL)
        ch = inv.call("invite.challenge", **opn())
        GISTS["gguestone"] = gist("guest-one", ch["nonce"])
        inv.idle(REFILL)
        joined = inv.call("invite.prove", **opn(nonce=ch["nonce"], login="guest-one", proofId="gguestone"))
        token = joined["token"] if isinstance(joined, dict) else None
        out["joined"] = joined if token is None else True
        if token is None:
            print(json.dumps(out))
            return
        owner = Conn(sock)
        owner.call("client.hello", {"clientId": "owner-desk", "name": "Owner Desk"})
        guest = Ws(port, token)
        held.append(guest.sock)
        hello = guest.call("client.hello", {"clientId": "guest-laptop", "name": "Guest Laptop"})
        guest.call("events.subscribe", {"eventTypes": ["client:connected", "client:disconnected", "client:updated"]})
        rows = res(owner.call("client.list", {}))["clients"]
        out["ownerView"] = sorted([r["clientId"], r.get("hostRole"), r.get("login")] for r in rows)
        out["guestView"] = [[r["clientId"], r.get("hostRole"), r.get("login")] for r in guest.call("client.list", {})["result"]["clients"]]
        guest.drain(0.5)
        guest.events.clear()
        other = Conn(sock)
        other.call("client.hello", {"clientId": "owner-phone", "name": "Owner Phone"})
        second = Ws(port, token)
        held.append(second.sock)
        second.call("client.hello", {"clientId": "guest-tablet", "name": "Guest Tablet"})
        guest.drain(1.5)
        seen = [(e.get("params") or {}).get("event", {}) for e in guest.events]
        # Connections only: an idle second socket may be closed by the heartbeat before the drain ends.
        out["guestEvents"] = sorted({(ev.get("type"), (ev.get("data") or {}).get("clientId")) for ev in seen
                                     if ev.get("type") == "client:connected"})
        out["hello"] = "result" in hello
    finally:
        for s in held:
            try:
                s.close()
            except OSError:
                pass
        stop(binary, d, proc)
        stub.shutdown()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
