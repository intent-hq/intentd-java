#!/usr/bin/env python3
"""Guest connection caps (intentd intent-transport ws.rs GuestRegistry, sharing.maxGuestConnections and
sharing.maxConnectionsPerGuest) on a second daemon with a loopback GitHub stub (never api.github.com). Two accounts
join a reusable workspace invitation by the gist proof (redeemprobe's helpers). With a per-guest cap of 2 and a
listener cap of 3: a guest's third /ws upgrade is 503 with Retry-After 30 and no 101; a second guest takes the last
listener seat, then is refused too; /health counts the guest connections; the owner token is never counted. A
closed connection gives its seats back; a cap change applies to the next upgrade (0 = unlimited). Args: binary,
scratch dir."""
import json
import os
import sys
import threading
import time
import urllib.request
import ssl
from http.server import ThreadingHTTPServer
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from redeemprobe import GISTS, REFILL, Invite, Stub, gist, res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402
from wsprobe import connect  # noqa: E402


def head(port, token):
    """The upgrade response's status and Retry-After header; the socket stays open on a 101."""
    args = SimpleNamespace(port=port, insecure=False, fp=None, token=token)
    sock = connect(args)
    sock.sendall(("GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
                  f"Authorization: Bearer {token}\r\n\r\n").encode())
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = sock.recv(1)
        if not chunk:
            break
        data += chunk
    lines = data.decode().split("\r\n")
    status = int(lines[0].split(" ")[1]) if lines[0] else 0
    retry = next((l.split(":", 1)[1].strip() for l in lines if l.lower().startswith("retry-after:")), None)
    return sock, [status, retry]


def health(port):
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return json.loads(urllib.request.urlopen(f"https://127.0.0.1:{port}/health", context=ctx, timeout=10).read())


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
                "GITHUB_TOKEN": "guestcap-fake-token", "INTENTD_DISABLE_GH_CREDENTIALS": "1",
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
        call("settings.update", changes=[{"path": "sharing.maxConnectionsPerGuest", "value": 2},
                                         {"path": "sharing.maxGuestConnections", "value": 3}])
        port = call("system.status")["port"]
        owner = call("server.pairingInfo")["token"]
        ws = call("workspace.create", title="Capped")["workspace"]["id"]
        reusable = call("workspace.invite.create", workspaceId=ws)
        opn = lambda **p: {"inviteId": reusable["invite"]["id"], "secret": reusable["secret"], **p}
        inv = Invite(port)
        tokens = []
        for login in ("guest-one", "guest-two"):
            inv.idle(REFILL)
            ch = inv.call("invite.challenge", **opn())
            GISTS["g" + login.replace("-", "")] = gist(login, ch["nonce"])
            inv.idle(REFILL)
            joined = inv.call("invite.prove", **opn(nonce=ch["nonce"], login=login, proofId="g" + login.replace("-", "")))
            tokens.append(joined["token"] if isinstance(joined, dict) else None)
        out["joined"] = [t is not None for t in tokens]
        one, two = tokens
        rows = []
        for _ in range(3):
            s, h = head(port, one)
            held.append(s)
            rows.append(h)
        out["perGuest"] = rows
        s, h = head(port, two)
        held.append(s)
        out["lastSeat"] = h
        s, h = head(port, two)
        held.append(s)
        out["listenerFull"] = h
        owners = []
        for _ in range(3):
            s, h = head(port, owner)
            held.append(s)
            owners.append(h[0])
        out["ownerUncounted"] = owners
        out["health"] = health(port)["guestConnections"]
        held[0].close()
        deadline = time.time() + 10
        while time.time() < deadline and health(port)["guestConnections"] != 2:
            time.sleep(0.2)
        s, h = head(port, two)
        held.append(s)
        out["seatReturned"] = h
        call("settings.update", changes=[{"path": "sharing.maxGuestConnections", "value": 0},
                                         {"path": "sharing.maxConnectionsPerGuest", "value": 0}])
        rows = []
        for _ in range(3):
            s, h = head(port, two)
            held.append(s)
            rows.append(h[0])
        out["unlimited"] = rows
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
