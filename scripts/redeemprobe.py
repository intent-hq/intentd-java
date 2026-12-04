#!/usr/bin/env python3
"""Invitation redemption on the unauthenticated /invite endpoint of a second daemon (a loopback
GitHub stub, never api.github.com; the Java-only tunnel-address seam makes links): only the four
redemption methods are served; invite.inspect / challenge / prove / accept with their refusals;
the gist identity proof joins a pinned and a reusable workspace invitation and a host invitation;
a rejoin with the issued credential; the listener-wide throttle (a burst of 8). Then the owner's
view: principal.list, workspace.members.*, host.members.*. Args: binary, scratch dir."""
import datetime
import json
import os
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402
from wsprobe import recv_frame, send_frame, upgrade  # noqa: E402

USERS = {"guest-one": {"login": "Guest-One", "id": 501, "name": "Guest One", "avatar_url": "https://a/1"},
         "guest-two": {"login": "guest-two", "id": 502, "name": None, "avatar_url": None}}
GISTS = {}


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/user":
            return self.reply(200, {"login": "owner", "id": 1})
        if self.path.startswith("/users/"):
            user = USERS.get(self.path[len("/users/"):].lower())
            return self.reply(200, user) if user else self.reply(404, {"message": "Not Found"})
        if self.path.startswith("/gists/"):
            gist = GISTS.get(self.path[len("/gists/"):])
            return self.reply(200, gist) if gist else self.reply(404, {"message": "Not Found"})
        return self.reply(404, {"message": "Not Found"})


def gist(owner, first_line):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"owner": {"login": owner}, "created_at": now,
            "files": {"intent-join-proof.txt": {"content": first_line + "\nIntent identity proof\n"}}}


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


class Guest:
    """A credentialed /ws connection: requests with their replies, notifications kept."""

    def __init__(self, port, token):
        self.args = SimpleNamespace(port=port, insecure=False, fp=None, token=token)
        self.sock, self.status = upgrade(self.args)
        self.n = 0
        self.events = []
        self.pushes = []
        self.closed = None

    def call(self, method, **params):
        self.n += 1
        self.sock.settimeout(30)
        send_frame(self.sock, 1, json.dumps({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params}).encode())
        while True:
            op, payload = recv_frame(self.sock)
            if op == 9:
                send_frame(self.sock, 10, payload)
                continue
            if op == 8:
                self.closed = [int.from_bytes(payload[:2], "big"), payload[2:].decode()]
                return ["closed"]
            if op != 1:
                continue
            frame = json.loads(payload)
            if frame.get("id") == self.n:
                return res(frame)
            if frame.get("method") == "events.event":
                self.events.append(frame["params"]["event"])
            if frame.get("method") == "subscription.push":
                self.pushes.append(frame["params"])

    def drain(self, seconds):
        end = time.time() + seconds
        while time.time() < end:
            self.sock.settimeout(max(0.05, end - time.time()))
            try:
                op, payload = recv_frame(self.sock)
            except (OSError, EOFError):
                if self.closed is not None or time.time() >= end:
                    return
                continue
            if op == 9:
                send_frame(self.sock, 10, payload)
                continue
            if op == 8:
                self.closed = [int.from_bytes(payload[:2], "big"), payload[2:].decode()]
                return
            if op == 1:
                frame = json.loads(payload)
                if frame.get("method") == "events.event":
                    self.events.append(frame["params"]["event"])
                if frame.get("method") == "subscription.push":
                    self.pushes.append(frame["params"])


class Invite:
    """One /invite WebSocket: a request, then its reply."""

    def __init__(self, port):
        self.args = SimpleNamespace(port=port, insecure=False, fp=None, token=None)
        self.sock, self.status = upgrade(self.args, token=None, path="/invite")
        self.n = 0

    def raw(self, text):
        self.sock.settimeout(30)
        send_frame(self.sock, 1, text.encode())
        while True:
            op, payload = recv_frame(self.sock)
            if op == 9:
                send_frame(self.sock, 10, payload)
            if op == 1:
                return json.loads(payload)

    def idle(self, seconds):
        """Wait, answering the daemon's heartbeat pings."""
        end = time.time() + seconds
        while time.time() < end:
            self.sock.settimeout(max(0.05, end - time.time()))
            try:
                op, payload = recv_frame(self.sock)
            except (OSError, EOFError):
                continue
            if op == 9:
                send_frame(self.sock, 10, payload)

    def call(self, method, **params):
        self.n += 1
        return res(self.raw(json.dumps({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params})))


# The /invite start throttle refills one token per INTENTD_TEST_INVITE_REFILL_MS (5 s without it); wait one refill.
REFILL = int(os.environ.get("INTENTD_TEST_INVITE_REFILL_MS", "5000")) / 1000 + 0.2


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    stub = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=stub.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % stub.server_address[1]
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "INTENTD_TCP_PORT": "0",
                "INTENTD_GITHUB_API_BASE_URI": base, "INTENTD_GITHUB_LOGIN_BASE_URI": base,
                "GITHUB_TOKEN": "redeem-fake-token", "INTENTD_DISABLE_GH_CREDENTIALS": "1",
                "INTENTD_TEST_INVITE_TC_ADDRESS": "tc.example:443"})
    env.pop("GH_TOKEN", None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        call("settings.update", changes=[{"path": "server.wsApi.enabled", "value": True}])
        call("settings.update", changes=[{"path": "sharing.machineName", "value": " Studio "}])
        port = call("system.status")["port"]
        ids["ME"] = call("principal.me")["id"]
        ws = call("workspace.create", title="Shared work")["workspace"]["id"]
        ids["WS"] = ws
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["workspace:updated", "host:members-changed", "host:invites-changed"]})
        pinned = call("workspace.invite.create", workspaceId=ws, pinLogin="guest-one", pinProvider="github")
        reusable = call("workspace.invite.create", workspaceId=ws)
        host = call("host.invite.create", pinLogin="guest-one", pinProvider="github")
        for k, v in (("PINNED", pinned), ("OPEN", reusable), ("HOSTINV", host)):
            ids[k] = v["invite"]["id"]
            ids[k + "_SECRET"] = v["secret"]
        inv = Invite(port)
        out["upgrade"] = inv.status
        out["endpointOnly"] = [inv.call("workspace.list"), inv.call("workspace.invite.create", workspaceId=ws),
                               inv.raw("{not json")]
        pin = lambda **p: {"inviteId": ids["PINNED"], "secret": ids["PINNED_SECRET"], **p}
        out["inspect"] = [inv.call("invite.inspect", inviteId=ids["PINNED"]),
                          inv.call("invite.inspect", inviteId=ids["PINNED"], secret="wrong"),
                          inv.call("invite.inspect", **pin(scope="host")),
                          inv.call("invite.inspect", **pin(scope="bogus")),
                          inv.call("invite.inspect", **pin())]
        ch = inv.call("invite.challenge", **pin())
        out["challenge"] = sorted(ch) if isinstance(ch, dict) else ch
        out["proveErrors"] = [inv.call("invite.prove", **pin(nonce="x", login="bad login", gistId="g1")),
                              inv.call("invite.prove", **pin(nonce="x", login="guest-one", gistId="g1", proofId="g1"))]
        out["throttled"] = inv.call("invite.inspect", **pin())
        inv.idle(REFILL)
        GISTS["g1"] = gist("Guest-One", "not the nonce")
        out["wrongNonceLine"] = inv.call("invite.prove", **pin(nonce=ch["nonce"], login="guest-one", gistId="g1"))
        inv.idle(REFILL)
        out["spentNonce"] = inv.call("invite.prove", **pin(nonce=ch["nonce"], login="guest-one", gistId="g1"))
        inv.idle(REFILL)
        ch = inv.call("invite.challenge", **pin())
        GISTS["g2"] = gist("Guest-One", ch["nonce"])
        inv.idle(REFILL)
        joined = inv.call("invite.prove", **pin(nonce=ch["nonce"], login="guest-one", gistId="g2"))
        if isinstance(joined, dict):
            ids["GUEST1"] = joined["principalId"]
            ids["TOKEN1"] = joined["token"]
        out["joined"] = joined
        inv.idle(REFILL)
        out["pinnedAgain"] = inv.call("invite.inspect", **pin())
        opn = lambda **p: {"inviteId": ids["OPEN"], "secret": ids["OPEN_SECRET"], **p}
        inv.idle(REFILL)
        ch = inv.call("invite.challenge", **opn())
        GISTS["g3"] = gist("guest-two", ch["nonce"])
        inv.idle(REFILL)
        two = inv.call("invite.prove", **opn(nonce=ch["nonce"], login="guest-two", proofId="g3"))
        if isinstance(two, dict):
            ids["GUEST2"] = two["principalId"]
            ids["TOKEN2"] = two["token"]
        out["reusableJoin"] = two
        inv.idle(REFILL)
        out["accept"] = [inv.call("invite.accept", **opn(credential="nope"))]
        inv.idle(REFILL)
        out["accept"].append(inv.call("invite.accept", **opn(credential=ids.get("TOKEN2", "x"))))
        inv.idle(REFILL)
        hst = lambda **p: {"inviteId": ids["HOSTINV"], "secret": ids["HOSTINV_SECRET"], "scope": "host", **p}
        out["hostInspect"] = inv.call("invite.inspect", **hst())
        inv.idle(REFILL)
        out["hostAccept"] = inv.call("invite.accept", **hst(credential=ids.get("TOKEN1", "x")))
        out["owner"] = {
            "principals": call("principal.list"),
            "members": call("workspace.members.list", workspaceId=ws),
            "host": call("host.members.list"),
            "invites": [i["id"] for i in call("workspace.invite.list", workspaceId=ws)["invites"]],
            "hostInvites": call("host.invite.list"),
            "setRole": [call("workspace.members.setRole", workspaceId=ws, principalId=ids.get("GUEST2"), role="manager"),
                        call("workspace.members.setRole", workspaceId=ws, principalId=ids.get("GUEST1"), role="manager")],
            "remove": [call("workspace.members.remove", workspaceId=ws, principalId=ids.get("GUEST2")),
                       call("workspace.members.remove", workspaceId=ws, principalId=ids.get("GUEST1"))],
            "add": call("workspace.members.add", workspaceId=ws, principalId=ids.get("GUEST2")),
            "hostRemove": [call("host.members.remove", principalId=ids["ME"]),
                           call("host.members.remove", principalId=ids.get("GUEST1")),
                           call("host.members.remove", principalId=ids.get("GUEST1"))],
            "principalsAfter": call("principal.list"),
        }
        out["events"] = [[e["event"]["type"], e["event"]["data"]] for e in sub.events(0.5)]
        other = call("workspace.create", title="Owner only")["workspace"]["id"]
        ids["OTHER"] = other
        guest = Guest(port, ids.get("TOKEN2", "x"))
        g = {"upgrade": guest.status, "me": guest.call("principal.me")}
        g["list"] = [w["id"] for w in guest.call("workspace.list")["workspaces"]]
        g["unseen"] = [guest.call("workspace.get", workspaceId=other), guest.call("note.list", workspaceId=other)]
        g["forbidden"] = [guest.call("settings.get"), guest.call("host.exec", command="true"),
                          guest.call("principal.list"), guest.call("no.such.method")]
        g["seen"] = len(guest.call("note.list", workspaceId=ws)["notes"]) >= 0
        g["subscribe"] = sorted(guest.call("events.subscribe", eventTypes=["note:created", "settings:changed"]))
        call("note.create", workspaceId=other, title="Private", content="x")
        call("note.create", workspaceId=ws, title="Shared note", content="y")
        call("settings.update", changes=[{"path": "sharing.machineName", "value": "Studio 2"}])
        guest.drain(1.0)
        g["events"] = [[e["type"], e["workspaceId"], e["data"].get("title")] for e in guest.events]
        guest.call("workspace.subscribe")
        guest.drain(1.0)
        g["channel"] = [[w["id"] for w in p.get("snapshot") or []] for p in guest.pushes if p.get("kind") == "snapshot"]
        info = guest.call("pairing.getSelfInfo")
        g["selfInfo"] = [sorted(info), info.get("token") == ids.get("TOKEN2"), info.get("principal", {}).get("id"),
                         info.get("uri", "").startswith("intent://pair?v=1&host=")] if isinstance(info, dict) else info
        g["selfInfoParams"] = guest.call("pairing.getSelfInfo", extra=1)
        owner_ws = Guest(port, call("server.pairingInfo")["token"])
        own = owner_ws.call("pairing.getSelfInfo")
        g["ownerSelfInfo"] = [own.get("principal", {}).get("hostRole"), own.get("token") == call("server.pairingInfo")["token"]] if isinstance(own, dict) else own
        g["revokeSelf"] = guest.call("principal.revokeSelf")
        guest.drain(2.0)
        g["closed"] = guest.closed
        g["reconnect"] = [Guest(port, ids.get("TOKEN2", "x")).status, Guest(port, ids.get("TOKEN1", "x")).status,
                          Guest(port, "not-a-token").status]
        g["members"] = [m["principalId"] for m in call("workspace.members.list", workspaceId=ws)["members"]]
        out["guest"] = g
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1] or "")):
        if v:
            text = text.replace(v, k)
    host_name = os.uname().nodename
    text = text.replace('"%s"' % host_name, '"HOST"')
    text = re.sub(r'"(createdAt|expiresAt|addedAt|nonceExpiresAt|revision)": ("[^"]*"|\d+)', r'"\1": "T"', text)
    print(text)


if __name__ == "__main__":
    main()
