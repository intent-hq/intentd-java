#!/usr/bin/env python3
"""Multiplayer sharing, owner side, on a second daemon with a loopback GitHub stub (never
api.github.com): workspace.members.* / principal.list / principal.revokeSelf / host.members.* on
a host with only its owner; workspace.invite.create / list / revoke and host.invite.* with the
owner's forge check, GitHub pin resolution, the guest cap, and invite links (the first run has no
tunnel address, so links are tunnel-down; the second run has the Java-only tunnel-address seam).
Args: binary, scratch dir."""
import json
import os
import re
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

GH = {"log": [], "user": True, "search": []}
USERS = {"guest-one": {"login": "Guest-One", "id": 501, "name": "Guest One", "avatar_url": None}}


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
        auth = self.headers.get("Authorization")
        GH["log"].append([self.path, auth is not None])
        if self.path == "/user":
            if not GH["user"]:
                return self.reply(401, {"message": "Bad credentials"})
            return self.reply(200, {"login": "owner", "id": 1, "name": "Owner"})
        if self.path.startswith("/search/users?"):
            q = dict(urllib.parse.parse_qsl(self.path.split("?", 1)[1]))
            GH["search"].append(q)
            if q.get("q", "").startswith("deny"):
                return self.reply(403, {"message": "Requires authentication"})
            items = [{"login": "guest-one", "id": 501, "name": "Guest One", "avatar_url": None},
                     {"login": "guest-one", "id": 501}, {"login": "Not Valid!", "id": 9},
                     {"login": "guest-two", "id": 502, "avatar_url": "https://a/2"}]
            return self.reply(200, {"items": items})
        if self.path.startswith("/users/"):
            user = USERS.get(self.path[len("/users/"):])
            return self.reply(200, user) if user else self.reply(404, {"message": "Not Found"})
        return self.reply(404, {"message": "Not Found"})


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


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
                "GITHUB_TOKEN": "sharing-fake-token", "INTENTD_DISABLE_GH_CREDENTIALS": "1"})
    for k in ("GH_TOKEN", "INTENTD_TEST_INVITE_TC_ADDRESS"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        ws = call("workspace.create", title="Shared")["workspace"]["id"]
        ids["WS"] = ws
        me = call("principal.me")["id"]
        ids["ME"] = me
        out["paramErrors"] = [call("workspace.members.list"), call("workspace.members.add", workspaceId=ws),
                              call("workspace.members.setRole", workspaceId=ws, principalId=me, role="owner"),
                              call("workspace.invite.revoke", workspaceId=ws), call("host.members.remove"),
                              call("host.invite.revoke")]
        out["members"] = call("workspace.members.list", workspaceId=ws)
        out["membersMissing"] = call("workspace.members.list", workspaceId="no-such-ws")
        out["principals"] = call("principal.list")
        out["ownerOps"] = [call("workspace.members.add", workspaceId=ws, principalId="nobody"),
                           call("workspace.members.add", workspaceId=ws, principalId=me),
                           call("workspace.members.remove", workspaceId=ws, principalId=me),
                           call("workspace.members.remove", workspaceId=ws, principalId="nobody"),
                           call("workspace.members.setRole", workspaceId=ws, principalId=me, role="manager"),
                           call("workspace.members.setRole", workspaceId=ws, principalId="nobody", role="manager"),
                           call("workspace.members.leave", workspaceId=ws),
                           call("principal.revokeSelf")]
        out["host"] = [call("host.members.list"), call("host.invite.list"), call("host.invite.revoke", inviteId="nope")]
        out["invites"] = [call("workspace.invite.list", workspaceId=ws),
                          call("workspace.invite.revoke", workspaceId=ws, inviteId="nope")]
        out["createErrors"] = [call("workspace.invite.create"),
                               call("workspace.invite.create", workspaceId=ws, pinHost="github.com"),
                               call("workspace.invite.create", workspaceId=ws, expiresInSecs=-1),
                               call("host.invite.create", pinLogin="guest-one"),
                               call("host.invite.create", pinLogin="guest-one", pinProvider="github", workspaceId=ws),
                               call("workspace.invite.create", workspaceId=ws)]
        call("settings.update", changes=[{"path": "server.wsApi.enabled", "value": True}])
        out["tunnelDown"] = call("workspace.invite.create", workspaceId=ws)
    finally:
        stop(binary, d2, proc)
    env["INTENTD_TEST_INVITE_TC_ADDRESS"] = "tc.example:443"
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        sub = Conn(sock)
        sub.call("events.subscribe", {"eventTypes": ["workspace:updated", "host:invites-changed"]})
        fp = call("server.pairingInfo")["certFingerprint"]
        port = call("system.status").get("port")
        GH["user"] = False
        out["noForge"] = call("workspace.invite.create", workspaceId=ws)
        GH["user"] = True
        out["ttl"] = [call("workspace.invite.create", workspaceId=ws, expiresInSecs=0),
                      call("workspace.invite.create", workspaceId=ws, expiresInSecs=30 * 86400 + 1)]
        out["pinErrors"] = [call("workspace.invite.create", workspaceId=ws, pinLogin="guest-one"),
                            call("workspace.invite.create", workspaceId=ws, pinLogin="nobody", pinProvider="github"),
                            call("workspace.invite.create", workspaceId=ws, pinLogin="bad login", pinProvider="github"),
                            call("workspace.invite.create", workspaceId=ws, pinLogin="x", pinProvider="svn")]
        open_ = call("workspace.invite.create", workspaceId=ws)
        pinned = call("workspace.invite.create", workspaceId=ws, pinLogin="guest-one", pinProvider="github",
                      expiresInSecs=3600)
        for k, v in (("OPEN", open_), ("PINNED", pinned)):
            if isinstance(v, dict):
                ids[k] = v["invite"]["id"]
                ids[k + "_SECRET"] = v["secret"]
        out["created"] = [open_, pinned]
        out["list"] = call("workspace.invite.list", workspaceId=ws)
        out["membersAfter"] = call("workspace.members.list", workspaceId=ws)["guestCount"]
        call("settings.update", changes=[{"path": "sharing.maxGuestsPerWorkspace", "value": 2}])
        out["capped"] = call("workspace.invite.create", workspaceId=ws)
        out["revoke"] = [call("workspace.invite.revoke", workspaceId=ws, inviteId=ids.get("OPEN")),
                         call("workspace.invite.revoke", workspaceId=ws, inviteId=ids.get("OPEN"))]
        out["listAfter"] = [i["id"] for i in call("workspace.invite.list", workspaceId=ws)["invites"]]
        hi = call("host.invite.create", pinLogin="guest-one", pinProvider="github")
        if isinstance(hi, dict):
            ids["HOSTINV"] = hi["invite"]["id"]
            ids["HOST_SECRET"] = hi["secret"]
        out["hostInvite"] = hi
        out["hostList"] = call("host.invite.list")
        out["hostRevoke"] = [call("host.invite.revoke", inviteId=ids.get("HOSTINV")),
                             call("host.invite.revoke", inviteId=ids.get("HOSTINV"))]
        out["search"] = [call("host.invite.searchAccounts", provider="github", query="gu", limit=0),
                         call("host.invite.searchAccounts", provider="svn", query="gu"),
                         call("host.invite.searchAccounts", provider="github", query="bad login"),
                         call("host.invite.searchAccounts", provider="github", query="@g"),
                         call("host.invite.searchAccounts", provider="github", query="@gu", limit=2),
                         call("host.invite.searchAccounts", provider="github", query="deny"),
                         GH["search"]]
        call("workspace.archive", workspaceId=ws)
        out["archived"] = call("workspace.invite.create", workspaceId=ws)
        out["events"] = [[e["event"]["type"], e["event"]["data"]] for e in sub.events(0.5)]
        out["github"] = GH["log"]
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1] or "")):
        if v:
            text = text.replace(v, k)
    if fp:
        text = text.replace(fp, "FP").replace(fp.replace(":", "%3A"), "FP")
    if port:
        text = text.replace("port=%d&" % port, "port=PORT&").replace('"port": %d' % port, '"port": "PORT"')
    text = re.sub(r'"(createdAt|expiresAt|addedAt|revokedAt|archivedAt)": "[^"]*"', r'"\1": "T"', text)
    print(text)


if __name__ == "__main__":
    main()
