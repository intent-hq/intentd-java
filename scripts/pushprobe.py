#!/usr/bin/env python3
"""Push relay links (§5.58 push.createLink/revokeLink/status) on a second daemon against a loopback
relay stub (INTENTD_PUSH_RELAY_URL; never push.intentapp.dev): the relay is off by default; each
request carries a valid IntentProof (Ed25519 over method, path and body hash, signed by the
registered key, subject = SHA-256 of the key); register once, again on unknown_signer; the full
workspace set after linking (the chief workspace is not published), a coalesced per-workspace
update, link counts in status; revoke (idempotent); relay failures; clear on disable; the key
survives a restart; a userinfo URL is not loopback. Args: binary, scratch dir."""
import base64
import hashlib
import json
import os
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402

LOG = []
STATE = {"keys": [], "unknownSigner": False, "fail": None, "proofErrors": []}
LOCK = threading.Lock()


def b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def b64e(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


class Stub(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body=None):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def verify(self, body):
        auth = self.headers.get("authorization", "")
        if not auth.startswith("IntentProof "):
            return "no proof"
        token = auth[len("IntentProof "):]
        try:
            h, c, sig = token.split(".")
            header = json.loads(b64d(h))
            claims = json.loads(b64d(c))
        except ValueError:
            return "malformed"
        if header != {"alg": "EdDSA", "typ": "intent-daemon+jwt"}:
            return "header %r" % header
        if sorted(claims) != ["bsh", "htm", "htu", "iat", "jti", "sub"]:
            return "claims %r" % sorted(claims)
        if claims["htm"] != self.command or claims["htu"] != self.path:
            return "method/path"
        if claims["bsh"] != b64e(hashlib.sha256(body).digest()):
            return "body hash"
        if abs(claims["iat"] - time.time()) > 60:
            return "iat"
        if not STATE["keys"]:
            return None if self.path == "/v1/daemons" else "unregistered"
        key = STATE["keys"][-1]
        if claims["sub"] != b64e(hashlib.sha256(key).digest()):
            return "sub"
        try:
            Ed25519PublicKey.from_public_bytes(key).verify(b64d(sig), (h + "." + c).encode())
        except Exception:  # noqa: BLE001
            return "signature"
        return None

    def handle_any(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        parsed = json.loads(body) if body else None
        with LOCK:
            err = self.verify(body)
            if err:
                STATE["proofErrors"].append([self.command, self.path, err])
            LOG.append([self.command, self.path, parsed])
            if STATE["fail"]:
                status, text = STATE["fail"]
                data = text.encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if self.command == "POST" and self.path == "/v1/daemons":
                STATE["keys"].append(b64d(parsed["publicKey"]))
                return self.reply(200, {})
            if STATE["unknownSigner"]:
                STATE["unknownSigner"] = False
                return self.reply(401, {"code": "unknown_signer"})
            if self.command == "POST" and self.path.endswith("/links"):
                return self.reply(200, {"linkToken": "tok-%d" % len(LOG), "expiresAt": "2026-12-05T00:00:00Z"})
            if self.command == "DELETE":
                return self.reply(204)
            if self.command == "PUT":
                return self.reply(200, {"linkedDevices": 1, "pendingLinks": 0})
            return self.reply(404, {"code": "not_found"})

    do_GET = do_POST = do_PUT = do_DELETE = handle_any


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def wait_for(pred, timeout=8.0):
    end = time.time() + timeout
    while time.time() < end:
        with LOCK:
            hit = pred()
        if hit:
            return hit
        time.sleep(0.05)
    return None


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    stub = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=stub.serve_forever, daemon=True).start()
    url = "http://127.0.0.1:%d" % stub.server_address[1]
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces"), "INTENTD_PUSH_RELAY_URL": url + "/"})
    env.pop("INTENTD_TCP_PORT", None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        ws = ids["WS"] = call("workspace.create", title="Push me")["workspace"]["id"]
        out["off"] = [call("push.status"), call("push.createLink"), LOG[:]]
        call("settings.update", changes=[{"path": "push.relayEnabled", "value": True}])
        link = call("push.createLink")
        daemon = ids["DAEMON"] = link["daemonId"]
        out["link"] = [link, [x[:2] for x in LOG], daemon == b64e(hashlib.sha256(STATE["keys"][0]).digest()),
                       list(LOG[0][2]), list(LOG[1][2])]
        full = wait_for(lambda: next((x for x in LOG if x[0] == "PUT" and x[1].endswith("/workspaces")), None))
        out["full"] = [full[1], sorted(full[2]["workspaces"]), full[2]["workspaces"].get(ws)]
        LOG.clear()
        call("workspace.update", workspaceId=ws, title="Renamed")
        call("workspace.update", workspaceId=ws, statusMessage="  Working on it  ")
        one = wait_for(lambda: [x for x in LOG if x[0] == "PUT"] or None)
        time.sleep(1.5)
        with LOCK:
            puts = [x for x in LOG if x[0] == "PUT"]
        out["update"] = [len(puts), one[0][1], {k: one[0][2]["state"][k] for k in ("title", "statusMessage", "running", "notice")}]
        out["status"] = call("push.status")
        LOG.clear()
        STATE["unknownSigner"] = True
        again = call("push.createLink")
        out["reregister"] = [again["linkToken"].startswith("tok-"), [x[:2] for x in LOG], len(STATE["keys"]), STATE["keys"][0] == STATE["keys"][1]]
        LOG.clear()
        out["revoke"] = [call("push.revokeLink"), [x[:2] for x in LOG], call("push.status")["linked"], call("push.revokeLink"), len(LOG)]
        STATE["fail"] = (500, "boom")
        out["failure"] = call("push.createLink")
        STATE["fail"] = None
        call("push.createLink")
        wait_for(lambda: any(x[0] == "PUT" for x in LOG))
        LOG.clear()
        call("settings.update", changes=[{"path": "push.relayEnabled", "value": False}])
        clear = wait_for(lambda: next((x for x in LOG if x[0] == "PUT"), None))
        out["disable"] = [clear and clear[1], clear and clear[2], call("push.status")]
        stop(binary, d2, proc)
        proc, sock = start(binary, d2, env, log)
        c = Conn(sock)
        out["restart"] = call("push.status")
        call("push.revokeLink")
        stop(binary, d2, proc)
        env["INTENTD_PUSH_RELAY_URL"] = "http://127.0.0.1:1@relay.invalid"
        proc, sock = start(binary, d2, env, log)
        c = Conn(sock)
        out["userinfo"] = call("push.status")["relayUrl"]
        out["proofErrors"] = STATE["proofErrors"]
    finally:
        stop(binary, d2, proc)
        stub.shutdown()
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    text = text.replace(url, "RELAY")
    text = re.sub(r'/links/[A-Za-z0-9_-]{43}"', '/links/SUBJECT"', text)
    text = re.sub(r'"lastActivity": "\d{4}-\d\d-\d\dT[0-9:.]+Z"', '"lastActivity": "ISO"', text)
    print(text)


if __name__ == "__main__":
    main()
