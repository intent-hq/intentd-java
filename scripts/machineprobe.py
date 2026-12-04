#!/usr/bin/env python3
"""Daemon-to-daemon remote machines, slice 1 (nodes.md "Machine methods: executor credentials", "Backend
methods: exposed machines", "Node invites and claim"; node-link.md "Daemon-to-daemon executor link") between
two daemons on loopback: machine A mints an executor credential and node invites; backend B adds and claims A
over pinned TLS on /node/link and /node/claim, refreshes it and removes it. Covers the upgrade gates, the bind
refusals (bad token, wrong pin, wrong node), invite refusals (used, revoked, self) and revocation.
Args: binary, scratch dir."""
import http.client
import json
import os
import re
import ssl
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def upgrade(port, path, headers):
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    conn = http.client.HTTPSConnection("127.0.0.1", port, context=ctx, timeout=5)
    h = {"Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}
    h.update(headers)
    conn.request("GET", path, headers=h)
    status = conn.getresponse().status
    conn.close()
    return status


def daemon(binary, scratch, name, log):
    d = os.path.join(scratch, name)
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    # The daemon never downloads or runs a provider package: the first npx on its PATH answers --version like the
    # host's and refuses everything else, with no npm next to it (so no bundled CLI install either).
    guard = os.path.join(d, "npx-guard")
    os.makedirs(guard, exist_ok=True)
    with open(os.path.join(guard, "npx"), "w") as f:
        f.write("#!/bin/sh\n[ \"$1\" = \"--version\" ] && exec /usr/bin/npx --version\n"
                "echo 'npx is blocked on probe daemons' >&2\nexit 1\n")
    os.chmod(os.path.join(guard, "npx"), 0o700)
    env = dict(os.environ)
    env.update({"PATH": guard + ":/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_TCP_PORT": "0"})
    proc, sock = start(binary, d, env, log)
    res(Conn(sock).call("settings.update", {"changes": [{"path": "server.wsApi.enabled", "value": True}]}))
    stop(binary, d, proc)
    proc, sock = start(binary, d, env, log)
    return d, env, proc, sock


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    log = open(os.path.join(scratch, "daemons.log"), "w")
    out = {}
    ids = {}
    da, _, pa, sa = daemon(binary, scratch, "a", log)
    db, _, pb, sb = daemon(binary, scratch, "b", log)
    try:
        a = lambda m, **p: res(Conn(sa).call(m, p))
        b = lambda m, **p: res(Conn(sb).call(m, p))
        info = b("remoteMachines.backendInfo")
        ids["BACKEND"] = info["backendId"]
        out["backendInfo"] = [sorted(info), len(info["fingerprint"].replace(":", ""))]
        port = a("system.status")["port"]
        fp = a("server.pairingInfo")["certFingerprint"]
        out["gates"] = [upgrade(port, "/node/link", {}), upgrade(port, "/node/link", {"Authorization": "Bearer nope"}),
                        upgrade(port, "/node/link", {"Origin": "https://evil.example"}), upgrade(port, "/node/other", {})]
        out["emptyList"] = a("executor.list")
        out["mintErrors"] = [a("executor.mint"), a("executor.mint", backendId=ids["BACKEND"]), a("executor.mint", backendId=ids["BACKEND"], backendName=" ")]
        mint = a("executor.mint", backendId=ids["BACKEND"], backendName="Backend B")
        ids["MACHINE"] = mint["machine"]["daemonId"]
        ids["CRED1"] = mint["credentialId"]
        out["mint"] = [sorted(mint), len(mint["token"]), mint["machine"]["port"] == port, mint["machine"]["fingerprint"] == fp,
                       sorted(mint["machine"]["platform"])]
        add = lambda **o: b("remoteMachines.add", **{"machineId": ids["MACHINE"], "name": "Machine A", "hosts": ["127.0.0.1"], "port": port,
                                                     "fingerprint": fp, "credentialId": ids["CRED1"], "token": mint["token"], **o})
        out["addErrors"] = [b("remoteMachines.add"), add(machineId="bad id"), add(hosts=[], tcAddress=None), add(port=0),
                            add(token="0" * 64), add(fingerprint="AB:" * 31 + "AB"), add(machineId="someone-else")]
        added = add()
        m = added["machine"]
        out["add"] = [sorted(added), m["state"], m["nodeProtocol"], m["runningAgents"], m["hosts"], sorted(m["capabilities"]),
                      sorted(m["capabilities"]["capacity"])]
        out["list"] = [[x["id"], x["state"]] for x in b("remoteMachines.list")["machines"]]
        ref = b("remoteMachines.refresh", machineId=ids["MACHINE"])
        out["refresh"] = [ref["machine"]["state"], "observedAt" in ref["machine"], b("remoteMachines.refresh", machineId="nope")]
        row = a("executor.list")["backends"][0]
        out["machineList"] = [sorted(row), row["backendName"], row["connected"]]
        inv = a("executor.invite.create", host="127.0.0.1", label="probe")
        ids["INVITE"] = inv["invite"]["inviteId"]
        out["invite"] = [sorted(inv), sorted(inv["invite"]), inv["hosts"], inv["uri"].startswith("intent://node?v=1&host=127.0.0.1&port=")]
        out["inviteErrors"] = [a("executor.invite.create"), a("executor.invite.create", host="a b"), a("executor.invite.create", host="x", expiresInSecs=10)]
        out["listedInvite"] = a("executor.list")["invites"]
        out["claimErrors"] = [b("remoteMachines.claim"), b("remoteMachines.claim", uri="intent://pair?v=1"),
                              b("remoteMachines.claim", uri=inv["uri"].replace("secret=", "secret=0"))]
        claimed = b("remoteMachines.claim", uri=inv["uri"])
        ids["HOSTNAME"] = claimed["machine"]["name"]
        ids["CRED2"] = a("executor.list")["backends"][1]["credentialId"]
        out["claim"] = [sorted(claimed), claimed["replacedCredentialId"], claimed["machine"]["id"]]
        out["claimAgain"] = b("remoteMachines.claim", uri=inv["uri"])
        out["afterClaim"] = [[x["credentialId"], x.get("inviteId")] for x in a("executor.list")["backends"]]
        inv2 = a("executor.invite.create", host="127.0.0.1")
        out["revokeInvite"] = [a("executor.revoke", inviteId=inv2["invite"]["inviteId"]), b("remoteMachines.claim", uri=inv2["uri"])]
        inv3 = a("executor.invite.create", host="127.0.0.1")
        out["self"] = a("remoteMachines.claim", uri=inv3["uri"])
        out["revokeErrors"] = [a("executor.revoke"), a("executor.revoke", credentialId="x", inviteId="y"), a("executor.revoke", credentialId="nope")]
        out["revoke"] = [a("executor.revoke", credentialId=ids["CRED2"]), a("executor.revoke", credentialId=ids["CRED2"])]
        out["afterRevoke"] = [b("remoteMachines.refresh", machineId=ids["MACHINE"]), [x["state"] for x in b("remoteMachines.list")["machines"]]]
        out["remove"] = [b("remoteMachines.remove", machineId=ids["MACHINE"], stopAgents="yes"), b("remoteMachines.remove", machineId=ids["MACHINE"]),
                         b("remoteMachines.remove", machineId=ids["MACHINE"]), b("remoteMachines.list")]
    finally:
        stop(binary, da, pa)
        stop(binary, db, pb)
    text = json.dumps(out)
    for k, v in ids.items():
        text = text.replace(v, k)
    text = text.replace('"port": %d' % port, '"port": "PORT"').replace("127.0.0.1:%d" % port, "127.0.0.1:PORT")
    text = re.sub(r'"(createdAt|expiresAt)": "[^"]+"', r'"\1": "ISO"', text)
    print(text)


if __name__ == "__main__":
    main()
