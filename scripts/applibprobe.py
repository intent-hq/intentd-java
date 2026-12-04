#!/usr/bin/env python3
"""Intent apps, phase 1: app.install from a workspace folder (manifest checks, the non-privileged
refusals, dry run, app-exists), app.list/get/readBundle, app.approve (bundle hash, level,
features), app.session.open and the app connection (app.session.attach first, level allowlist,
principal.me, app.storage.*, app.notify), app.revoke ending the session, app.uninstall.
Args: sock, scratch dir."""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def bundle(root, name, manifest, extra=None):
    d = os.path.join(root, name)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "intent-app.json"), "w") as f:
        json.dump(manifest, f)
    with open(os.path.join(d, "index.html"), "w") as f:
        f.write("<html>hi</html>")
    for k, v in (extra or {}).items():
        with open(os.path.join(d, k), "w") as f:
            f.write(v)


def manifest(**kw):
    m = {"manifestVersion": 1, "id": "notes-app", "name": " Notes ", "version": "1.0.0",
         "permissions": {"level": 2, "features": ["notifications"]}}
    m.update(kw)
    return m


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(dir=sys.argv[2])
    bundle(root, "app", manifest(window={"width": 800, "height": 600}))
    bundle(root, "lvl3", manifest(id="big-app", permissions={"level": 3, "features": ["network"]}))
    bundle(root, "net", manifest(id="net-app", permissions={"level": 2, "features": ["network"]}))
    bundle(root, "scoped", manifest(id="scoped-app", permissions={"level": 2, "features": [], "scopes": {"exec": {"commands": ["git"]}}}))
    bundle(root, "badid", manifest(id="X"))
    ws = call("workspace.create", title="Apps", repositoryPath=root, skipWorktree=True)["workspace"]["id"]
    out = {}
    dry = call("app.install", workspaceId=ws, path="app", dryRun=True)
    out["dry"] = [dry["dryRun"], dry["replaced"], dry["app"]["approval"]["status"], call("app.list")["apps"]]
    inst = call("app.install", workspaceId=ws, path="app")
    app = inst["app"]
    h = app["bundleHash"]
    out["install"] = [inst["replaced"], inst["approvalReset"], sorted(app), app["name"], app["entry"], app["fileCount"], app["window"],
                      app["permissions"], app["approval"], app["risk"], app["source"]["path"], h.startswith("sha256:") and len(h) == 71]
    out["refusals"] = [call("app.install", workspaceId=ws, path="app"), call("app.install", workspaceId=ws, path="lvl3"),
                       call("app.install", workspaceId=ws, path="net"), call("app.install", workspaceId=ws, path="scoped"),
                       call("app.install", workspaceId=ws, path="badid"), call("app.install", workspaceId=ws, path="../.."),
                       call("app.install", workspaceId=ws, path="missing"), call("app.install", path="app")]
    out["get"] = [call("app.get", appId="notes-app")["app"]["id"], call("app.get", appId="nope"),
                  call("app.readBundle", appId="notes-app", path="index.html"), call("app.readBundle", appId="notes-app", path="x.js")]
    out["openUnapproved"] = call("app.session.open", appId="notes-app")
    out["approveErrors"] = [call("app.approve", appId="notes-app", bundleHash="sha256:00", level=2, features=[]),
                            call("app.approve", appId="notes-app", bundleHash=h, level=1, features=[]),
                            call("app.approve", appId="notes-app", bundleHash=h, level=2, features=["models"]),
                            call("app.approve", appId="notes-app", bundleHash=h, level=2, features=[], grantedScopes={"network": {}})]
    approved = call("app.approve", appId="notes-app", bundleHash=h, level=2, features=["notifications"])["app"]["approval"]
    out["approved"] = [approved["status"], approved["level"], approved["features"], approved["bundleHash"] == h]
    sess = call("app.session.open", appId="notes-app")
    out["session"] = [sorted(sess), sess["level"], sess["features"], sess["entry"], len(sess["token"])]
    a = Conn(sys.argv[1])
    ares = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    acall = lambda m, **p: ares(a.call(m, p))
    att = acall("app.session.attach", token=sess["token"])
    out["attach"] = [att["sessionId"] == sess["sessionId"], "token" in att]
    me = acall("principal.me")
    out["me"] = [me["kind"], me["id"], me["level"], me["features"], me["displayName"], me["isAdministrator"]]
    out["storage"] = [acall("app.storage.set", key="a/1", value={"x": [1, 2]}), acall("app.storage.set", key="a/2", value="two"),
                      acall("app.storage.set", key="b", value=None), acall("app.storage.get", key="a/1"), acall("app.storage.get", key="zz"),
                      acall("app.storage.list", prefix="a/"), acall("app.storage.list", limit=1),
                      acall("app.storage.delete", key="b"), acall("app.storage.delete", key="b"),
                      acall("app.storage.set", key="", value=1), acall("app.storage.set", key="k"),
                      acall("app.storage.set", key="big", value="x" * 300000), acall("app.storage.list", cursor="zz")]
    first = acall("app.storage.list", limit=1)
    out["cursor"] = acall("app.storage.list", cursor=first["nextCursor"])
    out["notify"] = [sorted(acall("app.notify", title="Hi")), acall("app.notify", title=" "), acall("app.notify", title="x", tag="")]
    out["allowlist"] = [acall("workspace.list"), acall("app.list")]
    out["notApp"] = [call("app.storage.get", key="a/1"), call("app.notify", title="x")]
    b = Conn(sys.argv[1])
    b.call("client.hello", {})
    out["notFirst"] = res(b.call("app.session.attach", {"token": sess["token"]}))
    bad = Conn(sys.argv[1])
    out["badToken"] = res(bad.call("app.session.attach", {"token": "ab" * 32}))
    out["listed"] = [[x["id"], x["open"]] for x in call("app.list")["apps"]]
    out["revoke"] = [call("app.revoke", appId="notes-app")["revoked"], call("app.revoke", appId="notes-app")["revoked"]]
    a.sock.settimeout(2)
    try:
        closed = a.call("app.storage.get", {"key": "a/1"})
        out["afterRevoke"] = res(closed)
    except (SystemExit, OSError):
        out["afterRevoke"] = "closed"
    out["uninstall"] = [call("app.uninstall", appId="notes-app"), call("app.uninstall", appId="notes-app"), call("app.list")]
    print(json.dumps(out).replace(ws, "WS"))


if __name__ == "__main__":
    main()
