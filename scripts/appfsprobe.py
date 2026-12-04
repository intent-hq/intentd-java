#!/usr/bin/env python3
"""Intent apps, privileged step 2: app.fs.* inside granted roots (stat, list with paging, hidden
names and cursor, read with offset/length, write overwrite/create/append/createParents, mkdir,
delete with recursive and root refusal), symlink escapes and blocked / outside paths refused,
app.session.grantPath ($USER_PICK, sensitive flags), the fs feature gate, app.pendingPermissions /
app.respondPermission checks and app.audit.list. Args: sock, scratch dir."""
import base64
import json
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from applibprobe import bundle, manifest  # noqa: E402


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(prefix="appfs-")
    real = os.path.realpath(root)
    for d in ["rw/sub", "ro", "outside", "picked", "bundle"]:
        os.makedirs(os.path.join(root, d), exist_ok=True)
    open(os.path.join(root, "rw/a.txt"), "w").write("hello world")
    open(os.path.join(root, "rw/.hidden"), "w").write("h")
    open(os.path.join(root, "ro/r.txt"), "w").write("read only")
    open(os.path.join(root, "outside/secret"), "w").write("s")
    open(os.path.join(root, "picked/p.txt"), "w").write("picked")
    os.symlink(os.path.join(root, "outside"), os.path.join(root, "rw/esc"))
    os.symlink(os.path.join(root, "outside/secret"), os.path.join(root, "rw/file-link"))
    perms = {"level": 3, "features": ["fsRead", "fsWrite"],
             "scopes": {"fs": {"read": [root + "/rw", root + "/ro", "$USER_PICK"], "write": [root + "/rw"]}}}
    bundle(os.path.join(root, "bundle"), "app", manifest(id="fs-app", permissions=perms))
    ws = call("workspace.create", title="Fs", repositoryPath=os.path.join(root, "bundle"), skipWorktree=True)["workspace"]["id"]
    h = call("app.install", workspaceId=ws, path="app")["app"]["bundleHash"]
    call("app.approve", appId="fs-app", bundleHash=h, level=3, features=["fsRead", "fsWrite"],
         grantedScopes={"fs": {"read": [root + "/rw", root + "/ro"], "write": [root + "/rw"]}})
    sess = call("app.session.open", appId="fs-app")
    a = Conn(sys.argv[1])
    acall = lambda m, **p: res(a.call(m, p))
    acall("app.session.attach", token=sess["token"])
    P = lambda rel: os.path.join(root, rel)
    out = {}
    st = acall("app.fs.stat", path=P("rw/a.txt"))
    out["stat"] = [st["path"], st["type"], st["sizeBytes"], isinstance(st["modifiedAt"], str) and st["modifiedAt"].endswith("Z"), st["createdAt"],
                   acall("app.fs.stat", path=P("rw/esc")), acall("app.fs.stat", path=P("rw"))["type"]]
    l1 = acall("app.fs.list", path=P("rw"), limit=2)
    l2 = acall("app.fs.list", path=P("rw"), cursor=l1["nextCursor"])
    out["list"] = [[(e["name"], e["type"]) for e in l1["entries"]], l1["nextCursor"], [(e["name"], e["type"]) for e in l2["entries"]], l2["nextCursor"],
                   [e["name"] for e in acall("app.fs.list", path=P("rw"), includeHidden=False)["entries"]],
                   acall("app.fs.list", path=P("rw"), limit=0), acall("app.fs.list", path=P("rw"), cursor="zz"), acall("app.fs.list", path=P("rw/a.txt"))]
    out["read"] = [acall("app.fs.read", path=P("rw/a.txt")), acall("app.fs.read", path=P("rw/a.txt"), offset=6, length=3),
                   acall("app.fs.read", path=P("rw/a.txt"), offset=50), acall("app.fs.read", path=P("rw/sub")),
                   acall("app.fs.read", path=P("rw/a.txt"), length=0), acall("app.fs.read", path=P("rw/missing"))]
    b64 = lambda s: base64.b64encode(s.encode()).decode()
    out["write"] = [acall("app.fs.write", path=P("rw/new/b.txt"), contentBase64=b64("x")),
                    acall("app.fs.write", path=P("rw/new/b.txt"), contentBase64=b64("x"), createParents=True),
                    acall("app.fs.write", path=P("rw/new/b.txt"), contentBase64=b64("x"), mode="create"),
                    acall("app.fs.write", path=P("rw/new/b.txt"), contentBase64=b64("yz"), mode="append"),
                    open(P("rw/new/b.txt")).read(),
                    acall("app.fs.write", path=P("rw/new/b.txt"), contentBase64=b64("over")),
                    open(P("rw/new/b.txt")).read(),
                    acall("app.fs.write", path=P("rw/sub"), contentBase64=b64("x")),
                    acall("app.fs.write", path=P("rw/c.txt"), contentBase64="!!"),
                    acall("app.fs.write", path=P("rw/c.txt"), contentBase64=b64("x"), mode="truncate"),
                    acall("app.fs.write", path=P("ro/w.txt"), contentBase64=b64("x")),
                    sorted(os.listdir(P("rw/new")))]
    out["mkdir"] = [acall("app.fs.mkdir", path=P("rw/d1")), acall("app.fs.mkdir", path=P("rw/d1")), acall("app.fs.mkdir", path=P("rw/d2/e/f")),
                    acall("app.fs.mkdir", path=P("rw/d2/e/f"), recursive=True), acall("app.fs.mkdir", path=P("rw/a.txt"))]
    out["delete"] = [acall("app.fs.delete", path=P("rw/d2")), acall("app.fs.delete", path=P("rw/d2"), recursive=True), acall("app.fs.delete", path=P("rw/d2")),
                     acall("app.fs.delete", path=P("rw"), recursive=True), acall("app.fs.delete", path=P("rw/file-link")), os.path.exists(P("outside/secret")),
                     acall("app.fs.delete", path=P("rw/../ro/r.txt")), acall("app.fs.delete", path="/"), acall("app.fs.delete", path="relative")]
    out["escapes"] = [acall("app.fs.read", path=P("rw/esc/secret")), acall("app.fs.stat", path=P("outside/secret")),
                      acall("app.fs.list", path=P("rw/esc")), acall("app.fs.write", path=P("rw/esc/new"), contentBase64=b64("x")),
                      acall("app.fs.read", path="relative"), acall("app.fs.read", path=P("rw/./a.txt")), acall("app.fs.read")]
    out["grantPath"] = [call("app.session.grantPath", sessionId=sess["sessionId"], path=P("picked"), access="read"),
                        acall("app.fs.read", path=P("picked/p.txt"))["contentBase64"],
                        call("app.session.grantPath", sessionId=sess["sessionId"], path=P("picked"), access="write"),
                        call("app.session.grantPath", sessionId=sess["sessionId"], path=P("missing"), access="read"),
                        call("app.session.grantPath", sessionId="as_nope", path=P("picked"), access="read"),
                        call("app.session.grantPath", sessionId=sess["sessionId"], path=P("picked"), access="both")]
    out["prompts"] = [call("app.pendingPermissions"), call("app.pendingPermissions", appId="nope"),
                      call("app.respondPermission", requestId="aperm_1_1", outcome={"outcome": "cancelled"}),
                      call("app.respondPermission", requestId="aperm_1_1", outcome={"outcome": "selected", "optionId": "maybe"}),
                      call("app.respondPermission", requestId="aperm_1_1", outcome="no")]
    audit = call("app.audit.list", appId="fs-app", limit=500)
    out["audit"] = [[e["action"], e["outcome"], e["code"], e["summary"]] for e in reversed(audit["entries"])][:12]
    out["auditShape"] = [sorted(audit["entries"][0]), audit["nextCursor"], all(e["id"].startswith("aud_") and len(e["id"]) == 24 for e in audit["entries"])]
    page = call("app.audit.list", appId="fs-app", limit=2)
    out["auditPage"] = [len(page["entries"]), len(call("app.audit.list", appId="fs-app", limit=2, cursor=page["nextCursor"])["entries"]),
                        call("app.audit.list", appId="fs-app", cursor="x"), call("app.audit.list", appId="fs-app", limit=501), call("app.audit.list", appId="nope")]
    call("app.approve", appId="fs-app", bundleHash=h, level=3, features=["fsRead"], grantedScopes={"fs": {"read": [root + "/rw"]}})
    s2 = call("app.session.open", appId="fs-app")
    b = Conn(sys.argv[1])
    bcall = lambda m, **p: res(b.call(m, p))
    bcall("app.session.attach", token=s2["token"])
    out["feature"] = [bcall("app.fs.write", path=P("rw/z"), contentBase64=b64("x")), bcall("app.fs.read", path=P("ro/r.txt")),
                      bcall("app.fs.read", path=P("rw/a.txt"))["bytesRead"]]
    call("app.uninstall", appId="fs-app")
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(real, "<S>").replace(root, "<S>").replace(ws, "WS"))


if __name__ == "__main__":
    main()
