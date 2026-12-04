#!/usr/bin/env python3
"""file.placeAttachment / getAttachmentInfo / attachmentUpload.* over the Unix socket. Args: sock, scratch dir. Prints one JSON line."""
import base64
import hashlib
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "arepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "att", "skipBaseRefresh": True})["result"]["workspace"]
    wt = ws["worktreePath"]
    f = lambda m, **p: err(c.call(m, {"workspaceId": ws["id"], **p}))
    b64 = lambda b: base64.b64encode(b).decode()

    def shape(r):
        if not isinstance(r, dict):
            return r
        out = dict(r)
        if "attachmentId" in out:
            out["attachmentId"] = bool(UUID.match(out["attachmentId"]))
        if "uploadedAt" in out:
            out["uploadedAt"] = len(out["uploadedAt"]) == 30 and out["uploadedAt"].endswith("Z")
        if "uploadId" in out:
            out["uploadId"] = out["uploadId"].startswith("upload-")
        return out

    out = {}
    p1 = f("file.placeAttachment", fileName="notes.txt", data=b64(b"hello"), mimeType="text/plain")
    out["place"] = [shape(p1),
                    shape(f("file.placeAttachment", fileName="notes.txt", data=b64(b"hello"), mimeType="  ")),
                    shape(f("file.placeAttachment", fileName="a/../x.md", data="data:text/plain;base64," + b64(b"hi"))),
                    shape(f("file.placeAttachment", fileName=".env", data=b64(b"e"))),
                    shape(f("file.placeAttachment", fileName=".env", data=b64(b"e"))),
                    shape(f("file.placeAttachment", fileName="report.tar.gz", data=b64(b"r"))),
                    shape(f("file.placeAttachment", fileName="report.tar.gz", data=b64(b"r")))]
    with open(os.path.join(wt, ".intent", "attachments", "notes.txt"), "rb") as h:
        out["onDisk"] = h.read().decode()
    with open(os.path.join(wt, ".intent", "attachments", ".gitignore")) as h:
        out["marker"] = h.read()
    out["intentGitignore"] = os.path.exists(os.path.join(wt, ".intent", ".gitignore"))
    src = os.path.join(scratch, "src.bin")
    with open(src, "wb") as h:
        h.write(b"\x00\x01\x02")
    out["copy"] = shape(f("file.placeAttachment", fileName="copy.bin", sourcePath=src))
    out["placeErrors"] = {
        "relative": f("file.placeAttachment", fileName="x", sourcePath="rel/x"),
        "directory": [x.replace(scratch, "<scratch>") if isinstance(x, str) else x for x in f("file.placeAttachment", fileName="x", sourcePath=scratch)],
        "missing": f("file.placeAttachment", fileName="x", sourcePath="/nonexistent/x"),
        "both": f("file.placeAttachment", fileName="x", data="aGk=", sourcePath=src),
        "neither": f("file.placeAttachment", fileName="x"),
        "badBase64": f("file.placeAttachment", fileName="x", data="!!"),
        "dotdot": f("file.placeAttachment", fileName="..", data="aGk="),
        "noFileName": f("file.placeAttachment", data="aGk="),
        "keyNotString": f("file.placeAttachment", fileName="x", data="aGk=", idempotencyKey=5),
        "keySpaces": f("file.placeAttachment", fileName="x", data="aGk=", idempotencyKey=" k"),
        "keyLong": f("file.placeAttachment", fileName="x", data="aGk=", idempotencyKey="k" * 129),
    }
    k1 = f("file.placeAttachment", fileName="keyed.txt", data=b64(b"one"), idempotencyKey="k1")
    k2 = f("file.placeAttachment", fileName="keyed.txt", data=b64(b"one"), idempotencyKey="k1")
    out["keyed"] = [shape(k1), shape(k2), k1["attachmentId"] == k2["attachmentId"],
                    f("file.placeAttachment", fileName="keyed.txt", data=b64(b"two"), idempotencyKey="k1")]
    info = f("file.getAttachmentInfo", attachmentId=p1["attachmentId"])
    os.remove(os.path.join(wt, ".intent", "attachments", "notes.txt"))
    out["info"] = [shape(info), f("file.getAttachmentInfo", attachmentId=p1["attachmentId"])["exists"],
                   shape(f("file.getAttachmentInfo", idempotencyKey="k1")),
                   err(c.call("file.getAttachmentInfo", {"attachmentId": "nope"})),
                   f("file.getAttachmentInfo", idempotencyKey="k9"),
                   err(c.call("file.getAttachmentInfo", {})),
                   f("file.getAttachmentInfo", attachmentId="a", idempotencyKey="k")]
    payload = b"0123456789"
    sha = hashlib.sha256(payload).hexdigest()
    b = f("file.attachmentUpload.begin", fileName="big.bin", sizeBytes=10, sha256=sha.upper(), mimeType="application/x")
    uid = b["uploadId"]
    up = lambda m, **p: err(c.call(m, {"uploadId": uid, **p}))
    out["upload"] = [shape(b),
                     up("file.attachmentUpload.commit"),
                     shape(up("file.attachmentUpload.chunk", seq=1, data=b64(payload[5:]))),
                     up("file.attachmentUpload.chunk", seq=2, data=b64(b"x" * 6)),
                     up("file.attachmentUpload.chunk", seq=2, data=""),
                     shape(up("file.attachmentUpload.chunk", seq=0, data=b64(payload[:5]))),
                     shape(up("file.attachmentUpload.commit")),
                     up("file.attachmentUpload.commit")]
    with open(os.path.join(wt, ".intent", "attachments", "big.bin"), "rb") as h:
        out["uploaded"] = h.read().decode()
    g = f("file.attachmentUpload.begin", fileName="gap.bin", sizeBytes=4, sha256=hashlib.sha256(b"abcd").hexdigest())
    gu = lambda m, **p: err(c.call(m, {"uploadId": g["uploadId"], **p}))
    gu("file.attachmentUpload.chunk", seq=0, data=b64(b"ab"))
    gu("file.attachmentUpload.chunk", seq=2, data=b64(b"cd"))
    out["gaps"] = [gu("file.attachmentUpload.commit"), shape(gu("file.attachmentUpload.abort")), shape(gu("file.attachmentUpload.abort"))]
    m = f("file.attachmentUpload.begin", fileName="m.bin", sizeBytes=2, sha256="0" * 64)
    mu = lambda m_, **p: err(c.call(m_, {"uploadId": m["uploadId"], **p}))
    mu("file.attachmentUpload.chunk", seq=0, data=b64(b"zz"))
    out["mismatch"] = [mu("file.attachmentUpload.commit"), shape(mu("file.attachmentUpload.abort"))]
    sha3 = hashlib.sha256(b"abc").hexdigest()
    kb1 = f("file.attachmentUpload.begin", fileName="k.bin", sizeBytes=3, sha256=sha3, idempotencyKey="up1")
    kb2 = f("file.attachmentUpload.begin", fileName="k.bin", sizeBytes=3, sha256=sha3, idempotencyKey="up1")
    kconf = f("file.attachmentUpload.begin", fileName="k.bin", sizeBytes=4, sha256=sha3, idempotencyKey="up1")
    err(c.call("file.attachmentUpload.chunk", {"uploadId": kb1["uploadId"], "seq": 0, "data": b64(b"abc")}))
    kc = err(c.call("file.attachmentUpload.commit", {"uploadId": kb1["uploadId"]}))
    out["keyedUpload"] = [shape(kb2), kb1["uploadId"] == kb2["uploadId"], kconf, shape(kc),
                          f("file.attachmentUpload.begin", fileName="k.bin", sizeBytes=3, sha256=sha3, idempotencyKey="up1"),
                          shape(f("file.getAttachmentInfo", idempotencyKey="up1"))]
    live = [f("file.attachmentUpload.begin", fileName="l%d" % i, sizeBytes=1, sha256="0" * 64) for i in range(5)]
    out["sessionCap"] = [shape(r) if "uploadId" in r else r for r in live][-1:]
    for r in live[:4]:
        err(c.call("file.attachmentUpload.abort", {"uploadId": r["uploadId"]}))
    out["beginErrors"] = {
        "zero": f("file.attachmentUpload.begin", fileName="a", sizeBytes=0, sha256="0" * 64),
        "tooBig": f("file.attachmentUpload.begin", fileName="a", sizeBytes=1024 ** 3 + 1, sha256="0" * 64),
        "badSha": f("file.attachmentUpload.begin", fileName="a", sizeBytes=1, sha256="xyz"),
        "blankName": f("file.attachmentUpload.begin", fileName=" ", sizeBytes=1, sha256="0" * 64),
        "dotdot": f("file.attachmentUpload.begin", fileName="a/..", sizeBytes=1, sha256="0" * 64),
        "unknownWs": err(c.call("file.attachmentUpload.begin", {"workspaceId": "ghost", "fileName": "a", "sizeBytes": 1, "sha256": "0" * 64})),
        "appPackage": err(c.call("file.attachmentUpload.begin", {"purpose": "app-package", "workspaceId": "ghost", "fileName": "a", "sizeBytes": 1, "sha256": "0" * 64})),
        "badPurpose": f("file.attachmentUpload.begin", purpose="x", fileName="a", sizeBytes=1, sha256="0" * 64),
        "unknownUpload": err(c.call("file.attachmentUpload.chunk", {"uploadId": "upload-x", "seq": 0, "data": "aGk="})),
    }
    print(json.dumps(out).replace(uid, "<upload>").replace(ws["id"], "<ws>"))


if __name__ == "__main__":
    main()
