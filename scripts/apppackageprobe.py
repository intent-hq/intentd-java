#!/usr/bin/env python3
"""Intent apps, packages: file.attachmentUpload.begin { purpose: "app-package" } checks, chunk and
commit on a package upload, app.install { uploadId } (incomplete, checksum mismatch, dry run keeps the
upload, install ends it, a folder-wrapped package, __MACOSX skipped) and the package refusals
(layout, unsafe names, symlinks, encryption, compression method, size lies, file/folder clashes,
not a ZIP). Args: sock, scratch dir."""
import base64
import hashlib
import io
import json
import os
import re
import struct
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

MANIFEST = {"manifestVersion": 1, "id": "pkg-app", "name": "Pkg", "version": "1.0.0",
            "permissions": {"level": 1, "features": []}}


def zipped(entries, method=zipfile.ZIP_DEFLATED):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", method) as z:
        for e in entries:
            name, data = e[0], e[1]
            info = zipfile.ZipInfo(name)
            info.compress_type = method if len(e) < 4 else e[3]
            if len(e) > 2 and e[2] is not None:
                info.external_attr = e[2] << 16
                info.create_system = 3
            z.writestr(info, data)
    return buf.getvalue()


def app_files(prefix="", manifest=None):
    return [(prefix + "intent-app.json", json.dumps(manifest or MANIFEST)), (prefix + "index.html", "<html>pkg</html>")]


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))

    def begin(data, **kw):
        p = {"purpose": "app-package", "fileName": "app.zip", "sizeBytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        p.update(kw)
        return call("file.attachmentUpload.begin", **p)

    def upload(data, chunk=None):
        b = begin(data)
        uid = b["uploadId"]
        step = chunk or len(data)
        for i in range(0, len(data), step):
            call("file.attachmentUpload.chunk", uploadId=uid, seq=i // step, data=base64.b64encode(data[i:i + step]).decode())
        return uid

    def install_once(data, **kw):
        uid = upload(data)
        r = call("app.install", uploadId=uid, **kw)
        call("file.attachmentUpload.abort", uploadId=uid)
        return r

    good = zipped(app_files())
    out = {}
    sha = hashlib.sha256(good).hexdigest()
    out["beginChecks"] = [begin(good, workspaceId="x"), begin(good, idempotencyKey="k"), begin(good, fileName=" "),
                          begin(good, fileName="a/.."), begin(good, sizeBytes=0), begin(good, sizeBytes=80 * 1024 * 1024 + 1),
                          begin(good, sha256="xyz"), call("file.attachmentUpload.begin", purpose="other", fileName="a", sizeBytes=1, sha256=sha)]
    b1 = begin(good)
    out["began"] = [sorted(b1), b1["maxChunkBytes"]]
    b2 = begin(good)
    out["third"] = begin(good)
    out["incomplete"] = call("app.install", uploadId=b1["uploadId"])
    out["commit"] = call("file.attachmentUpload.commit", uploadId=b1["uploadId"])
    out["aborts"] = [call("file.attachmentUpload.abort", uploadId=b1["uploadId"]), call("file.attachmentUpload.abort", uploadId=b2["uploadId"])]
    out["sources"] = [call("app.install", uploadId="u", workspaceId="w"), call("app.install", uploadId="u", path="p"),
                      call("app.install", uploadId=5), call("app.install", uploadId="upload-nope")]
    bad = begin(good, sha256="0" * 64)
    call("file.attachmentUpload.chunk", uploadId=bad["uploadId"], seq=0, data=base64.b64encode(good).decode())
    out["checksum"] = [call("app.install", uploadId=bad["uploadId"]), call("app.install", uploadId=bad["uploadId"])]
    call("file.attachmentUpload.abort", uploadId=bad["uploadId"])
    gap = begin(good)
    call("file.attachmentUpload.chunk", uploadId=gap["uploadId"], seq=1, data=base64.b64encode(good).decode())
    out["gap"] = call("app.install", uploadId=gap["uploadId"])
    call("file.attachmentUpload.abort", uploadId=gap["uploadId"])
    uid = upload(good, chunk=100)
    dry = call("app.install", uploadId=uid, dryRun=True)
    out["dry"] = [dry["dryRun"], dry["app"]["source"], dry["app"]["fileCount"], call("app.list")["apps"]]
    inst = call("app.install", uploadId=uid)
    app = inst["app"]
    out["install"] = [inst["replaced"], app["id"], app["source"], app["fileCount"], app["approval"]["status"],
                      call("app.readBundle", appId="pkg-app", path="index.html")["contentBase64"]]
    out["ended"] = [call("app.install", uploadId=uid), call("file.attachmentUpload.abort", uploadId=uid)]
    wrapped = zipped([("bundle/", "", None, zipfile.ZIP_STORED)] + app_files("bundle/") + [("__MACOSX/bundle/._index.html", "x"), ("bundle/css/a.css", "b{}")])
    rep = install_once(wrapped, replace=True)
    out["wrapped"] = [rep["replaced"], rep["approvalReset"], rep["app"]["fileCount"]]
    out["sameHash"] = call("app.get", appId="pkg-app")["app"]["bundleHash"] == rep["app"]["bundleHash"]
    out["exists"] = install_once(good)
    call("app.uninstall", appId="pkg-app")
    stored = zipped(app_files(), zipfile.ZIP_STORED)
    big = bytearray(stored)
    cd = big.rfind(b"PK\x01\x02index.html"[:4])
    i = big.find(b"PK\x01\x02")
    while i >= 0:
        n = struct.unpack_from("<H", big, i + 28)[0]
        if bytes(big[i + 46:i + 46 + n]) == b"index.html":
            cd = i
        i = big.find(b"PK\x01\x02", i + 4)
    real = struct.unpack_from("<I", big, cd + 24)[0]
    lying_more = bytearray(big)
    struct.pack_into("<I", lying_more, cd + 24, real - 3)
    lying_less = bytearray(big)
    struct.pack_into("<I", lying_less, cd + 24, real + 3)
    encrypted = bytearray(big)
    struct.pack_into("<H", encrypted, cd + 8, struct.unpack_from("<H", encrypted, cd + 8)[0] | 1)
    out["refusals"] = [
        install_once(zipped([("a/intent-app.json", json.dumps(MANIFEST)), ("b/index.html", "x")])),
        install_once(zipped(app_files() + [("../evil", "x")])),
        install_once(zipped(app_files() + [("C:/evil", "x")])),
        install_once(zipped(app_files() + [("link", "index.html", 0o120777)])),
        install_once(zipped(app_files() + [("fifo", "", 0o010644)])),
        install_once(bytes(encrypted)),
        install_once(zipped(app_files() + [("b.txt", "x" * 100, None, zipfile.ZIP_BZIP2)])),
        install_once(bytes(lying_more)),
        install_once(bytes(lying_less)),
        install_once(zipped(app_files() + [("x", "1"), ("x/y", "2")])),
        install_once(zipped(app_files() + [("x", "1"), ("x/", "", None, zipfile.ZIP_STORED)])),
        install_once(zipped(app_files() + [("a b/\u00e9.txt", "ok"), (".hidden/../x", "1")])),
        install_once(b"not a zip at all, just text"),
        install_once(zipped(app_files(manifest={"manifestVersion": 1}))),
    ]
    print(re.sub(r"upload-[0-9a-f-]{36}", "UPLOAD", json.dumps(out)))


if __name__ == "__main__":
    main()
