#!/usr/bin/env python3
"""file.* over the Unix socket on a throwaway repo. Args: sock, scratch dir. Prints one JSON line."""
import json
import re
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def main():
    sock, scratch = sys.argv[1], sys.argv[2]
    repo = os.path.join(scratch, "frepo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "--allow-empty", "-m", "root"], check=True)
    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    ws = c.call("workspace.create", {"repositoryPath": repo, "branch": "files", "skipBaseRefresh": True})["result"]["workspace"]
    wt = ws["worktreePath"]
    f = lambda m, **p: err(c.call(m, {"workspaceId": ws["id"], **p}))
    out = {}
    out["write"] = f("file.write", path="dir/a.txt", content="héllo \U0001F600\n")
    out["read"] = f("file.read", path="dir/a.txt")
    out["readAbs"] = f("file.read", path=os.path.join(wt, "dir", "a.txt"))
    out["bounded"] = f("file.read", path="dir/a.txt", maxBytes=1)
    with open(os.path.join(wt, "bin.dat"), "wb") as h:
        h.write(bytes([0xff, 0xfe, 0x41]))
    out["chunk"] = f("file.readChunk", path="bin.dat", offset=1, length=10)
    out["chunkPast"] = f("file.readChunk", path="bin.dat", offset=9, length=1)
    out["list"] = sorted(f("file.list", path="dir"), key=lambda e: e["name"])
    out["tree"] = sorted(f("file.tree", path="./dir/"), key=lambda e: e["name"])
    out["exists"] = [f("file.exists", path="dir"), f("file.exists", path="dir/a.txt"), f("file.exists", path="nope")]
    st = f("file.stat", path="dir/a.txt")
    out["stat"] = {k: st[k] for k in ("size", "isFile", "isDirectory", "isSymlink")}
    out["statPermissions"] = bool(re.fullmatch(r"0[0-7]{3}", st["permissions"]))
    out["statMtime"] = len(st["mtime"]) == 24 and st["mtime"].endswith("Z")
    os.symlink(os.path.join(wt, "dir", "a.txt"), os.path.join(wt, "link.txt"))
    out["statLink"] = f("file.stat", path="link.txt")["isSymlink"]
    out["mkdir"] = [f("file.mkdir", path="new/deep"), f("file.mkdir", path="new/deep"), f("file.mkdir", path="dir/a.txt")]
    out["rename"] = f("file.rename", oldPath="dir/a.txt", newPath="moved/b.txt")
    out["renameErrors"] = [f("file.rename", oldPath="nope", newPath="x"), f("file.rename", oldPath="moved/b.txt", newPath="bin.dat")]
    out["delete"] = [f("file.delete", path="moved/b.txt"), f("file.delete", path="moved/b.txt"), f("file.delete", path="new")]
    os.symlink(scratch, os.path.join(wt, "escape"))
    out["errors"] = {
        "traversal": f("file.read", path="../../etc/passwd"),
        "absoluteOutside": f("file.read", path="/etc/passwd"),
        "symlinkEscape": f("file.write", path="escape/owned.txt", content="x"),
        "missing": f("file.read", path="nope.txt"),
        "directory": f("file.read", path="new"),
        "notUtf8": f("file.read", path="bin.dat"),
        "chunkDir": f("file.readChunk", path="new", offset=0, length=1),
        "chunkZero": f("file.readChunk", path="bin.dat", offset=0, length=0),
        "chunkBig": f("file.readChunk", path="bin.dat", offset=0, length=16 * 1024 * 1024 + 1),
        "noPath": f("file.read"),
        "unknownWs": err(c.call("file.read", {"workspaceId": "ghost", "path": "a"})),
        "badRoot": f("file.read", path="a", gitRootId="wgr-nope"),
    }
    out["errors"]["chunkDir"] = [out["errors"]["chunkDir"][0], out["errors"]["chunkDir"][1], out["errors"]["chunkDir"][2]]
    with open(os.path.join(wt, "blob.txt"), "w") as h:
        h.write("hello")
    subprocess.run(["git", "-C", wt, "add", "blob.txt"], check=True)
    subprocess.run(["git", "-C", wt, "-c", "user.name=p", "-c", "user.email=p@x", "commit", "-q", "-m", "blob"], check=True)
    out["showFileChunk"] = {
        "window": f("git.showFileChunk", filePath="blob.txt", ref="HEAD", offset=1, length=3),
        "past": f("git.showFileChunk", filePath="blob.txt", ref="HEAD", offset=9, length=3),
        "missingPath": f("git.showFileChunk", filePath="nope.txt", ref="HEAD", offset=0, length=3),
        "unknownWs": err(c.call("git.showFileChunk", {"workspaceId": "ghost", "filePath": "a", "ref": "HEAD", "offset": 0, "length": 1})),
        "zero": err(c.call("git.showFileChunk", {"workspaceId": "ghost", "filePath": "a", "ref": "HEAD", "offset": 0, "length": 0})),
        "noRef": f("git.showFileChunk", filePath="blob.txt", offset=0, length=1),
        "negative": f("git.showFileChunk", filePath="blob.txt", ref="HEAD", offset=-1, length=1),
    }
    chief = lambda m, **p: err(c.call(m, {"workspaceId": "__chief__", **p}))
    out["chief"] = [chief("file.write", path="notes.md", content="hi"), chief("file.read", path="notes.md")]
    print(json.dumps(out))


if __name__ == "__main__":
    main()
