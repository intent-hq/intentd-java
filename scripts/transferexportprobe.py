#!/usr/bin/env python3
"""Workspace export (workspace.export.*): start, the workspace:transfer:* events (stages, ready
with manifest / size / checksum / chunks), chunked reads (checksum verified, seq checks), the
archive layout (manifest, rows, attachments, git bundle and refs with the WIP snapshot and the
remote state), the WIP snapshot kept until finalize and unwound after, abort, a second concurrent
export, finalize with a status message and archiving. Args: sock, scratch dir."""
import base64
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

ENV = dict(os.environ, GIT_AUTHOR_NAME="T", GIT_AUTHOR_EMAIL="t@e", GIT_COMMITTER_NAME="T", GIT_COMMITTER_EMAIL="t@e",
           GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")


def git(cwd, *args):
    return subprocess.run(["git", "-c", "init.defaultBranch=main", *args], cwd=cwd, env=ENV, check=True, capture_output=True, text=True).stdout.strip()


def wait_events(sub, export_id, want, timeout=60):
    got = []
    deadline = time.time() + timeout
    while time.time() < deadline:
        for e in sub.events(0.5):
            ev = e["event"]
            if ev["data"].get("exportId") == export_id:
                got.append(ev)
                if ev["type"] in want:
                    return got
    return got


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["workspace:transfer:*"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    root = tempfile.mkdtemp(prefix="texport-")
    origin = os.path.join(root, "origin.git")
    git(root, "init", "-q", "--bare", origin)
    repo = os.path.join(root, "repo")
    os.makedirs(repo)
    git(repo, "init", "-q")
    open(os.path.join(repo, "a.txt"), "w").write("a")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "remote", "add", "origin", "https://user:token@example.com/o/r.git")
    git(repo, "push", "-q", origin, "main:refs/heads/main")
    git(repo, "fetch", "-q", origin, "+refs/heads/main:refs/remotes/origin/main")
    git(repo, "config", "branch.main.remote", "origin")
    git(repo, "config", "branch.main.merge", "refs/heads/main")
    open(os.path.join(repo, "a.txt"), "w").write("staged")
    git(repo, "add", "a.txt")
    open(os.path.join(repo, "a.txt"), "a").write(" and unstaged")
    open(os.path.join(repo, "new.txt"), "w").write("untracked")
    status_before = git(repo, "status", "--porcelain")
    head_before = git(repo, "rev-parse", "HEAD")
    ws = call("workspace.create", title="Export", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    call("note.create", workspaceId=ws, title="Exported note", content="body")
    placed = call("file.placeAttachment", workspaceId=ws, fileName="att.txt", data=base64.b64encode(b"attached").decode(), mimeType="text/plain")
    out = {}
    start = call("workspace.export.start", workspaceId=ws)
    out["start"] = [sorted(start), start["maxChunkBytes"], start["exportId"].startswith("export-")]
    eid = start["exportId"]
    out["second"] = call("workspace.export.start", workspaceId=ws)[1].replace(eid, "EID")
    evs = wait_events(sub, eid, ["workspace:transfer:ready", "workspace:transfer:failed"])
    out["stages"] = [(e["type"], e["data"].get("stage"), "bytesWritten" in e["data"]) for e in evs]
    ready = evs[-1]["data"]
    if evs[-1]["type"] != "workspace:transfer:ready":
        print(json.dumps({"failed": ready}))
        return
    out["ready"] = [sorted(ready), ready["totalChunks"], ready["maxChunkBytes"], ready["manifest"]["workspaceId"] == ws]
    out["wipWhileReady"] = [git(repo, "rev-parse", "HEAD") != head_before, git(repo, "log", "-1", "--format=%s")]
    chunks = []
    for seq in range(ready["totalChunks"]):
        chunks.append(base64.b64decode(call("workspace.export.read", exportId=eid, seq=seq)["data"]))
    data = b"".join(chunks)
    out["checksum"] = [len(data) == ready["archiveSizeBytes"], hashlib.sha256(data).hexdigest() == ready["archiveSha256"]]
    out["readErrors"] = [call("workspace.export.read", exportId=eid, seq=99), call("workspace.export.read", exportId="export-nope", seq=0)]
    z = zipfile.ZipFile(io.BytesIO(data))
    names = z.namelist()
    out["entries"] = [n for n in names if not n.startswith("attachments/")] + [[z.read(n).decode() for n in names if n.startswith("attachments/")]]
    manifest = json.loads(z.read("manifest.json"))
    out["manifestMatches"] = manifest == ready["manifest"]
    rows = {n[5:-6]: [json.loads(l) for l in z.read(n).decode().splitlines()] for n in names if n.startswith("rows/")}
    out["rows"] = sorted((t, len(r)) for t, r in rows.items())
    refs = json.loads(z.read("git/refs.json"))
    remote = refs["remotes"][0]
    out["refs"] = [sorted(refs), refs["workspaceBranch"], refs["workspaceBundleRef"], "workspaceWipCommitSha" in refs, refs["sandboxes"], refs["submodules"],
                   [remote["name"], remote["url"], remote["fetchRefspecs"], [(t["refName"], t["bundleRef"].startswith("refs/intent/transfer/" + ws + "/remotes/")) for t in remote["trackingRefs"]]],
                   refs.get("workspaceUpstream")]
    bundle = os.path.join(root, "repo.bundle")
    open(bundle, "wb").write(z.read("git/repo.bundle"))
    heads = git(root, "bundle", "list-heads", bundle).splitlines()
    out["bundle"] = sorted(h.split(" ", 1)[1].replace(ws, "WS").split("/remotes/")[0] for h in heads)
    out["tempRefsGone"] = git(repo, "for-each-ref", "refs/intent/")
    fin = call("workspace.export.finalize", exportId=eid, finalStatusMessage="Moved to another machine", archiveSource=True)
    out["finalize"] = [fin["finalized"], fin["workspace"]["statusMessage"], fin["workspace"]["status"]]
    out["unwound"] = [git(repo, "rev-parse", "HEAD") == head_before, git(repo, "status", "--porcelain") == status_before]
    out["after"] = [call("workspace.export.read", exportId=eid, seq=0), call("workspace.export.finalize", exportId=eid),
                    call("workspace.export.abort", exportId=eid)]
    ws2 = call("workspace.create", title="Abort", repositoryPath=os.path.join(root, "plain"), skipWorktree=True, isNewRepo=True)
    ws2 = ws2["workspace"]["id"] if isinstance(ws2, dict) else None
    if ws2:
        s2 = call("workspace.export.start", workspaceId=ws2)
        out["abort"] = call("workspace.export.abort", exportId=s2["exportId"])["aborted"]
        evs2 = wait_events(sub, s2["exportId"], ["workspace:transfer:ready", "workspace:transfer:failed"], timeout=5)
        out["abortEvents"] = sorted(set(e["type"] for e in evs2) - {"workspace:transfer:progress"})
        out["abortedRead"] = call("workspace.export.read", exportId=s2["exportId"], seq=0)
    out["errors"] = [call("workspace.export.start", workspaceId="__chief__"), call("workspace.export.start", workspaceId="nope"),
                     call("workspace.export.abort", exportId="export-nope")]
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(ws, "WS").replace(eid, "EID"))


if __name__ == "__main__":
    main()
