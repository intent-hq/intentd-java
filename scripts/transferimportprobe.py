#!/usr/bin/env python3
"""Workspace import (workspace.import.*): a round trip on one daemon (export, finalize, delete the
source, import): the workspace, notes, attachment file, agent and conversation (human author
snapshot) come back, the checkout is materialized from the bundle with the exact staged /
unstaged / untracked state, the credential-free remote, its tracking ref and the upstream; the
begin / chunk / commit refusals (version, chief, collision, sizes, checksum, gaps), multi-chunk
staging and abort. Args: sock, scratch dir."""
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

ENV = dict(os.environ, GIT_AUTHOR_NAME="T", GIT_AUTHOR_EMAIL="t@e", GIT_COMMITTER_NAME="T", GIT_COMMITTER_EMAIL="t@e",
           GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")


def git(cwd, *args):
    return subprocess.run(["git", "-c", "init.defaultBranch=main", *args], cwd=cwd, env=ENV, check=True, capture_output=True, text=True).stdout.strip()


def main():
    c = Conn(sys.argv[1])
    sub = Conn(sys.argv[1])
    sub.call("events.subscribe", {"eventTypes": ["workspace:transfer:*", "agent:idle"]})
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    root = tempfile.mkdtemp(prefix="timport-")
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
    ws = call("workspace.create", title="Round trip", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    call("note.create", workspaceId=ws, title="Carried note", content="carried body")
    call("file.placeAttachment", workspaceId=ws, fileName="att.txt", data=base64.b64encode(b"attached").decode(), mimeType="text/plain")
    agent = call("agent.create", workspaceId=ws, provider="mock", name="Traveller")["agent"]["id"]
    call("agent.sendMessage", agentId=agent, workspaceId=ws, content="hello before the move")
    deadline = time.time() + 60
    while time.time() < deadline and not any(e["event"]["type"] == "agent:idle" and e["event"]["data"].get("agentId") == agent for e in sub.events(0.5)):
        pass
    eid = call("workspace.export.start", workspaceId=ws)["exportId"]
    ready = None
    deadline = time.time() + 60
    while time.time() < deadline and ready is None:
        for e in sub.events(0.5):
            if e["event"]["type"] in ("workspace:transfer:ready", "workspace:transfer:failed") and e["event"]["data"].get("exportId") == eid:
                ready = e["event"]
    if ready["type"] != "workspace:transfer:ready":
        print(json.dumps({"exportFailed": ready["data"]}))
        return
    data = b"".join(base64.b64decode(call("workspace.export.read", exportId=eid, seq=s)["data"]) for s in range(ready["data"]["totalChunks"]))
    manifest = ready["data"]["manifest"]
    sha = hashlib.sha256(data).hexdigest()
    call("workspace.export.finalize", exportId=eid)
    out = {}
    out["collision"] = call("workspace.import.begin", manifest=manifest, archiveSizeBytes=len(data), archiveSha256=sha)[1].replace(ws, "WS")
    call("workspace.delete", workspaceId=ws)
    bad = lambda **kw: call("workspace.import.begin", **{"manifest": manifest, "archiveSizeBytes": len(data), "archiveSha256": sha, **kw})
    out["beginErrors"] = [bad(manifest=dict(manifest, creatingIntentdVersion="9.9.9")), bad(manifest=dict(manifest, formatVersion=7)),
                          bad(manifest=dict(manifest, workspaceId="__chief__")), bad(archiveSizeBytes=0), bad(archiveSha256="xyz"),
                          bad(manifest={"formatVersion": 2}), call("workspace.import.begin", archiveSizeBytes=1, archiveSha256=sha)]
    b1 = bad()
    out["begin"] = [sorted(b1), b1["maxChunkBytes"], b1["importId"].startswith("import-")]
    iid = b1["importId"]
    out["second"] = bad()[1].replace(ws, "WS")
    half = len(data) // 2
    out["chunks"] = [call("workspace.import.chunk", importId=iid, seq=1, data=base64.b64encode(data[half:]).decode())["receivedBytes"] == len(data) - half,
                     call("workspace.import.commit", importId=iid)[1].replace(str(len(data) - half), "N").replace(str(len(data)), "TOTAL"),
                     call("workspace.import.chunk", importId=iid, seq=2, data=base64.b64encode(data).decode())[1].split(" bytes")[0].startswith("invalid params: received"),
                     call("workspace.import.chunk", importId=iid, seq=0, data="!!")[0],
                     call("workspace.import.chunk", importId="import-nope", seq=0, data="eA=="),
                     call("workspace.import.chunk", importId=iid, seq=0, data=base64.b64encode(data[:half]).decode())["receivedBytes"] == len(data)]
    done = call("workspace.import.commit", importId=iid)
    if not isinstance(done, dict):
        print(json.dumps({"commitFailed": done}))
        return
    w = done["workspace"]
    out["commit"] = [sorted(done), done["importedRows"] > 5, done["interruptedAgents"], sorted(done["rehydrated"]), w["id"] == ws, w["title"],
                     w["repositoryPath"].endswith("/" + ws + "/repo"), w.get("checkoutMode")]
    checkout = w["repositoryPath"]
    out["git"] = [git(checkout, "status", "--porcelain") == git(repo, "status", "--porcelain"), git(checkout, "status", "--porcelain"), git(checkout, "remote", "get-url", "origin"),
                  git(checkout, "config", "branch.main.merge"), git(checkout, "rev-parse", "refs/remotes/origin/main") == git(repo, "rev-parse", "refs/remotes/origin/main"),
                  git(checkout, "log", "-1", "--format=%s"), git(checkout, "for-each-ref", "refs/intent/")]
    notes = call("note.list", workspaceId=ws)
    out["notes"] = sorted(n["title"] for n in (notes["notes"] if isinstance(notes, dict) else []))
    att = [os.path.join(dp, f) for dp, _, fs in os.walk(os.path.join(checkout, ".intent")) for f in fs]
    out["attachment"] = sorted(os.path.relpath(p, checkout) for p in att)
    agents = call("agent.list", workspaceId=ws)
    out["agents"] = [[a["name"], a["status"]] for a in (agents["agents"] if isinstance(agents, dict) else [])]
    conv = call("agent.getConversation", agentId=agent, workspaceId=ws)
    msgs = conv["messages"] if isinstance(conv, dict) else []
    author = lambda md: None if md is None else dict(md, sourcePrincipalId=bool(md.get("sourcePrincipalId")))
    out["conversation"] = [[m["role"], author((m.get("metadata") or {}).get("humanAuthor"))] for m in msgs][:2]
    listed, token = [], None
    while True:
        page = call("workspace.list", **({"nextToken": token} if token else {}))
        listed += [x["id"] for x in page["workspaces"]]
        token = page.get("nextToken")
        if not token:
            break
    out["listed"] = ws in listed
    b2 = bad(manifest=dict(manifest, workspaceId="ws-other"))
    out["otherId"] = b2 if not isinstance(b2, dict) else "begun"
    iid2 = b2["importId"] if isinstance(b2, dict) else None
    if iid2:
        call("workspace.import.chunk", importId=iid2, seq=0, data=base64.b64encode(data).decode())
        out["mismatch"] = call("workspace.import.commit", importId=iid2)
        out["abort"] = [call("workspace.import.abort", importId=iid2), call("workspace.import.abort", importId=iid2)]
    b3 = bad(manifest=dict(manifest, workspaceId="ws-third"), archiveSha256="0" * 64)
    if isinstance(b3, dict):
        call("workspace.import.chunk", importId=b3["importId"], seq=0, data=base64.b64encode(data).decode())
        out["checksum"] = call("workspace.import.commit", importId=b3["importId"])[1].split(", got")[0]
        call("workspace.import.abort", importId=b3["importId"])
    shutil.rmtree(root, ignore_errors=True)
    shutil.rmtree(os.path.dirname(checkout), ignore_errors=True)
    print(json.dumps(out).replace(ws, "WS").replace(iid, "IID") .replace(iid2 or "IID2", "IID2"))


if __name__ == "__main__":
    main()
