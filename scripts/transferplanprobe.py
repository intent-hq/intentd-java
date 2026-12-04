#!/usr/bin/env python3
"""Workspace transfer plan (workspace.transfer.plan): the manifest (format version, tables with row
counts, assets, attachments, git summary), unpublished submodules (carried, published ancestors),
dirty files, nested repos, the size estimate and the warnings; the chief and unknown workspaces.
Args: sock, scratch dir."""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402

ENV = dict(os.environ, GIT_AUTHOR_NAME="T", GIT_AUTHOR_EMAIL="t@e", GIT_COMMITTER_NAME="T", GIT_COMMITTER_EMAIL="t@e",
           GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")


def git(cwd, *args):
    return subprocess.run(["git", "-c", "protocol.file.allow=always", "-c", "init.defaultBranch=main", *args], cwd=cwd, env=ENV,
                          check=True, capture_output=True, text=True).stdout.strip()


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"]] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    root = tempfile.mkdtemp(prefix="tplan-")
    upstream = os.path.join(root, "sub-upstream")
    os.makedirs(upstream)
    git(upstream, "init", "-q")
    open(os.path.join(upstream, "s.txt"), "w").write("s")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "sub base")
    repo = os.path.join(root, "repo")
    os.makedirs(repo)
    git(repo, "init", "-q")
    open(os.path.join(repo, "a.txt"), "w").write("a")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "submodule", "add", "-q", upstream, "sub")
    git(repo, "commit", "-q", "-m", "add sub")
    sub = os.path.join(repo, "sub")
    open(os.path.join(sub, "t.txt"), "w").write("local only")
    git(sub, "add", "-A")
    git(sub, "commit", "-q", "-m", "unpublished")
    sub_sha = git(sub, "rev-parse", "HEAD")
    git(repo, "add", "sub")
    open(os.path.join(repo, "a.txt"), "w").write("changed")
    open(os.path.join(repo, "new.txt"), "w").write("new")
    os.makedirs(os.path.join(repo, "nested"))
    git(os.path.join(repo, "nested"), "init", "-q")
    ws = call("workspace.create", title="Transfer", repositoryPath=repo, skipWorktree=True)["workspace"]["id"]
    call("note.create", workspaceId=ws, title="Plan note", content="hello")
    plan = call("workspace.transfer.plan", workspaceId=ws)["plan"]
    m = plan["manifest"]
    out = {}
    out["shape"] = [sorted(plan), sorted(m), m["formatVersion"], m["workspaceId"] == ws, m["assets"], m["attachments"]]
    out["tables"] = [[t["name"], t["rowCount"], t["approxBytes"] > 0] for t in m["tables"] if t["rowCount"] > 0] + [len(m["tables"])]
    g = m["git"]
    out["git"] = [g["hasRepository"], g["branch"], g["dirtyFiles"], g["sandboxBranches"],
                  [dict(s, commitSha=s["commitSha"] == sub_sha) for s in g["submodules"]]]
    out["warnings"] = [[w["code"], re.sub(r"~[0-9.]+ [KMGT]?B", "~SIZE", w["message"]).replace(sub_sha[:7], "SHA7")] for w in plan["warnings"]]
    out["sizes"] = [plan["totalSizeBytes"] == plan["dbRowBytes"] + plan["assetBytes"] + plan["attachmentBytes"] + plan["estimatedGitBundleBytes"],
                    plan["dbRowBytes"] > 0, plan["estimatedGitBundleBytes"] > 0, plan["assetBytes"], plan["attachmentBytes"]]
    plain = os.path.join(root, "plain")
    os.makedirs(plain)
    ws2 = call("workspace.create", title="Plain", repositoryPath=plain, skipWorktree=True)
    ws2 = ws2["workspace"]["id"] if isinstance(ws2, dict) else None
    p2 = call("workspace.transfer.plan", workspaceId=ws2)["plan"] if ws2 else None
    out["plain"] = [p2["manifest"]["git"], p2["warnings"], p2["estimatedGitBundleBytes"]] if p2 else "no plain workspace"
    out["errors"] = [call("workspace.transfer.plan", workspaceId="__chief__"), call("workspace.transfer.plan", workspaceId="nope"),
                     call("workspace.transfer.plan")]
    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps(out).replace(ws, "WS"))


if __name__ == "__main__":
    main()
