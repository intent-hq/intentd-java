#!/usr/bin/env python3
"""accept-changes.*: getStatus, prepare, execute (commit with push, create-pr without a forge,
merge to trunk, undo-commit, reset-to-trunk with and without local changes), addRemote and
mergePR errors, against a repo with a bare origin. Args: sock, scratch dir."""
import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def main():
    c = Conn(sys.argv[1])
    res = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    call = lambda m, **p: res(c.call(m, p))
    os.makedirs(sys.argv[2], exist_ok=True)
    root = tempfile.mkdtemp(dir=sys.argv[2])
    bare = os.path.join(root, "origin.git")
    repo = os.path.join(root, "repo")
    git("init", "-q", "--bare", "-b", "main", bare)
    git("init", "-q", "-b", "main", repo)
    git("config", "user.name", "Probe", cwd=repo)
    git("config", "user.email", "probe@example.com", cwd=repo)
    with open(os.path.join(repo, "README.md"), "w") as f:
        f.write("hello\n")
    git("add", ".", cwd=repo)
    git("commit", "-q", "-m", "init", cwd=repo)
    git("remote", "add", "origin", bare, cwd=repo)
    git("push", "-q", "origin", "main", cwd=repo)
    git("fetch", "-q", "origin", cwd=repo)
    created = call("workspace.create", title="Accept", repositoryPath=repo, skipWorktree=True)["workspace"]
    ws = created["id"]
    # The accept flow pushes and merges the workspace's recorded branch: check it out.
    git("checkout", "-q", "-b", created["branch"], cwd=repo)
    ex = lambda action, **p: call("accept-changes.execute", workspaceId=ws, action=action, **p)
    steps = lambda r: [[s["id"], s["status"], s.get("error")] for s in r["steps"]] if isinstance(r, dict) else r
    out = {}
    s0 = call("accept-changes.getStatus", workspaceId=ws)
    out["status0"] = [s0["branch"], s0["trunkBranch"], s0["hasRemote"], s0["isPushed"], s0["aheadOfTrunk"], s0["uncommittedCount"],
                      s0["owner"], s0["existingPR"], s0["historyIdentity"].startswith("v1:"), sorted(s0)]
    with open(os.path.join(repo, "a.txt"), "w") as f:
        f.write("one\ntwo\n")
    p = call("accept-changes.prepare", workspaceId=ws, action="commit")
    out["prepare"] = [p["valid"], p["filesCount"], p["files"], p["suggestedCommitMessage"], p["suggestedPRTitle"], p["errors"]]
    r = ex("commit")
    out["noMessage"] = [r["success"], steps(r), r.get("error")]
    r = ex("commit", commitMessage="Add a", options={"stageUnstaged": True, "pushAfterCommit": True})
    head = git("rev-parse", "HEAD", cwd=repo)
    out["commit"] = [r["success"], steps(r), r.get("result", {}).get("commitHash") == head, r.get("result", {}).get("pushedSha") == head,
                     git("rev-parse", "refs/heads/" + created["branch"], cwd=bare) == head]
    s1 = call("accept-changes.getStatus", workspaceId=ws)
    out["status1"] = [s1["isPushed"], s1["aheadOfTrunk"], s1["behindTrunk"], [[m["message"], m["isPushed"]] for m in s1["localCommits"]],
                      s1["historyIdentity"] != s0["historyIdentity"]]
    p = call("accept-changes.prepare", workspaceId=ws, action="push")
    out["preparePush"] = [p["valid"], p["filesCount"], p["additions"], p["suggestedCommitMessage"], p["suggestedPRTitle"]]
    r = ex("create-pr")
    out["createPr"] = [r["success"], steps(r), r.get("error")]
    r = ex("merge")
    out["merge"] = [r["success"], steps(r), r["result"]["mergeCommitHash"] == head, git("rev-parse", "refs/heads/main", cwd=bare) == head]
    with open(os.path.join(repo, "b.txt"), "w") as f:
        f.write("b\n")
    r = ex("commit", commitMessage="Add b", options={"stageUnstaged": True})
    r = ex("undo-commit", upToCommitHash=head)
    s2 = call("accept-changes.getStatus", workspaceId=ws)
    out["undo"] = [r["success"], steps(r), git("rev-parse", "HEAD", cwd=repo) == head, s2["stagedCount"], s2["uncommittedCount"]]
    r = ex("undo-commit")
    out["undoNoHash"] = [r["success"], r["steps"], r.get("error")]
    r = ex("reset-to-trunk")
    out["resetDirty"] = [r["success"], steps(r), r.get("error")]
    git("reset", "-q", "--hard", cwd=repo)
    git("clean", "-qfd", cwd=repo)
    r = ex("reset-to-trunk")
    out["reset"] = [r["success"], steps(r), r["result"]["newHeadSha"] == git("rev-parse", "origin/main", cwd=repo)]
    out["errors"] = [
        ex("bogus"),
        call("accept-changes.prepare", workspaceId=ws, action="bogus"),
        call("accept-changes.prepare", workspaceId=ws),
        call("accept-changes.getStatus"),
        call("accept-changes.addRemote", workspaceId=ws, remoteUrl="not a url"),
        call("accept-changes.addRemote", workspaceId=ws, remoteUrl="  "),
        call("accept-changes.addRemote", workspaceId=ws, remoteUrl="https://example.com/x.git"),
        call("accept-changes.mergePR", workspaceId=ws, prNumber=3),
        call("accept-changes.mergePR", workspaceId=ws),
        call("accept-changes.mergePR", workspaceId=ws, prNumber=3, mergeMethod="fast"),
    ]
    plain = tempfile.mkdtemp(dir=root)
    pws = call("workspace.create", title="Plain", repositoryPath=plain, skipWorktree=True)
    pid = pws["workspace"]["id"] if isinstance(pws, dict) else None
    if pid:
        a = call("accept-changes.addRemote", workspaceId=pid, remoteUrl="git@github.com:octo/hello.git")
        out["addRemote"] = [a["hasRemote"], a["remoteUrl"], a["owner"], a["repo"], a["branch"] == pws["workspace"]["branch"],
                            git("log", "--format=%s", cwd=plain)] if isinstance(a, dict) else a
    print(json.dumps(out).replace(ws, "WS").replace(created["branch"], "BRANCH"))


if __name__ == "__main__":
    main()
