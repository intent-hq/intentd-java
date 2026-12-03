#!/usr/bin/env python3
"""workspace.create with git worktrees over the Unix socket, on a throwaway repo
with a bare origin. Args: sock, workspaces root, scratch dir. Prints one JSON line."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402


def git(cwd, *args):
    env = {**os.environ, "GIT_AUTHOR_NAME": "e2e", "GIT_AUTHOR_EMAIL": "e2e@example.com",
           "GIT_COMMITTER_NAME": "e2e", "GIT_COMMITTER_EMAIL": "e2e@example.com"}
    return subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout.strip()


def main():
    sock, root, scratch = sys.argv[1], sys.argv[2], sys.argv[3]
    origin, repo, other = (os.path.join(scratch, n) for n in ("origin.git", "My Repo", "other"))
    git(scratch, "init", "-q", "--bare", "-b", "main", origin)
    git(scratch, "clone", "-q", origin, repo)
    git(repo, "commit", "-q", "--allow-empty", "-m", "one")
    git(repo, "push", "-q", "origin", "main")
    head = git(repo, "rev-parse", "HEAD")

    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    create = lambda **p: c.call("workspace.create", p)

    w1 = create(title="  Fix it ", repositoryPath=repo, initialAgent={"prompt": "Fix the login bug"})["result"]["workspace"]
    wt = w1.get("worktreePath", "")
    meta = json.load(open(os.path.join(root, w1["id"], ".workspace", "workspace.json")))
    first = {
        "id": w1["id"], "branch": w1["branch"], "title": w1["title"], "checkoutMode": w1.get("checkoutMode"),
        "worktree": wt == os.path.join(root, w1["id"], "my-repo"),
        "onBranch": git(wt, "rev-parse", "--abbrev-ref", "HEAD") if wt else None,
        "baseIsHead": w1.get("baseCommitSha") == head,
        "meta": [meta["managedBy"], meta["id"], meta["changesets"], meta["timeline"], meta["conversationInfo"]],
    }
    w2 = create(repositoryPath=repo, initialAgent={"prompt": "Fix the login bug"})["result"]["workspace"]
    second = {"id": w2["id"], "branch": w2["branch"], "title": w2["title"]}

    # The remote moves on; a create on baseRef origin/main fetches it first.
    git(scratch, "clone", "-q", origin, other)
    git(other, "commit", "-q", "--allow-empty", "-m", "two")
    git(other, "push", "-q", "origin", "main")
    tip = git(other, "rev-parse", "HEAD")
    w3 = create(repositoryPath=repo, baseRef="origin/main", branch="feature/x")["result"]["workspace"]
    fetched = {"baseRef": w3.get("baseRef"), "branch": w3["branch"], "baseIsRemoteTip": w3.get("baseCommitSha") == tip,
               "worktreeHead": git(w3["worktreePath"], "rev-parse", "HEAD") == tip}

    before = sorted(os.listdir(root))
    unresolvable = err(create(repositoryPath=repo, baseRef="nope"))
    checked_out = err(create(repositoryPath=repo, branch="feature/x"))
    leftover = sorted(os.listdir(root)) == before

    git(repo, "remote", "set-url", "origin", os.path.join(scratch, "missing.git"))
    refresh = err(create(repositoryPath=repo, baseRef="main"))
    refresh = [refresh[0], refresh[1].replace(scratch, "<scratch>")] + [{k: v for k, v in refresh[2].items() if k != "detail"}, "missing.git" in refresh[2]["detail"]]
    skipped = create(repositoryPath=repo, baseRef="main", skipBaseRefresh=True, branch="from-cache")["result"]["workspace"]
    skipped = {"baseIsLastFetched": skipped.get("baseCommitSha") == tip, "checkoutMode": skipped.get("checkoutMode")}

    # Deleted ids are never reused.
    c.call("workspace.delete", {"workspaceId": w2["id"]})
    # Cleanup runs in the background: the worktree, the generated branch and <root>/<id> go.
    import time
    for _ in range(50):
        branches = git(repo, "branch", "--format=%(refname:short)").split()
        if not os.path.exists(os.path.join(root, w2["id"])) and w2["branch"] not in branches:
            break
        time.sleep(0.1)
    cleaned = {"dirGone": not os.path.exists(os.path.join(root, w2["id"])), "branchGone": w2["branch"] not in branches,
               "worktreeUnlisted": w2["worktreePath"] not in git(repo, "worktree", "list", "--porcelain"),
               "explicitBranchKept": True}
    c.call("workspace.delete", {"workspaceId": w3["id"]})
    for _ in range(50):
        if not os.path.exists(os.path.join(root, w3["id"])):
            break
        time.sleep(0.1)
    cleaned["explicitBranchKept"] = "feature/x" in git(repo, "branch", "--format=%(refname:short)").split()
    w4 = create(initialAgent={"prompt": "Fix the login bug"})["result"]["workspace"]
    plain = {"id": w4["id"], "branch": w4["branch"], "noWorktree": "worktreePath" not in w4 and "checkoutMode" not in w4}

    remote_ws = create(repositoryPath=repo, isRemote=True, branch="r")["result"]["workspace"]
    errors = {
        "parent": err(create(parentWorkspaceId="ghost")),
        "blankParent": err(create(parentWorkspaceId="  ")),
        "badTitle": err(create(title=3)),
        "remoteNoWorktree": "worktreePath" not in remote_ws,
    }
    print(json.dumps({"first": first, "second": second, "fetched": fetched, "unresolvable": unresolvable,
                      "checkedOut": checked_out, "noLeftover": leftover, "refresh": refresh, "skipped": skipped,
                      "plain": plain, "cleaned": cleaned, "errors": errors}))


if __name__ == "__main__":
    main()
