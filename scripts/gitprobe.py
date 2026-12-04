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
    data_dir = sys.argv[4] if len(sys.argv) > 4 else None
    origin, repo, other = (os.path.join(scratch, n) for n in ("origin.git", "My Repo", "other"))
    git(scratch, "init", "-q", "--bare", "-b", "main", origin)
    git(scratch, "clone", "-q", origin, repo)
    git(repo, "commit", "-q", "--allow-empty", "-m", "one")
    git(repo, "push", "-q", "origin", "main")
    head = git(repo, "rev-parse", "HEAD")

    c = Conn(sock)
    err = lambda r: [r["error"]["code"], r["error"]["message"], r["error"].get("data")] if "error" in r else r["result"]
    create = lambda **p: c.call("workspace.create", p)

    w1 = create(title="  Fix it ", repositoryPath=repo, initialAgent={"prompt": "Fix the login bug", "provider": "mock"})["result"]["workspace"]
    wt = w1.get("worktreePath", "")
    meta = json.load(open(os.path.join(root, w1["id"], ".workspace", "workspace.json")))
    first = {
        "id": w1["id"], "branch": w1["branch"], "title": w1["title"], "checkoutMode": w1.get("checkoutMode"),
        "worktree": wt == os.path.join(root, w1["id"], "my-repo"),
        "onBranch": git(wt, "rev-parse", "--abbrev-ref", "HEAD") if wt else None,
        "baseIsHead": w1.get("baseCommitSha") == head,
        "meta": [meta["managedBy"], meta["id"], meta["changesets"], meta["timeline"], meta["conversationInfo"]],
    }
    w2 = create(repositoryPath=repo, initialAgent={"prompt": "Fix the login bug", "provider": "mock"})["result"]["workspace"]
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
    w4 = create(initialAgent={"prompt": "Fix the login bug", "provider": "mock"})["result"]["workspace"]
    plain = {"id": w4["id"], "branch": w4["branch"], "noWorktree": "worktreePath" not in w4 and "checkoutMode" not in w4}

    remote_ws = create(repositoryPath=repo, isRemote=True, branch="r")["result"]["workspace"]
    errors = {
        "parent": err(create(parentWorkspaceId="ghost")),
        "blankParent": err(create(parentWorkspaceId="  ")),
        "badTitle": err(create(title=3)),
        "remoteNoWorktree": "worktreePath" not in remote_ws,
    }
    # git.status / git.changes on the first workspace's worktree.
    with open(os.path.join(wt, "new.txt"), "w") as f:
        f.write("n\n")
    with open(os.path.join(wt, "staged.txt"), "w") as f:
        f.write("s\n")
    git(wt, "add", "staged.txt")
    st = c.call("git.status", {"workspaceId": w1["id"]})["result"]
    status = {
        "keys": list(st), "branch": st["branch"], "files": st["files"], "flags": [st["hasUncommittedChanges"], st["hasUntrackedFiles"]],
        "upstream": [st["hasUpstream"], "unpushedCount" in st],
        "changes": c.call("git.changes", {"workspaceId": w1["id"], "gitRootId": " "})["result"],
        "unknownWs": c.call("git.status", {"workspaceId": "ghost"})["result"],
        "noRepo": c.call("git.changes", {"workspaceId": w4["id"]})["result"],
        "badRoot": err(c.call("git.status", {"workspaceId": w1["id"], "gitRootId": "wgr-x"})),
        "noWs": err(c.call("git.status", {})),
    }
    # git.stage / git.unstage / git.discard on the first worktree (new.txt untracked, staged.txt staged).
    op = lambda m, **p: err(c.call(m, {"workspaceId": w1["id"], **p}))
    porcelain = lambda: git(wt, "status", "--porcelain").splitlines()
    with open(os.path.join(wt, "README.md"), "a") as f:
        f.write("edit\n")
    stage = {
        "csv": op("git.stage", paths="new.txt, README.md"), "afterStage": porcelain(),
        "unstage": op("git.unstage", paths=["new.txt"]), "afterUnstage": porcelain(),
        "discard": op("git.discard", paths=["README.md", "new.txt"]), "afterDiscard": porcelain(),
        "errors": [op("git.stage", paths="."), op("git.stage", paths=["src", "*"]), op("git.stage", paths=" , "),
                   op("git.discard", paths=["*"]), op("git.discard", paths=[]), op("git.stage", paths=["../x"]),
                   op("git.stage", paths=["nope.txt"]), op("git.stage"), err(c.call("git.stage", {"workspaceId": "ghost", "paths": ["a"]})),
                   err(c.call("git.discard", {"workspaceId": w4["id"], "paths": ["a"]}))],
    }
    # git.commits / git.commitDetails: two commits on the worktree branch, one with trailers.
    git(wt, "commit", "-qm", "feat: add files\n\nBody line\nAgent-Id: agent-1\nLinked-Note-Id: note-9")
    with open(os.path.join(wt, "staged.txt"), "a") as f:
        f.write("more\nlines\n")
    git(wt, "commit", "-qam", "fix: second")
    page1 = c.call("git.commits", {"workspaceId": w1["id"], "limit": 2})["result"]
    page2 = c.call("git.commits", {"workspaceId": w1["id"], "page": {"limit": 2, "continuationToken": page1["nextToken"]}})["result"]
    first_hash = page1["items"][1]["hash"]
    details = c.call("git.commitDetails", {"workspaceId": w1["id"], "commitHash": "HEAD~1"})["result"]
    history = {
        "page1": [{k: v for k, v in i.items() if k not in ("hash", "sha", "date")} for i in page1["items"]],
        "shaIsPrefix": all(i["sha"] == i["hash"][:7] for i in page1["items"]), "dateZ": page1["items"][0]["date"].endswith("Z"),
        "token": page1["nextToken"], "page2": [i["message"] for i in page2["items"]], "page2Token": page2["nextToken"],
        "details": {**details, "commitHash": details["commitHash"] == first_hash, "date": None},
        "unknown": c.call("git.commitDetails", {"workspaceId": w1["id"], "commitHash": "nope"})["result"],
        "noRepo": c.call("git.commits", {"workspaceId": w4["id"]})["result"],
        "badToken": len(c.call("git.commits", {"workspaceId": w1["id"], "nextToken": "garbage"})["result"]["items"]),
        "noHash": err(c.call("git.commitDetails", {"workspaceId": w1["id"]})),
    }
    # git.showFile: content at a ref, the index, missing paths, trees, bad refs, bounded reads.
    os.makedirs(os.path.join(wt, "sub"), exist_ok=True)
    with open(os.path.join(wt, "sub", "x.txt"), "w") as f:
        f.write("idx\u00e9\n")
    git(wt, "add", "sub/x.txt")
    show = lambda **p: err(c.call("git.showFile", {"workspaceId": w1["id"], **p}))
    showfile = {
        "head": show(filePath="staged.txt", ref="HEAD"), "prev": show(filePath=os.path.join(wt, "staged.txt"), ref="HEAD~1"),
        "index": show(filePath="sub/x.txt", ref=":0"), "missing": show(filePath="nope.txt", ref="HEAD"),
        "tree": show(filePath="sub", ref=":0"), "dir": show(filePath="README.md/x", ref="HEAD"),
        "badRef": show(filePath="staged.txt", ref="nope"), "bounded": show(filePath="staged.txt", ref="HEAD", maxBytes=5),
        "badMax": show(filePath="staged.txt", ref="HEAD", maxBytes=0), "noRef": show(filePath="a"),
        "noRepo": err(c.call("git.showFile", {"workspaceId": w4["id"], "filePath": "a", "ref": "HEAD"})),
    }
    # git.numstat: staged / unstaged / HEAD-to-worktree counts, a branch base, and the fallbacks.
    with open(os.path.join(wt, "staged.txt"), "a") as f:
        f.write("x\ny\n")
    ns = lambda **p: err(c.call("git.numstat", {"workspaceId": w1["id"], **p}))
    numstat = {
        "staged": ns(staged=True), "unstaged": ns(staged=False), "all": ns(), "paths": ns(paths=["staged.txt"]),
        "base": ns(baseRef="main"), "baseSha": ns(baseCommitSha="HEAD~2", targetRef="HEAD~1"), "noBase": ns(baseRef="nope"),
        "noRepo": err(c.call("git.numstat", {"workspaceId": w4["id"]})), "ghost": err(c.call("git.numstat", {"workspaceId": "ghost"})),
    }
    # git.diffs / git.branchDiff: hunks, the EOF marker, packing under maxBytes, nextToken pages.
    with open(os.path.join(wt, "eof.txt"), "w") as f:
        f.write("a\nb")
    dj = lambda **p: c.call("git.diffs", {"workspaceId": w1["id"], **p})
    one = dj(paths=["eof.txt", os.path.join(wt, "staged.txt")])["result"]
    staged_rows = dj(staged=True)["result"]
    commit_rows = dj(commitHash="HEAD~1")["result"]
    pack = os.path.join(scratch, "pack")
    git(scratch, "init", "-q", "-b", "main", pack)
    git(pack, "commit", "-q", "--allow-empty", "-m", "root")
    pw = create(repositoryPath=pack, branch="packing")["result"]["workspace"]
    pwt = pw["worktreePath"]
    with open(os.path.join(pwt, "big.txt"), "w") as f:
        f.write("x" * 70000 + "\n")
    for i in range(2):
        with open(os.path.join(pwt, "mid%d.txt" % i), "w") as f:
            f.write(("y" * 99 + "\n") * 250)
    for i in range(700):
        with open(os.path.join(pwt, "f%03d-%s.txt" % (i, "n" * 40)), "w") as f:
            f.write("line\n")
    pages, token, sizes = [], None, []
    while True:
        r = c.call("git.diffs", {"workspaceId": pw["id"], "maxBytes": 65536, **({"nextToken": token} if token else {})})["result"]
        sizes.append(len(json.dumps(r, separators=(",", ":"), ensure_ascii=False).encode()))
        token = r[-1].get("nextToken") if r and "nextToken" in r[-1] else None
        pages.append([e for e in r if "path" in e])
        if not token or len(pages) > 50:
            break
    rows = [e for p in pages for e in p]
    paths_seen = [e["path"] for e in rows]
    reasons = {}
    for e in rows:
        reasons.setdefault(e.get("truncatedReason", "whole"), []).append(e["path"])
    git(pwt, "add", "-A")
    git(pwt, "commit", "-qm", "files")
    bd = c.call("git.branchDiff", {"workspaceId": pw["id"], "baseCommitSha": "HEAD~1", "paths": ["mid0.txt", "f000-" + "n" * 40 + ".txt"]})["result"]
    diffs = {
        "one": one, "stagedPaths": [r["path"] for r in staged_rows], "commitPaths": [r["path"] for r in commit_rows],
        "pages": len(pages), "allUnderBudget": all(sz <= 65536 for sz in sizes), "eachFileOnce": len(paths_seen) == len(set(paths_seen)) == 703,
        "bigTooLarge": reasons.get("fileTooLarge") == ["big.txt"], "someWhole": len(reasons.get("whole", [])) > 0,
        "branchDiff": [{k: (v if k not in ("oldContent", "newContent") else len(v)) for k, v in e.items()} for e in bd],
        "branchTruncated": [sorted(e) for e in c.call("git.branchDiff", {"workspaceId": pw["id"], "baseCommitSha": "HEAD~1", "paths": ["big.txt"], "maxBytes": 65536})["result"]],
        "errors": [err(dj(paths="x")), err(dj(nextToken="bogus")), err(dj(maxBytes=0)),
                   err(c.call("git.branchDiff", {"workspaceId": w1["id"]})),
                   err(c.call("git.branchDiff", {"workspaceId": w1["id"], "baseRef": "main", "nextToken": "eyJ2IjoxLCJtZXRob2QiOiJnaXQuZGlmZnMiLCJhZnRlciI6ImEifQ"}))],
    }
    # git.agentCommit: path-limited commits, user checkpoints, message cleanup and the errors.
    ac = lambda **p: err(c.call("git.agentCommit", {"workspaceId": w1["id"], **p}))
    no_identity = ac(message="x", files=["eof.txt"])
    git(wt, "config", "user.name", "Probe")
    git(wt, "config", "user.email", "probe@example.com")
    first_commit = ac(message="  add eof\n\n\n\nbody  ", files=["eof.txt"])
    after_first = {"status": git(wt, "status", "--porcelain").splitlines(), "message": git(wt, "log", "-1", "--format=%B"),
                   "author": git(wt, "log", "-1", "--format=%an <%ae>")}
    checkpoint = ac(message="checkpoint", userRequested=True)
    agent_commit = {
        "noIdentity": no_identity, "first": {k: v for k, v in first_commit.items() if k != "hash"}, "afterFirst": after_first,
        "checkpoint": {k: v for k, v in checkpoint.items() if k != "hash"}, "afterCheckpoint": git(wt, "status", "--porcelain").splitlines(),
        "hashIsHead": checkpoint["hash"] == git(wt, "rev-parse", "HEAD"),
        "errors": [ac(message="x", userRequested=True), ac(message="x"), ac(message="x", files=["nope.txt"]), ac(message="x", files=["README.md"]), ac(files=["a"])],
    }
    # Branch writes, lock-file removal and merge-conflict checks on the packing workspace.
    bw = lambda m, **p: err(c.call(m, {"workspaceId": pw["id"], **p}))
    git(pwt, "config", "user.name", "Probe")
    git(pwt, "config", "user.email", "probe@example.com")
    with open(os.path.join(pwt, "mid0.txt"), "w") as f:
        f.write("ours\n")
    git(pwt, "commit", "-qam", "ours")
    lock = git(pwt, "rev-parse", "--absolute-git-dir") + "/index.lock"
    open(lock, "w").close()
    bwrites = {
        "create": bw("git.createBranch", branchName="side", checkout=False), "head1": git(pwt, "rev-parse", "--abbrev-ref", "HEAD"),
        "exists": bw("git.createBranch", branchName="side"), "bad": bw("git.createBranch", branchName="a..b"), "blank": bw("git.createBranch", branchName=" "),
        "lock": bw("git.removeLockFile"), "lockAgain": bw("git.removeLockFile"),
        "checkout": bw("git.checkoutBranch", branchName="side"), "head2": git(pwt, "rev-parse", "--abbrev-ref", "HEAD"),
        "missing": bw("git.checkoutBranch", branchName="nope"),
    }
    with open(os.path.join(pwt, "mid0.txt"), "w") as f:
        f.write("theirs\n")
    git(pwt, "commit", "-qam", "theirs")
    bwrites["conflict"] = bw("git.checkMergeConflicts", targetBranch="packing")
    bwrites["clean"] = bw("git.checkMergeConflicts", targetBranch="side")
    bwrites["rename"] = bw("git.renameBranch", oldBranchName="side", newBranchName=" side2 ")
    bwrites["head3"] = git(pwt, "rev-parse", "--abbrev-ref", "HEAD")
    bwrites["renameMissing"] = bw("git.renameBranch", oldBranchName="ghost", newBranchName="x")
    bwrites["renameSame"] = bw("git.renameBranch", oldBranchName="x", newBranchName="x")
    bwrites["noTarget"] = bw("git.checkMergeConflicts")
    # git.push / git.fetch / git.pull against the bare origin.
    pp = os.path.join(scratch, "pp")
    git(scratch, "clone", "-q", origin, pp)
    nw = create(repositoryPath=pp, branch="pushme", skipBaseRefresh=True)["result"]["workspace"]
    nwt = nw["worktreePath"]
    for d in (nwt, other):
        git(d, "config", "user.name", "Probe")
        git(d, "config", "user.email", "probe@example.com")
    def commit_file(d, name, text, msg):
        with open(os.path.join(d, name), "w") as f:
            f.write(text)
        git(d, "add", name)
        git(d, "commit", "-qm", msg)
    commit_file(nwt, "p1.txt", "one\n", "p1")
    net = lambda m, **p: err(c.call(m, {"workspaceId": nw["id"], **p}))
    pushed = net("git.push")
    network = {"push": {**pushed, "pushedSha": pushed.get("pushedSha") == git(nwt, "rev-parse", "HEAD")},
               "remoteHas": git(origin, "rev-parse", "refs/heads/pushme") == git(nwt, "rev-parse", "HEAD")}
    git(other, "fetch", "-q", "origin")
    git(other, "checkout", "-q", "-b", "pushme", "origin/pushme")
    commit_file(other, "p2.txt", "two\n", "p2")
    git(other, "push", "-q", "origin", "pushme")
    commit_file(nwt, "p3.txt", "three\n", "p3")
    network["rejected"] = net("git.push")
    network["fetch"] = net("git.fetch")
    network["tracking"] = git(nwt, "rev-parse", "origin/pushme") == git(other, "rev-parse", "HEAD")
    with open(os.path.join(nwt, "dirty.txt"), "w") as f:
        f.write("local\n")
    pull = lambda **p: err(c.call("git.pull", {"repoPath": nwt, **p}))
    network["pull"] = pull(branchName="pushme")
    network["afterPull"] = {"log": git(nwt, "log", "--format=%s", "-3").split("\n"), "dirtyKept": os.path.exists(os.path.join(nwt, "dirty.txt")),
                            "stashes": git(nwt, "stash", "list")}
    # The same change already upstream (intentd bug #21): git skips it.
    commit_file(other, "dup.txt", "dup\n", "dup upstream")
    git(other, "push", "-q", "origin", "pushme")
    commit_file(nwt, "dup.txt", "dup\n", "dup local")
    network["alreadyUpstream"] = pull(branchName="pushme")
    network["afterDup"] = git(nwt, "log", "--format=%s", "-2").split("\n")
    network["otherBranch"] = pull(branchName="main")
    network["missingRemote"] = pull(branchName="nope")
    network["blank"] = pull(branchName=" ")
    network["missingWs"] = err(c.call("git.push", {"workspaceId": "ghost"}))
    # git.clone: an immediate ack, then git:clone:progress frames and one git:clone:done.
    sub = Conn(sock)
    sub.call("events.subscribe", {"eventTypes": ["git:clone:*"]})
    clones = os.path.join(scratch, "clones")
    ack = c.call("git.clone", {"url": origin, "parentDir": clones, "requestId": "clone-1"})["result"]
    frames = []
    for _ in range(40):
        frames += [e["event"] for e in sub.events(0.5)]
        if any(f["type"] == "git:clone:done" for f in frames):
            break
    ok_frames = [f for f in frames if f["data"]["requestId"] == "clone-1"]
    bad = c.call("git.clone", {"url": os.path.join(scratch, "missing.git"), "parentDir": clones, "targetName": "bad", "requestId": "clone-2"})["result"]
    for _ in range(40):
        more = [e["event"] for e in sub.events(0.5)]
        frames += more
        if any(f["type"] == "git:clone:done" and f["data"]["requestId"] == "clone-2" for f in frames):
            break
    bad_done = [f["data"] for f in frames if f["type"] == "git:clone:done" and f["data"]["requestId"] == "clone-2"]
    clone = {
        "ack": {**ack, "targetPath": ack["targetPath"].replace(scratch, "<scratch>")},
        "phases": [f["data"]["phase"] for f in ok_frames if f["type"] == "git:clone:progress"][:1] + [f["data"]["phase"] for f in ok_frames if f["type"] == "git:clone:progress"][-1:],
        "progressKeys": sorted(next(f["data"] for f in ok_frames if f["type"] == "git:clone:progress")),
        "done": [f["data"] for f in ok_frames if f["type"] == "git:clone:done"],
        "cloned": os.path.isdir(os.path.join(clones, "origin", ".git")),
        "failed": [{k: (v.replace(scratch, "<scratch>") if isinstance(v, str) else v) for k, v in d.items()} for d in bad_done],
        "badAck": bad["requestId"],
        "errors": [err(c.call("git.clone", {"url": origin, "parentDir": clones})), err(c.call("git.clone", {"url": " ", "parentDir": clones})),
                   err(c.call("git.clone", {"url": origin, "parentDir": clones, "targetName": "a/b"})), err(c.call("git.clone", {"url": origin}))],
    }
    clone["errors"] = [[e[0], e[1].replace(scratch, "<scratch>"), e[2].replace(scratch, "<scratch>") if isinstance(e[2], str) else e[2]] for e in clone["errors"]]
    # gitRoot.list and gitRootId-scoped reads (registration is MCP-only: seed one row directly).
    roots = {"empty": c.call("gitRoot.list", {"workspaceId": w1["id"]})["result"]}
    if data_dir:
        import sqlite3
        db = sqlite3.connect(os.path.join(data_dir, "intentd.db"))
        db.execute("INSERT INTO workspace_git_root (id, workspace_id, path, source, repo_name, registered_by_agent_ids, created_at, updated_at) "
                   "VALUES ('wgr-seeded', ?, ?, 'agent', 'pp', '[\"agent-1\"]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')", (w1["id"], pp))
        db.commit()
        db.close()
        listed = c.call("gitRoot.list", {"workspaceId": w1["id"]})["result"]["gitRoots"]
        roots["listed"] = [{**r, "path": r["path"].replace(scratch, "<scratch>")} for r in listed]
        roots["scopedStatus"] = c.call("git.status", {"workspaceId": w1["id"], "gitRootId": "wgr-seeded"})["result"]["branch"]
        roots["scopedCommits"] = [i["message"] for i in c.call("git.commits", {"workspaceId": w1["id"], "gitRootId": "wgr-seeded", "limit": 1})["result"]["items"]]
        roots["foreign"] = err(c.call("git.status", {"workspaceId": w4["id"], "gitRootId": "wgr-seeded"}))
    roots["missingWs"] = err(c.call("gitRoot.list", {"workspaceId": "ghost"}))
    # workspace.retire / revive (unarchive or restore of a retired workspace).
    rw = create(repositoryPath=pp, branch="retireme", skipBaseRefresh=True)["result"]["workspace"]
    rwt = rw["worktreePath"]
    life = lambda m, wid=None, **p: err(c.call(m, {"workspaceId": wid or rw["id"], **p}))
    retired_raw = life("workspace.retire")
    if isinstance(retired_raw, list):
        print(json.dumps({"retireError": retired_raw}))
        sys.exit(0)
    retired = retired_raw["workspace"]
    branch_list = git(pp, "branch", "--format=%(refname:short)").split()
    retire = {
        "retired": {k: retired.get(k) for k in ("status", "archived", "statusMessage")}, "retiredAt": bool(retired.get("retiredAt")),
        "checkoutGone": not os.path.exists(rwt), "dirGone": not os.path.exists(os.path.join(root, rw["id"])), "branchKept": "retireme" in branch_list,
        "again": life("workspace.retire")["workspace"]["status"],
    }
    revived = life("workspace.unarchive")["workspace"]
    retire["revived"] = {k: revived.get(k) for k in ("status", "archived", "branch", "statusMessage")}
    retire["checkoutBack"] = git(rwt, "rev-parse", "--abbrev-ref", "HEAD") if os.path.exists(rwt) else None
    retire["chief"] = life("workspace.retire", "__chief__")
    retire["noRepo"] = life("workspace.retire", w4["id"])
    pd = create(repositoryPath=pp, branch="pending", skipBaseRefresh=True)["result"]["workspace"]
    c.call("workspace.delete", {"workspaceId": pd["id"], "undoDelayMs": 30000})
    retire["pendingDelete"] = life("workspace.retire", pd["id"])
    c.call("workspace.cancelDelete", {"workspaceId": pd["id"]})
    c.call("workspace.archive", {"workspaceId": pd["id"]})
    retire["restore"] = life("workspace.restore", pd["id"])["workspace"]["status"]
    retire["missing"] = life("workspace.retire", "ghost")
    retire["pendingDelete"] = [retire["pendingDelete"][0], retire["pendingDelete"][1].replace(pd["id"], "<id>"), retire["pendingDelete"][2]]
    retire["noRepo"] = [retire["noRepo"][0], retire["noRepo"][1].replace(w4["id"], "<id>"), retire["noRepo"][2]]
    missing = os.path.join(scratch, "nope")
    branches = {
        "local": c.call("git.getBranches", {"repoPath": repo})["result"],
        "remote": (git(repo, "update-ref", "refs/remotes/origin/zeta", tip), git(repo, "update-ref", "refs/remotes/origin/alpha", tip),
                   git(repo, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/zeta"),
                   c.call("git.getBranches", {"repoPath": repo, "includeRemote": "true"})["result"])[3],
        "status": c.call("git.branchStatus", {"repoPath": wt, "branchName": "login-fix"})["result"],
        "behind": c.call("git.branchStatus", {"repoPath": repo, "branchName": "main"})["result"],
        "url": c.call("git.getRemoteUrl", {"repoPath": repo})["result"]["url"].replace(scratch, "<scratch>"),
        "noRemote": c.call("git.getRemoteUrl", {"repoPath": repo, "remoteName": "upstream"})["result"],
        "errors": [err(c.call("git.getBranches", {"repoPath": missing})), err(c.call("git.getBranches", {"repoPath": scratch})),
                   err(c.call("git.branchStatus", {"branchName": "x"})), err(c.call("git.branchStatus", {"workspaceId": w1["id"], "gitRootId": "wgr-1", "branchName": "x"})),
                   err(c.call("git.branchStatus", {"workspaceId": "ghost", "gitRootId": "wgr-1", "branchName": "x"}))],
    }
    branches["errors"] = [[e[0], e[1].replace(scratch, "<scratch>"), e[2]] for e in branches["errors"]]
    print(json.dumps({"retire": retire, "gitRoots": roots, "clone": clone, "network": network, "branchWrites": bwrites, "agentCommit": agent_commit, "diffs": diffs, "numstat": numstat, "showFile": showfile, "history": history, "stage": stage, "branches": branches, "status": status, "first": first, "second": second, "fetched": fetched, "unresolvable": unresolvable,
                      "checkedOut": checked_out, "noLeftover": leftover, "refresh": refresh, "skipped": skipped,
                      "plain": plain, "cleaned": cleaned, "errors": errors}))


if __name__ == "__main__":
    main()
