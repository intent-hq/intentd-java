#!/usr/bin/env python3
"""workspace.repositoryContext.* on a second daemon: strict params; capture binds a lease to the
connection, workspace and root filter; a read reports branch, HEAD, remotes (fetch URLs through
ls-remote --get-url, push URLs, credentials redacted), canonical github.com targets (case-folded,
aliases), unresolved endpoints (file transport, unknown instance), and the automatic review
selection; repeated identical reads keep the revision; a changed remote retires the lease (with
the workspace.repositoryContext.retired notice); release is idempotent. Args: binary, scratch."""
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def git(*args, cwd=None):
    env = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@x",
           "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z"}
    return subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True).stdout.strip()


def res(r):
    if "error" in r:
        e = r["error"]
        return [e["code"], e["message"]] + ([e["data"]] if "data" in e else [])
    return r["result"]


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    d2 = os.path.join(scratch, "d2")
    os.makedirs(os.path.join(d2, "home"), exist_ok=True)
    repo = os.path.join(scratch, "repo")
    os.makedirs(repo)
    git("init", "-q", "-b", "main", cwd=repo)
    with open(os.path.join(repo, "a.txt"), "w") as fh:
        fh.write("a\n")
    git("add", ".", cwd=repo)
    git("commit", "-q", "-m", "a", cwd=repo)
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d2, "home"),
                "INTENTD_WORKSPACES_DIR": os.path.join(d2, "workspaces")})
    for k in ("GITLAB_TOKEN", "INTENTD_GITLAB_API_BASE_URI", "INTENTD_TCP_PORT"):
        env.pop(k, None)
    log = open(os.path.join(scratch, "d2.log"), "w")
    out = {}
    ids = {}
    proc, sock = start(binary, d2, env, log)
    try:
        c = Conn(sock)
        call = lambda m, **p: res(c.call(m, p))
        w = call("workspace.create", title="Ctx", branch="ctx/work", repositoryPath=repo)["workspace"]
        ws = ids["WS"] = w["id"]
        wt = w.get("worktreePath") or repo
        out["errors"] = [call("workspace.repositoryContext.capture"), call("workspace.repositoryContext.capture", workspaceId=ws, extra=1),
                         call("workspace.repositoryContext.capture", workspaceId=5),
                         call("workspace.repositoryContext.capture", workspaceId="nope"),
                         call("workspace.repositoryContext.capture", workspaceId=ws, gitRootId="nope"),
                         call("workspace.repositoryContext", workspaceId=ws),
                         call("workspace.repositoryContext", workspaceId=ws, repositoryLifetimeId="nope")]
        cap = call("workspace.repositoryContext.capture", workspaceId=ws)
        if not isinstance(cap, dict):
            raise SystemExit("capture failed: %r" % (cap,))
        ids["LEASE"] = cap["lifetimeId"]
        out["capture"] = cap
        bound = {"workspaceId": ws, "repositoryLifetimeId": cap["lifetimeId"]}
        out["noRemote"] = call("workspace.repositoryContext", **bound)
        call("workspace.repositoryContext.release", **bound)
        git("remote", "add", "origin", "https://user:secret@GitHub.com/Acme/App.git", cwd=wt)
        git("remote", "set-url", "--push", "origin", "git@github.com:acme/app.git", cwd=wt)
        cap = call("workspace.repositoryContext.capture", workspaceId=ws)
        ids["LEASE2"] = cap["lifetimeId"]
        bound = {"workspaceId": ws, "repositoryLifetimeId": cap["lifetimeId"]}
        first = call("workspace.repositoryContext", **bound)
        out["single"] = [first, call("workspace.repositoryContext", **bound)["revision"]]
        out["foreign"] = [res(Conn(sock).call("workspace.repositoryContext", bound)),
                          call("workspace.repositoryContext", **bound, gitRootId="x")]
        git("remote", "add", "fork", "ssh://git@github.com/someone/app", cwd=wt)
        git("remote", "add", "local", "file:///tmp/elsewhere.git", cwd=wt)
        git("remote", "add", "corp", "https://git.corp.example/team/app.git", cwd=wt)
        c.send("workspace.repositoryContext", bound)
        frames = []
        end = time.time() + 5
        while time.time() < end:
            f = c.recv(1)
            if f is None:
                break
            frames.append(f)
            if "id" in f:
                break
        out["changed"] = [res(f) if "id" in f else [f["method"], f["params"]] for f in frames]
        cap = call("workspace.repositoryContext.capture", workspaceId=ws)
        ids["LEASE3"] = cap["lifetimeId"]
        out["retirementSequence"] = cap["retirementSequence"]
        bound = {"workspaceId": ws, "repositoryLifetimeId": cap["lifetimeId"]}
        many = call("workspace.repositoryContext", **bound)
        out["many"] = [many["roots"][0]["remotes"], [t["target"] for t in many["roots"][0]["targets"]],
                       many["roots"][0]["reviewSelection"]]
        out["release"] = [call("workspace.repositoryContext.release", workspaceId=ws, repositoryLifetimeId=cap["lifetimeId"], gitRootId="x"),
                          call("workspace.repositoryContext.release", **bound), call("workspace.repositoryContext.release", **bound),
                          call("workspace.repositoryContext", **bound)]
        sel = lambda m, **p: call("workspace.repositorySelection." + m, **p)
        out["selectionErrors"] = [sel("capture"), sel("capture", workspaceId=ws, gitRootId="x"),
                                  sel("save", workspaceId=ws, selectionId="nope", choice={"mode": "automatic"})]
        a = sel("capture", workspaceId=ws)
        b2 = sel("capture", workspaceId=ws)
        ids["SELA"], ids["SELB"] = a["selectionId"], b2["selectionId"]
        out["selectionCapture"] = a
        sa = {"workspaceId": ws, "selectionId": a["selectionId"]}
        sb = {"workspaceId": ws, "selectionId": b2["selectionId"]}
        out["choiceErrors"] = [sel("save", **sa), sel("save", **sa, choice={"mode": "other"}),
                               sel("save", **sa, choice={"mode": "explicit-remote"}),
                               sel("save", **sa, choice={"mode": "automatic", "x": 1}),
                               sel("save", **sa, choice={"mode": "explicit-remote", "remoteName": " origin"}),
                               sel("reconcile", **sa)]
        out["save"] = [sel("save", **sa, choice={"mode": "explicit-remote", "remoteName": "origin"}),
                       sel("save", **sa, choice={"mode": "explicit-remote", "remoteName": "origin"}),
                       sel("reset", **sa), sel("reconcile", **sa), sel("save", **sb, choice={"mode": "automatic"})]
        cap = call("workspace.repositoryContext.capture", workspaceId=ws)
        ids["LEASE4"] = cap["lifetimeId"]
        ctx = call("workspace.repositoryContext", workspaceId=ws, repositoryLifetimeId=cap["lifetimeId"])
        out["selected"] = ctx["roots"][0]["reviewSelection"]
        c2 = sel("capture", workspaceId=ws)
        ids["SELC"] = c2["selectionId"]
        out["reset"] = [sel("reset", workspaceId=ws, selectionId=c2["selectionId"]),
                        sel("release", workspaceId=ws, selectionId=c2["selectionId"]),
                        sel("reconcile", workspaceId=ws, selectionId=c2["selectionId"])]
    finally:
        stop(binary, d2, proc)
    text = json.dumps(out)
    for k, v in sorted(ids.items(), key=lambda kv: -len(kv[1])):
        text = text.replace(v, k)
    text = re.sub(r'"daemonId": "[0-9a-f-]{36}"', '"daemonId": "DAEMON"', text)
    text = re.sub(r'"headSha": "[0-9a-f]{40}"', '"headSha": "SHA"', text)
    text = re.sub(r'"authorityGeneration": "\d+"', '"authorityGeneration": "N"', text)
    print(text)


if __name__ == "__main__":
    main()
