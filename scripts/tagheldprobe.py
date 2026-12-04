#!/usr/bin/env python3
"""The standalone purge check counts commits a remote advertises (intentd intent-git standalone_work.rs RemoteLookup,
035f8adfe, intent-hq/intent#10665) on a second daemon of the binary under test. git keeps no remote-tracking ref for a
tag, so a release commit whose tag was pushed to origin is reached by no refs/remotes/* ref; the check then reads what
origin advertises (git ls-remote branches and tags). INTENTD_TEST_STANDALONE_FILE_REMOTES=1 (a Java test seam standing
in for an HTTPS server) lets it read this file:// origin. A commit on no remote ref still blocks the retire; once it is
gone, the tagged release commit no longer does. Args: binary, scratch dir."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from eventprobe import Conn  # noqa: E402
from machineprobe import res  # noqa: E402
from workersrestartprobe import start, stop  # noqa: E402


def git(repo, *args):
    env = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    return subprocess.run(["git", "-C", repo, "-c", "user.name=p", "-c", "user.email=p@x", *args], capture_output=True,
                          text=True, check=True, env=env).stdout.strip()


def main():
    binary, scratch = sys.argv[1], sys.argv[2]
    os.makedirs(scratch, exist_ok=True)
    scratch = os.path.realpath(scratch)
    binary = os.path.abspath(binary)
    d = os.path.join(scratch, "d")
    os.makedirs(os.path.join(d, "home"), exist_ok=True)
    origin = os.path.join(scratch, "acme", "gadget")
    subprocess.run(["git", "init", "-q", "-b", "main", origin], check=True, capture_output=True)
    with open(os.path.join(origin, "a.txt"), "w") as h:
        h.write("v1\n")
    git(origin, "add", ".")
    git(origin, "commit", "-q", "-m", "v1")
    git(origin, "config", "receive.denyCurrentBranch", "ignore")
    env = dict(os.environ)
    env.update({"PATH": "/usr/bin:/bin", "HOME": os.path.join(d, "home"), "INTENTD_WORKSPACES_DIR": os.path.join(d, "workspaces"),
                "INTENTD_FILE_WATCH": "0", "INTENTD_TEST_STANDALONE_FILE_REMOTES": "1", "GIT_CONFIG_GLOBAL": "/dev/null"})
    env.pop("INTENTD_TCP_PORT", None)
    log = open(os.path.join(scratch, "daemon.log"), "w")
    out = {}
    proc, sock = start(binary, d, env, log)
    try:
        call = lambda m, **p: res(Conn(sock).call(m, p))
        w = call("workspace.create", githubUrl="file://" + origin, branch="s1")["workspace"]
        ws, wt = w["id"], w["worktreePath"]
        hide = lambda v: json.loads(json.dumps(v).replace(ws, "<ws>"))
        out["mode"] = w.get("checkoutMode")
        with open(os.path.join(wt, "rel.txt"), "w") as h:
            h.write("release\n")
        git(wt, "add", "rel.txt")
        git(wt, "commit", "-q", "-m", "release")
        git(wt, "tag", "-a", "v1.0", "-m", "release v1.0")
        git(wt, "push", "-q", "origin", "v1.0")
        out["remoteTrackingTags"] = git(wt, "for-each-ref", "--format=%(refname)", "refs/remotes/")
        with open(os.path.join(wt, "wip.txt"), "w") as h:
            h.write("wip\n")
        git(wt, "add", "wip.txt")
        git(wt, "commit", "-q", "-m", "wip")
        out["wipBlocks"] = hide(call("workspace.retire", workspaceId=ws))
        git(wt, "reset", "-q", "--hard", "HEAD~1")
        r = call("workspace.retire", workspaceId=ws)
        out["taggedRetires"] = hide(r["workspace"]["status"] if isinstance(r, dict) and "workspace" in r else r)
    finally:
        stop(binary, d, proc)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
